package github

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"path"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Read-only observation of GitHub state (JOB-143): what the controller's
// waits and subscriptions ask about a PR, an issue, a commit or a thread.
// Everything here reads and returns plain values. It decides nothing: a
// wait clearing, a ticket reopening or a rebase being refused stays with
// the controller.

// observeMaxPages bounds paginated observation reads.
const observeMaxPages = 50

// PRInfo is the part of a PR a wait reads.
type PRInfo struct {
	Head   string
	State  string // open or closed
	Merged bool
	// Conflicting: GitHub reports mergeable false. No pull_request CI runs
	// on such a PR, so a checks wait on it would never resolve.
	Conflicting bool
}

// Review is one review on a PR.
type Review struct {
	Login  string
	State  string // APPROVED, CHANGES_REQUESTED, COMMENTED, DISMISSED
	Commit string
	At     time.Time
}

// Check is one check of a PR or commit. Bucket is pass, fail, pending,
// skipping or cancel.
type Check struct {
	Name   string
	Bucket string
}

// IssueInfo is the state and labels of an issue.
type IssueInfo struct {
	State  string // open or closed
	Labels []string
}

// WorkflowRun is one GitHub Actions run on a commit.
type WorkflowRun struct {
	ID         int64  `json:"id"`
	Name       string `json:"name"`
	Path       string `json:"path"` // .github/workflows/ci.yml
	Status     string `json:"status"`
	Conclusion string `json:"conclusion"`
}

// Thread is a GitHub issue or PR conversation.
type Thread struct {
	Repo   string
	Number int
	PR     bool
}

// Comment is a comment or review on a thread.
type Comment struct {
	ID     string
	Author string
	Bot    bool
	Kind   string // comment, review, review comment
	State  string // review state
	Body   string
	URL    string
	At     time.Time
}

type ghUser struct {
	Login string `json:"login"`
	Type  string `json:"type"`
}

func (u *ghUser) login() string {
	if u == nil {
		return ""
	}
	return u.Login
}

func (u *ghUser) isBot() bool { return u != nil && u.Type == "Bot" }

type ghComment struct {
	ID        int64     `json:"id"`
	User      *ghUser   `json:"user"`
	Body      string    `json:"body"`
	HTMLURL   string    `json:"html_url"`
	UpdatedAt time.Time `json:"updated_at"`
}

type ghReview struct {
	ID          int64      `json:"id"`
	User        *ghUser    `json:"user"`
	State       string     `json:"state"`
	Body        string     `json:"body"`
	HTMLURL     string     `json:"html_url"`
	CommitID    string     `json:"commit_id"`
	SubmittedAt *time.Time `json:"submitted_at"`
}

// listItems GETs r across up to pages Link pages and unmarshals each item.
func listItems[T any](ctx context.Context, c *Client, r Request, pages int) ([]T, error) {
	raw, _, err := c.List(ctx, r, pages)
	if err != nil {
		return nil, err
	}
	out := make([]T, len(raw))
	for i, b := range raw {
		if err := json.Unmarshal(b, &out[i]); err != nil {
			return nil, fmt.Errorf("github GET %s: %w", r.Path, err)
		}
	}
	return out, nil
}

// PR reads GET /repos/{repo}/pulls/{n}.
func (c *Client) PR(ctx context.Context, repo string, n int) (PRInfo, error) {
	resp, err := c.Do(ctx, Request{Path: fmt.Sprintf("/repos/%s/pulls/%d", repo, n), Route: "/repos/{repo}/pulls/{n}"})
	if err != nil {
		return PRInfo{}, err
	}
	return ParsePR(resp.Body)
}

// Reviews reads every page of GET .../pulls/{n}/reviews.
func (c *Client) Reviews(ctx context.Context, repo string, n int) ([]Review, error) {
	rs, err := listItems[ghReview](ctx, c, Request{
		Path:  fmt.Sprintf("/repos/%s/pulls/%d/reviews", repo, n),
		Query: url.Values{"per_page": {"100"}},
		Route: "/repos/{repo}/pulls/{n}/reviews",
	}, observeMaxPages)
	if err != nil {
		return nil, err
	}
	return toReviews(rs), nil
}

// Checks lists the checks of PR n's current head (required only when
// asked), or of sha when n is 0.
func (c *Client) Checks(ctx context.Context, repo string, n int, sha string, required bool) ([]Check, error) {
	if n == 0 {
		return c.commitChecks(ctx, repo, sha)
	}
	return c.prChecks(ctx, repo, n, required)
}

const prChecksQuery = `query($owner: String!, $name: String!, $number: Int!, $after: String) {
  repository(owner: $owner, name: $name) {
    pullRequest(number: $number) {
      commits(last: 1) {
        nodes {
          commit {
            statusCheckRollup {
              contexts(first: 100, after: $after) {
                pageInfo { hasNextPage endCursor }
                nodes {
                  __typename
                  ... on CheckRun {
                    name status conclusion startedAt completedAt
                    isRequired(pullRequestNumber: $number)
                    checkSuite { workflowRun { workflow { name } } }
                  }
                  ... on StatusContext {
                    context state createdAt
                    isRequired(pullRequestNumber: $number)
                  }
                }
              }
            }
          }
        }
      }
    }
  }
}`

type checkRollupNode struct {
	Typename    string    `json:"__typename"`
	Name        string    `json:"name"`
	Status      string    `json:"status"`
	Conclusion  string    `json:"conclusion"`
	Context     string    `json:"context"`
	State       string    `json:"state"`
	IsRequired  bool      `json:"isRequired"`
	StartedAt   time.Time `json:"startedAt"`
	CompletedAt time.Time `json:"completedAt"`
	CreatedAt   time.Time `json:"createdAt"`
	CheckSuite  *struct {
		WorkflowRun *struct {
			Workflow *struct {
				Name string `json:"name"`
			} `json:"workflow"`
		} `json:"workflowRun"`
	} `json:"checkSuite"`
}

func (c *Client) prChecks(ctx context.Context, repo string, n int, required bool) ([]Check, error) {
	owner, name, ok := strings.Cut(repo, "/")
	if !ok || owner == "" || name == "" {
		return nil, fmt.Errorf("github: bad repo %q", repo)
	}
	type checkKey struct{ kind, workflow, name string }
	var (
		out    []Check
		seenAt []time.Time
		seen   = map[checkKey]int{}
		vars   = map[string]any{"owner": owner, "name": name, "number": n}
	)
	for range observeMaxPages {
		var r struct {
			Repository *struct {
				PullRequest *struct {
					Commits struct {
						Nodes []struct {
							Commit struct {
								StatusCheckRollup *struct {
									Contexts struct {
										PageInfo struct {
											HasNextPage bool   `json:"hasNextPage"`
											EndCursor   string `json:"endCursor"`
										} `json:"pageInfo"`
										Nodes []checkRollupNode `json:"nodes"`
									} `json:"contexts"`
								} `json:"statusCheckRollup"`
							} `json:"commit"`
						} `json:"nodes"`
					} `json:"commits"`
				} `json:"pullRequest"`
			} `json:"repository"`
		}
		if err := c.GraphQL(ctx, prChecksQuery, vars, &r); err != nil {
			return nil, err
		}
		if r.Repository == nil || r.Repository.PullRequest == nil {
			return nil, fmt.Errorf("github: pull request %s#%d not found", repo, n)
		}
		commits := r.Repository.PullRequest.Commits.Nodes
		if len(commits) == 0 || commits[0].Commit.StatusCheckRollup == nil {
			return nil, nil
		}
		ctxs := commits[0].Commit.StatusCheckRollup.Contexts
		for _, node := range ctxs.Nodes {
			if required && !node.IsRequired {
				continue
			}
			var (
				key    checkKey
				ch     Check
				at     time.Time
				parsed bool
			)
			switch {
			case node.Typename == "CheckRun" || (node.Typename == "" && node.Name != ""):
				var wf string
				if node.CheckSuite != nil && node.CheckSuite.WorkflowRun != nil && node.CheckSuite.WorkflowRun.Workflow != nil {
					wf = node.CheckSuite.WorkflowRun.Workflow.Name
				}
				key = checkKey{kind: "run", workflow: wf, name: node.Name}
				ch = Check{Name: node.Name, Bucket: CheckBucket(strings.ToLower(node.Status), strings.ToLower(node.Conclusion))}
				at = node.StartedAt
				if node.CompletedAt.After(at) {
					at = node.CompletedAt
				}
				parsed = true
			case node.Typename == "StatusContext" || (node.Typename == "" && node.Context != ""):
				key = checkKey{kind: "status", name: node.Context}
				ch = Check{Name: node.Context, Bucket: statusBucket(node.State)}
				at = node.CreatedAt
				parsed = true
			}
			if !parsed {
				continue
			}
			if idx, exists := seen[key]; exists {
				if !at.Before(seenAt[idx]) {
					out[idx], seenAt[idx] = ch, at
				}
				continue
			}
			seen[key] = len(out)
			out = append(out, ch)
			seenAt = append(seenAt, at)
		}
		if !ctxs.PageInfo.HasNextPage || ctxs.PageInfo.EndCursor == "" {
			return out, nil
		}
		vars["after"] = ctxs.PageInfo.EndCursor
	}
	return out, nil
}

func statusBucket(state string) string {
	switch strings.ToUpper(state) {
	case "PENDING", "EXPECTED":
		return "pending"
	case "SUCCESS":
		return "pass"
	default:
		return "fail"
	}
}

// Tag reads GET /repos/{repo}/git/ref/tags/{tag}; 404 is not yet.
func (c *Client) Tag(ctx context.Context, repo, tag string) (bool, error) {
	_, err := c.Do(ctx, Request{Path: fmt.Sprintf("/repos/%s/git/ref/tags/%s", repo, tag), Route: "/repos/{repo}/git/ref/tags/{tag}"})
	if IsNotFound(err) {
		return false, nil
	}
	return err == nil, err
}

// Contains compares sha...head: identical or ahead means head has sha.
func (c *Client) Contains(ctx context.Context, repo, sha, head string) (bool, error) {
	resp, err := c.Do(ctx, Request{Path: fmt.Sprintf("/repos/%s/compare/%s...%s", repo, sha, head), Route: "/repos/{repo}/compare/{basehead}"})
	if IsNotFound(err) {
		return false, nil // head not pushed (a local build): not deployed
	}
	if err != nil {
		return false, err
	}
	var r struct {
		Status string `json:"status"`
	}
	if err := json.Unmarshal(resp.Body, &r); err != nil {
		return false, fmt.Errorf("compare: %w", err)
	}
	return CompareContains(r.Status), nil
}

// Issue reads GET /repos/{repo}/issues/{n}.
func (c *Client) Issue(ctx context.Context, repo string, n int) (IssueInfo, error) {
	resp, err := c.Do(ctx, Request{Path: fmt.Sprintf("/repos/%s/issues/%d", repo, n), Route: "/repos/{repo}/issues/{n}"})
	if err != nil {
		return IssueInfo{}, err
	}
	return ParseIssue(resp.Body)
}

// WorkflowRuns lists the Actions runs on commit sha, every workflow.
func (c *Client) WorkflowRuns(ctx context.Context, repo, sha string) ([]WorkflowRun, error) {
	full := sha
	if len(full) < 40 { // head_sha takes only a full sha
		resp, err := c.Do(ctx, Request{Path: fmt.Sprintf("/repos/%s/commits/%s", repo, url.PathEscape(sha)), Route: "/repos/{repo}/commits/{sha}"})
		if err != nil {
			return nil, err
		}
		var cm struct {
			SHA string `json:"sha"`
		}
		if err := json.Unmarshal(resp.Body, &cm); err != nil {
			return nil, fmt.Errorf("commit: %w", err)
		}
		full = cm.SHA
	}
	resp, err := c.Do(ctx, Request{
		Path:  fmt.Sprintf("/repos/%s/actions/runs", repo),
		Query: url.Values{"head_sha": {full}, "per_page": {"100"}},
		Route: "/repos/{repo}/actions/runs",
	})
	if err != nil {
		return nil, err
	}
	return ParseRunList(resp.Body)
}

// commitChecks lists the check runs of sha plus its Actions workflow
// runs (#831). A workflow run queued behind a concurrency group has no
// check runs yet; without it a commit looks green once another workflow
// (release) finishes, and a run cancelled while queued would not show.
func (c *Client) commitChecks(ctx context.Context, repo, sha string) ([]Check, error) {
	resp, err := c.Do(ctx, Request{
		Path:  fmt.Sprintf("/repos/%s/commits/%s/check-runs", repo, url.PathEscape(sha)),
		Query: url.Values{"per_page": {"100"}},
		Route: "/repos/{repo}/commits/{sha}/check-runs",
	})
	if err != nil {
		return nil, err
	}
	cs, err := ParseCheckRuns(resp.Body)
	if err != nil {
		return nil, err
	}
	rs, err := c.WorkflowRuns(ctx, repo, sha)
	if err != nil {
		return nil, err
	}
	for _, r := range rs {
		cs = append(cs, Check{Name: r.Name + " (workflow)", Bucket: CheckBucket(r.Status, r.Conclusion)})
	}
	return cs, nil
}

// Comments reads the comments of th newer than since: issue comments,
// and for a PR its reviews and review comments. Reviews carry no since
// filter, so the caller filters by At.
func (c *Client) Comments(ctx context.Context, th Thread, since time.Time) ([]Comment, error) {
	base := fmt.Sprintf("/repos/%s", th.Repo)
	s := since.UTC().Format(time.RFC3339)
	cs, err := listItems[ghComment](ctx, c, Request{
		Path:  fmt.Sprintf("%s/issues/%d/comments", base, th.Number),
		Query: url.Values{"since": {s}, "per_page": {"100"}},
		Route: "/repos/{repo}/issues/{n}/comments",
	}, observeMaxPages)
	if err != nil {
		return nil, err
	}
	out := toComments(cs, "c", "comment")
	if th.PR {
		rs, err := listItems[ghReview](ctx, c, Request{
			Path:  fmt.Sprintf("%s/pulls/%d/reviews", base, th.Number),
			Query: url.Values{"per_page": {"100"}},
			Route: "/repos/{repo}/pulls/{n}/reviews",
		}, observeMaxPages)
		if err != nil {
			return nil, err
		}
		out = append(out, toReviewComments(rs)...)
		pcs, err := listItems[ghComment](ctx, c, Request{
			Path:  fmt.Sprintf("%s/pulls/%d/comments", base, th.Number),
			Query: url.Values{"since": {s}, "per_page": {"100"}},
			Route: "/repos/{repo}/pulls/{n}/comments",
		}, observeMaxPages)
		if err != nil {
			return nil, err
		}
		out = append(out, toComments(pcs, "p", "review comment")...)
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].At.Before(out[j].At) })
	return out, nil
}

// pages flattens slurped pages of a list endpoint into one slice.
func pages[T any](b []byte, what string) ([]T, error) {
	var ps [][]T
	if err := json.Unmarshal(b, &ps); err != nil {
		return nil, fmt.Errorf("%s: %w", what, err)
	}
	return slices.Concat(ps...), nil
}

func toComments(cs []ghComment, prefix, kind string) []Comment {
	out := make([]Comment, 0, len(cs))
	for _, c := range cs {
		out = append(out, Comment{
			ID: prefix + strconv.FormatInt(c.ID, 10), Author: c.User.login(), Bot: c.User.isBot(),
			Kind: kind, Body: c.Body, URL: c.HTMLURL, At: c.UpdatedAt,
		})
	}
	return out
}

func toReviewComments(rs []ghReview) []Comment {
	var out []Comment
	for _, r := range rs {
		if r.SubmittedAt == nil || (r.State == "COMMENTED" && strings.TrimSpace(r.Body) == "") {
			continue
		}
		out = append(out, Comment{
			ID: "r" + strconv.FormatInt(r.ID, 10), Author: r.User.login(), Bot: r.User.isBot(),
			Kind: "review", State: r.State, Body: r.Body, URL: r.HTMLURL, At: *r.SubmittedAt,
		})
	}
	return out
}

func toReviews(rs []ghReview) []Review {
	out := make([]Review, 0, len(rs))
	for _, r := range rs {
		var at time.Time
		if r.SubmittedAt != nil {
			at = *r.SubmittedAt
		}
		out = append(out, Review{Login: r.User.login(), State: r.State, Commit: r.CommitID, At: at})
	}
	return out
}

// ParseIssueComments reads slurped pages of GET .../issues/{n}/comments.
func ParseIssueComments(b []byte) ([]Comment, error) {
	cs, err := pages[ghComment](b, "issue comments")
	return toComments(cs, "c", "comment"), err
}

// ParseReviewComments reads slurped pages of GET .../pulls/{n}/reviews
// as comments. A pending review has no submit time and is left out, and so
// is a COMMENTED review without a body: its line comments arrive on their
// own.
func ParseReviewComments(b []byte) ([]Comment, error) {
	rs, err := pages[ghReview](b, "reviews")
	return toReviewComments(rs), err
}

// CompareContains reads the compare API's status.
func CompareContains(status string) bool {
	s := strings.TrimSpace(status)
	return s == "identical" || s == "ahead"
}

// ParseIssue reads GET /repos/{repo}/issues/{n}.
func ParseIssue(b []byte) (IssueInfo, error) {
	var r struct {
		State  string `json:"state"`
		Labels []struct {
			Name string `json:"name"`
		} `json:"labels"`
	}
	if err := json.Unmarshal(b, &r); err != nil {
		return IssueInfo{}, fmt.Errorf("issue: %w", err)
	}
	out := IssueInfo{State: r.State}
	for _, l := range r.Labels {
		out.Labels = append(out.Labels, l.Name)
	}
	return out, nil
}

// ParsePR reads GET /repos/{repo}/pulls/{n}.
func ParsePR(b []byte) (PRInfo, error) {
	var r struct {
		Head struct {
			SHA string `json:"sha"`
		} `json:"head"`
		State     string `json:"state"`
		Merged    bool   `json:"merged"`
		Mergeable *bool  `json:"mergeable"`
	}
	if err := json.Unmarshal(b, &r); err != nil {
		return PRInfo{}, fmt.Errorf("pull request: %w", err)
	}
	// Mergeable is null while GitHub computes it.
	return PRInfo{Head: r.Head.SHA, State: r.State, Merged: r.Merged, Conflicting: r.Mergeable != nil && !*r.Mergeable}, nil
}

// ParseReviews reads slurped pages of GET .../pulls/{n}/reviews.
func ParseReviews(b []byte) ([]Review, error) {
	rs, err := pages[ghReview](b, "reviews")
	return toReviews(rs), err
}

// ParsePRChecks reads check entries shaped as [{"name":...,"bucket":...}].
func ParsePRChecks(b []byte) ([]Check, error) {
	var out []Check
	if err := json.Unmarshal(b, &out); err != nil {
		return nil, fmt.Errorf("pr checks: %w", err)
	}
	return out, nil
}

// ParseRunList reads GET .../actions/runs?head_sha=.
func ParseRunList(b []byte) ([]WorkflowRun, error) {
	var r struct {
		WorkflowRuns []WorkflowRun `json:"workflow_runs"`
	}
	if err := json.Unmarshal(b, &r); err != nil {
		return nil, fmt.Errorf("workflow runs: %w", err)
	}
	return r.WorkflowRuns, nil
}

// ParseCheckRuns reads GET .../commits/{sha}/check-runs into buckets.
func ParseCheckRuns(b []byte) ([]Check, error) {
	var r struct {
		CheckRuns []struct {
			Name       string `json:"name"`
			Status     string `json:"status"`
			Conclusion string `json:"conclusion"`
		} `json:"check_runs"`
	}
	if err := json.Unmarshal(b, &r); err != nil {
		return nil, fmt.Errorf("check runs: %w", err)
	}
	out := make([]Check, 0, len(r.CheckRuns))
	for _, cr := range r.CheckRuns {
		out = append(out, Check{Name: cr.Name, Bucket: CheckBucket(cr.Status, cr.Conclusion)})
	}
	return out, nil
}

// CheckBucket maps a check or workflow run's status and conclusion to
// gh's buckets.
func CheckBucket(status, conclusion string) string {
	if status != "completed" {
		return "pending"
	}
	switch conclusion {
	case "success", "neutral":
		return "pass"
	case "skipped":
		return "skipping"
	case "cancelled":
		return "cancel"
	}
	return "fail"
}

// NewestRun is the highest run id among the runs of workflow, matched
// case-insensitively by name or by workflow file (ci, ci.yml or
// .github/workflows/ci.yml), as trigger matching does: workflow=ci must
// find a workflow named CI in ci.yml (JOB-88).
func NewestRun(rs []WorkflowRun, workflow string) (WorkflowRun, bool) {
	var best WorkflowRun
	found := false
	for _, r := range rs {
		base := path.Base(r.Path)
		stem := strings.TrimSuffix(base, path.Ext(base))
		matched := false
		for _, s := range []string{r.Name, r.Path, base, stem} {
			if s != "" && strings.EqualFold(s, workflow) {
				matched = true
				break
			}
		}
		if !matched {
			continue
		}
		if !found || r.ID > best.ID {
			best, found = r, true
		}
	}
	return best, found
}

// NeedsRebase classifies a PR's mergeable_state for the rebase check
// (#511): only dirty (conflicts) or behind justify a rebase. known is
// false while GitHub has not computed the state (empty or unknown).
func NeedsRebase(mergeableState string) (needs, known bool) {
	state := strings.ToLower(mergeableState)
	if state == "" || state == "unknown" {
		return false, false
	}
	return state == "dirty" || state == "behind", true
}

// prLink finds PR URLs in comments, e.g. the pr-work "PR <url> head <sha>".
var prLink = regexp.MustCompile(`https://github\.com/([\w.-]+/[\w.-]+)/pull/(\d+)`)

// PRRefs returns the PR URLs in text, in order, with repeats.
func PRRefs(text string) []Thread {
	var out []Thread
	for _, sm := range prLink.FindAllStringSubmatch(text, -1) {
		n, _ := strconv.Atoi(sm[2])
		out = append(out, Thread{Repo: sm[1], Number: n, PR: true})
	}
	return out
}

// RefNumber reads an issue or PR number from ticket meta: a JSON number,
// or a string such as "12" or "#12". Zero is none.
func RefNumber(v any) int {
	switch x := v.(type) {
	case float64:
		return int(x)
	case string:
		n, _ := strconv.Atoi(strings.TrimPrefix(x, "#"))
		return n
	}
	return 0
}
