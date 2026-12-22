load("lib.star", "green", "listed", "older_than", "read_json")

# Trigger handlers. args carry the pack vars each one needs; they return
# actions and never write to GitHub themselves.

# replan files one planning task when dev has nothing ready. Ready means
# claimable, as the trigger's ready_below counts: a deferred or blocked
# ticket does not hold planning back (#1221). The task key dedups while it
# is open; the trigger cooldown runs from its close.
def replan(event, args):
    ready = tickets(pool = args["dev_pool"], ready = True, limit = 1)
    if ready:
        return []
    return [create_ticket(
        title = "Plan next step",
        key = "replan",
        pool = args["plan_pool"],
        priority = 1,
        labels = ["plan"],
    )]

# master_red starts ci-repair for the newest completed run of the CI
# workflow on the CI branch when it failed, keyed by its head SHA.
def master_red(event, args):
    data = read_json(github.get(
        "/repos/" + args["repo"] + "/actions/runs",
        params = {"branch": args["ci_branch"], "status": "completed", "per_page": "30"},
    ))
    if type(data) != "dict" or "workflow_runs" not in data:
        return []  # GitHub error: look again next time
    runs = data["workflow_runs"]
    runs = [r for r in runs if r["name"] == args["ci_workflow"]]
    if not runs or runs[0]["conclusion"] != "failure":
        return []
    sha = runs[0]["head_sha"]
    return [start_run(workflow = "ci-repair", key = sha, inputs = {"sha": sha}, title = "Repair red " + args["ci_branch"] + " CI at " + sha[:7])]

# release_pr starts release-merge for the lowest-numbered open release PR
# whose checks all passed.
def release_pr(event, args):
    label = args["release_pr_label"]
    if not label:
        return []
    prs = [pr for pr in _open_prs(args["repo"]) if not pr["isDraft"] and label.lower() in pr["labels"] and green(pr)]
    if not prs:
        return []
    n = sorted([pr["number"] for pr in prs])[0]
    return [start_run(workflow = "release-merge", key = "release-pr-" + str(n), inputs = {"pr": str(n)})]

# Scan signals: each returns {subject: detail} for the controller, which
# keeps per-subject history, cooldowns and caps.

# issue_no_run: open issues from the human, listed authors or bots, or
# labeled accepted, older than 30 minutes and not planning items. The
# controller drops issues that already have an open run.
def issue_no_run(args):
    ok = listed(args["human"] + "," + args["authors"])
    skip = ["target", "needs-decision", "needs-human", "tracking", "proposed"]
    out = {}
    issues = read_json(github.get("/repos/" + args["repo"] + "/issues", params = {"state": "open", "per_page": "100"}, pages = 2))
    if type(issues) != "list":
        return {}  # GitHub error (503, rate limit): no findings this scan
    for issue in issues:
        if "pull_request" in issue:
            continue
        labels = [label["name"] for label in issue["labels"]]
        author = issue["user"]
        if not (author["type"] == "Bot" or author["login"].lower() in ok or "accepted" in labels):
            continue
        if [label for label in labels if label in skip]:
            continue
        if issue["title"].lower().startswith("drill"):
            continue
        if not older_than(issue["created_at"], "30m"):
            continue
        out[str(issue["number"])] = "open, no run"
    return out

# no_merge: open PRs but no commit on the CI branch for 6 hours. A release
# PR, a draft and a PR with a skip label are not work waiting to merge, as
# in pr_unmerged, so they do not count as open.
def no_merge(args):
    commit = read_json(github.get("/repos/" + args["repo"] + "/commits/" + args["ci_branch"]))
    if type(commit) != "dict" or "commit" not in commit:
        return {}  # GitHub error: no findings this scan
    date = commit["commit"]["committer"]["date"]
    if not older_than(date, "6h"):
        return {}
    skip_labels = listed(args["skip_labels"])
    release = args["release_pr_label"].lower()
    for pr in _open_prs(args["repo"]):
        if pr["isDraft"]:
            continue
        if [label for label in pr["labels"] if label in skip_labels]:
            continue
        if release and release in pr["labels"]:
            continue
        return {commit["sha"][:12]: "last commit " + date}
    return {}

# pr_unmerged: green, non-draft PRs untouched for 2 hours, other than the
# human's, skipped authors and labels, and release PRs.
def pr_unmerged(args):
    skip_authors = listed(args["human"] + "," + args["skip_authors"])
    skip_labels = listed(args["skip_labels"])
    release = args["release_pr_label"].lower()
    out = {}
    for pr in _open_prs(args["repo"]):
        if pr["isDraft"] or pr["author"] in skip_authors:
            continue
        if [label for label in pr["labels"] if label in skip_labels]:
            continue
        if release and release in pr["labels"]:
            continue
        if not green(pr) or not older_than(pr["updatedAt"], "2h"):
            continue
        out[str(pr["number"])] = "green, unmerged since " + pr["updatedAt"]
    return out

_OPEN_PRS = """
query($owner: String!, $name: String!) {
  repository(owner: $owner, name: $name) {
    pullRequests(states: OPEN, first: 100) {
      nodes {
        number isDraft updatedAt
        author { login }
        labels(first: 20) { nodes { name } }
        commits(last: 1) { nodes { commit { statusCheckRollup { contexts(first: 100) { nodes {
          __typename
          ... on CheckRun { conclusion }
          ... on StatusContext { state }
        } } } } } }
      }
    }
  }
}
"""

# _open_prs is one GraphQL read of open PRs with lowercase labels, the
# author login and the head commit's check conclusions.
def _open_prs(repo):
    owner, name = repo.split("/")
    data = github.graphql(_OPEN_PRS, variables = {"owner": owner, "name": name}, repo = repo)
    out = []
    for pr in data["repository"]["pullRequests"]["nodes"]:
        checks = []
        for commit in pr["commits"]["nodes"]:
            rollup = commit["commit"]["statusCheckRollup"]
            if rollup:
                for c in rollup["contexts"]["nodes"]:
                    checks.append(c.get("conclusion") or c.get("state") or "")
        out.append({
            "number": pr["number"],
            "isDraft": pr["isDraft"],
            "updatedAt": pr["updatedAt"],
            "author": (pr["author"] or {}).get("login", "").lower(),
            "labels": [label["name"].lower() for label in pr["labels"]["nodes"]],
            "checks": checks,
        })
    return out
