package triggers

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
)

// signalReadyUnclaimed: ready tickets in a configured pool nobody claimed
// for after. Chat pools are left out: their tickets wait for a person.
func (e *Engine) signalReadyUnclaimed(ctx context.Context, cfg *config.Config, now time.Time, after time.Duration) ([]Finding, error) {
	s := e.host.Store()
	var out []Finding
	for _, proj := range slices.Sorted(maps.Keys(cfg.Projects)) {
		ts, err := s.List(ctx, store.Filter{Project: proj, Ready: true, Limit: store.DefaultLimit})
		if err != nil {
			return nil, err
		}
		for _, t := range ts {
			p, ok := cfg.Pools[t.Pool]
			if !ok || p.Chat() {
				continue // orphaned tickets are reported by reportOrphans
			}
			if slices.Contains(t.Labels, NeedsHumanLabel) || slices.Contains(t.Labels, BlockedLabel) {
				continue // their own signals cover them
			}
			last, err := LastActivity(ctx, s, t)
			if err != nil {
				return nil, err
			}
			if last, err = LastUnblocked(ctx, s, t, last); err != nil {
				return nil, err
			}
			if now.Sub(last) >= after {
				out = append(out, Finding{config.SignalReadyUnclaimed, t.ID, fmt.Sprintf("ready in pool %s, unclaimed for %s", t.Pool, Ago(now, last))})
			}
		}
	}
	return out, nil
}

// signalSteps: the current step of a running run is held but has had no
// history or comment for after. Open steps are ready_unclaimed's (or
// deferred or blocked on purpose).
func (e *Engine) signalSteps(ctx context.Context, rd *scanReads, now time.Time, after time.Duration) ([]Finding, error) {
	s := e.host.Store()
	runs, err := s.List(ctx, store.Filter{Kind: domain.KindRun, State: domain.RunRunning, Order: store.OrderNewest})
	if err != nil {
		return nil, err
	}
	var out []Finding
	for _, r := range runs {
		if r.Status == domain.StatusClosed {
			continue
		}
		steps, err := rd.steps(ctx, r.ID)
		if err != nil {
			return nil, err
		}
		for _, st := range steps {
			if st.Status == domain.StatusClosed {
				continue
			}
			if st.Status == domain.StatusInProgress && !e.host.WaitsOnQuestion(ctx, st) {
				last, err := LastActivity(ctx, s, st)
				if err != nil {
					return nil, err
				}
				if now.Sub(last) >= after {
					out = append(out, Finding{config.SignalStepIdle, st.ID, fmt.Sprintf("step of run %s held by %s, no progress for %s", r.ID, st.Holder, Ago(now, last))})
				}
			}
			break // only the first unfinished step
		}
	}
	return out, nil
}

// signalSessions: open sessions holding a ticket whose journal has been
// quiet for after (counted from the claim when the journal is older).
func (e *Engine) signalSessions(ctx context.Context, now time.Time, after time.Duration) ([]Finding, error) {
	s := e.host.Store()
	sessions, err := s.List(ctx, store.Filter{Kind: domain.KindSession, Status: domain.StatusOpen})
	if err != nil {
		return nil, err
	}
	var out []Finding
	for _, sess := range sessions {
		held, err := s.List(ctx, store.Filter{Holder: sess.ID, Status: domain.StatusInProgress, Limit: 1})
		if err != nil {
			return nil, err
		}
		if len(held) == 0 {
			continue // idle sessions are quiet by design
		}
		if e.host.WaitsOnQuestion(ctx, held[0]) {
			continue // waiting for an answer is quiet by design
		}
		last := sess.CreatedAt
		if at := e.host.JournalAt(sess.ID); at.After(last) {
			last = at
		}
		hl, err := LastActivity(ctx, s, held[0])
		if err != nil {
			return nil, err
		}
		if hl.After(last) {
			last = hl
		}
		if now.Sub(last) >= after {
			out = append(out, Finding{config.SignalSessionSilent, sess.ID, fmt.Sprintf("holds %s, no journal output for %s", held[0].ID, Ago(now, last))})
		}
	}
	return out, nil
}

// signalNeedsHuman: needs_human runs, and open needs-human tickets that are
// not a run's escalation (the run covers those), older than after. A run
// of another pack instance is left to that instance's trigger (JOB-17).
func (e *Engine) signalNeedsHuman(ctx context.Context, rd *scanReads, cfg *config.Config, now time.Time, after time.Duration, workflow string) ([]Finding, error) {
	s := e.host.Store()
	runs, err := s.List(ctx, store.Filter{Kind: domain.KindRun, State: domain.RunNeedsHuman, Order: store.OrderNewest})
	if err != nil {
		return nil, err
	}
	var out []Finding
	for _, r := range runs {
		if r.Status == domain.StatusClosed || IsScanRun(r) {
			// A signal check that needs a human already escalated: a check
			// on it would only add another escalation (#704).
			continue
		}
		if f, err := domain.DecodeFields[domain.RunFields](r); err == nil && !sameInstance(cfg, f.Workflow, workflow) {
			continue
		}
		last, err := LastActivity(ctx, s, r)
		if err != nil {
			return nil, err
		}
		if now.Sub(last) >= after {
			out = append(out, Finding{config.SignalNeedsHuman, r.ID, fmt.Sprintf("run %s needs_human for %s", r.Title, Ago(now, last))})
		}
	}
	ts, err := rd.needsHuman(ctx)
	if err != nil {
		return nil, err
	}
	for _, t := range ts {
		if MetaString(t.Meta, runPack, "id") != "" {
			continue
		}
		last, err := LastActivity(ctx, s, t)
		if err != nil {
			return nil, err
		}
		if now.Sub(last) >= after {
			out = append(out, Finding{config.SignalNeedsHuman, t.ID, fmt.Sprintf("ticket labeled needs-human, unchanged for %s", Ago(now, last))})
		}
	}
	return out, nil
}

// sameInstance: workflows a and b come from the same packs entry, or one
// of them comes from none (declared in jobshop.yaml itself), so two
// instances of one pack do not both check a run.
func sameInstance(cfg *config.Config, a, b string) bool {
	ia, ib := -1, -1
	for i, in := range cfg.Instances {
		if slices.Contains(in.Workflows, a) {
			ia = i
		}
		if slices.Contains(in.Workflows, b) {
			ib = i
		}
	}
	return ia < 0 || ib < 0 || ia == ib
}

// signalBlocked: open tickets labeled blocked, unchanged for after. This is
// the claimed blocker blocker-check used to re-check.
func (e *Engine) signalBlocked(ctx context.Context, now time.Time, after time.Duration) ([]Finding, error) {
	s := e.host.Store()
	ts, err := LabeledOpen(ctx, s, BlockedLabel)
	if err != nil {
		return nil, err
	}
	var out []Finding
	for _, t := range ts {
		last, err := LastActivity(ctx, s, t)
		if err != nil {
			return nil, err
		}
		if now.Sub(last) >= after {
			out = append(out, Finding{config.SignalBlocked, t.ID, fmt.Sprintf("claims a blocker, unchanged for %s", Ago(now, last))})
		}
	}
	return out, nil
}

// signalCheck runs a check signal: each stdout line is "<subject>
// [detail]". A non-zero exit means no finding. On a trigger with on:, the
// check is a template over {{.event.<field>}}, empty on a poll (JOB-72).
func (e *Engine) signalCheck(ctx context.Context, tr config.Trigger, sig config.ScanSignal, ev Event) ([]Finding, error) {
	check := sig.Check
	if len(tr.On) > 0 {
		var err error
		if check, err = config.Fill(check, map[string]any{config.EventVar: ev.ShellVars()}); err != nil {
			return nil, fmt.Errorf("check: %w", err)
		}
	}
	out, why, err := e.runCheck(ctx, config.TriggerWhen{Check: check, CheckTimeout: tr.When.CheckTimeout})
	if err != nil || why != "" {
		return nil, err
	}
	found := map[string]string{}
	for line := range strings.Lines(out) {
		subject, detail, _ := strings.Cut(strings.TrimSpace(line), " ")
		found[subject] = strings.TrimSpace(detail)
	}
	return e.findingsFrom(ctx, sig, found)
}

// findingsFrom turns subject -> detail into findings in subject order. An
// issue_no_run issue with an open run in sig.Repo is not a finding.
func (e *Engine) findingsFrom(ctx context.Context, sig config.ScanSignal, found map[string]string) ([]Finding, error) {
	var busy map[string]bool
	if sig.Signal == config.SignalIssueNoRun {
		var err error
		if busy, err = e.issuesWithOpenRun(ctx, sig.Repo); err != nil {
			return nil, err
		}
	}
	var out []Finding
	for _, raw := range slices.Sorted(maps.Keys(found)) {
		subject := strings.TrimPrefix(raw, "#")
		if subject == "" || strings.ContainsAny(subject, " \t\n") || busy[subject] {
			continue
		}
		out = append(out, Finding{sig.Signal, subject, found[raw]})
	}
	return out, nil
}

// signalScriptTimeout bounds one signal script call.
const signalScriptTimeout = 2 * time.Minute

// signalScript runs a script signal: fn(args) returns a dict of subject to
// detail. It is called outside the tick like a check (JOB-109), at most
// once per poll (default DefaultLinearPoll); between calls the last
// answer stands.
func (e *Engine) signalScript(ctx context.Context, cfg *config.Config, sig config.ScanSignal) ([]Finding, error) {
	key := scriptSignalKey(sig)
	poll := config.Duration(sig.Poll, config.DefaultLinearPoll)
	now := e.host.Now()
	e.scripts.mu.Lock()
	r, ok := e.scripts.cache[key]
	e.scripts.mu.Unlock()
	if !ok || !now.Before(r.at.Add(poll)) {
		res, err := OffTick(ctx, Need{
			Key: key, Poller: "signal_script", Timeout: signalScriptTimeout,
			Run: func(ctx context.Context) Result {
				out, err := e.host.Script(ctx, cfg, "scan."+sig.Signal, sig.Script, signalScriptTimeout, sig.Args)
				return Result{Val: out, Err: err}
			},
		})
		if err == nil {
			err = res.Err
		}
		if err != nil {
			return nil, err
		}
		found := map[string]string{}
		out, _ := res.Val.(map[string]any)
		for subject, detail := range out {
			if s, ok := detail.(string); ok {
				found[subject] = s
			} else {
				found[subject] = fmt.Sprint(detail)
			}
		}
		r = scriptRead{at: now, found: found}
		e.scripts.mu.Lock()
		if e.scripts.cache == nil {
			e.scripts.cache = map[string]scriptRead{}
		}
		e.scripts.cache[key] = r
		e.scripts.mu.Unlock()
	}
	return e.findingsFrom(ctx, sig, r.found)
}

// scriptSignalKey names one script signal call: the script and signal with
// the repo and args it runs on. Triggers that share a script (the self-dev
// pack runs the github pack's issue_no_run for another repo) make separate
// calls: keyed on the script alone, one trigger took the other's cached
// answer and fired findings that named issues of the other repo.
func scriptSignalKey(sig config.ScanSignal) string {
	args, _ := json.Marshal(sig.Args) // map keys are sorted
	return "script\x00" + sig.Script + "\x00" + sig.Signal + "\x00" + sig.Repo + "\x00" + string(args)
}

// scriptCache caches script signal answers between polls.
type scriptCache struct {
	mu    sync.Mutex
	cache map[string]scriptRead
}

type scriptRead struct {
	at    time.Time
	found map[string]string
}

// issuesWithOpenRun is the meta.github.issue, as text, of every open run
// in repo. A run of another repo with the same number does not count.
func (e *Engine) issuesWithOpenRun(ctx context.Context, repo string) (map[string]bool, error) {
	out := map[string]bool{}
	for _, st := range []domain.Status{domain.StatusOpen, domain.StatusInProgress} {
		runs, err := e.host.Store().List(ctx, store.Filter{Kind: domain.KindRun, Status: st})
		if err != nil {
			return nil, err
		}
		for _, r := range runs {
			var m struct {
				GitHub struct {
					Repo  string `json:"repo"`
					Issue any    `json:"issue"`
				} `json:"github"`
			}
			if json.Unmarshal(r.Meta, &m) == nil && m.GitHub.Issue != nil && strings.EqualFold(m.GitHub.Repo, repo) {
				out[fmt.Sprint(m.GitHub.Issue)] = true
			}
		}
	}
	return out, nil
}
