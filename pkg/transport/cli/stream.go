package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/gfx-labs/jobshop/pkg/support/logctx"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// sessionJournalCmd reads a session's journal through the controller
// (#529): redacted, and allowed for a session's own journal or a pool
// with the session-journal grant, unlike `session attach`, which reads
// the file directly.
type sessionJournalCmd struct {
	ID     string `arg:"" help:"Session id."`
	Since  int64  `help:"Start after this journal seq."`
	Limit  int    `help:"Frames per page (default 500, max 5000)."`
	Kinds  string `help:"Comma-separated msg.method or sessionUpdate values, e.g. tool_call_update,agent_message_chunk."`
	From   string `help:"Only frames from agent or controller." enum:",agent,controller" default:""`
	Follow bool   `help:"Keep polling for new frames until interrupted."`
}

// journalPollEvery spaces --follow polls.
const journalPollEvery = time.Second

func (c sessionJournalCmd) Run(g *Globals) error {
	p := rpc.SessionJournalParams{ID: c.ID, SinceSeq: c.Since, Limit: c.Limit, From: c.From}
	for _, k := range strings.Split(c.Kinds, ",") {
		if k = strings.TrimSpace(k); k != "" {
			p.Kinds = append(p.Kinds, k)
		}
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	enc := json.NewEncoder(stdout)
	for {
		var res rpc.SessionJournalResult
		if err := g.call(rpc.MethodSessionJournal, p, &res); err != nil {
			return err
		}
		for _, f := range res.Frames {
			if err := enc.Encode(f); err != nil {
				return err
			}
		}
		p.SinceSeq = res.NextSeq
		if !res.Done {
			continue
		}
		if !c.Follow {
			return nil
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(journalPollEvery):
		}
	}
}

// journalCmd is journal search on VictoriaLogs (#530).
type journalCmd struct {
	Search   journalSearchCmd   `cmd:"" help:"Search shipped session journals with LogsQL, e.g. 'status:failed | stats by (session) count()' (admin, or journal-search grant for your project)."`
	Backfill journalBackfillCmd `cmd:"" help:"Ship existing journals to VictoriaLogs from their cursors now (admin)."`
}

type journalSearchCmd struct {
	Query string        `arg:"" help:"LogsQL query. Rows are deduped by (session, seq) with '| uniq by (session, seq)' if a resend made doubles."`
	Since time.Duration `help:"Look back this far, e.g. 2h. Default: all."`
	Until time.Time     `help:"End of the window (RFC3339)."`
	Limit int           `help:"Most rows (default 1000, max 10000)."`
}

func (c journalSearchCmd) Run(g *Globals) error {
	var res rpc.JournalSearchResult
	if err := g.call(rpc.MethodJournalSearch, rpc.JournalSearchParams{Query: c.Query, Since: c.Since, Until: c.Until, Limit: c.Limit}, &res); err != nil {
		return err
	}
	// One JSON row per line, as VictoriaLogs sends them.
	for _, r := range res.Rows {
		if _, err := stdout.Write(append(r, '\n')); err != nil {
			return err
		}
	}
	if res.Truncated {
		_, err := os.Stderr.WriteString("jobshop: more rows; raise --limit or narrow the query\n")
		return err
	}
	return nil
}

type journalBackfillCmd struct {
	Since time.Duration `help:"Only sessions closed this recently, e.g. 168h (open sessions always). Default: all."`
}

func (c journalBackfillCmd) Run(g *Globals) error {
	return g.callTimeout(time.Hour, rpc.MethodJournalBackfill, rpc.JournalBackfillParams{Since: c.Since}, nil)
}

type eventsCmd struct {
	Since  int64    `help:"Replay history after this seq first."`
	Kind   []string `help:"Only these kinds (ticket, run, session); repeatable."`
	Label  []string `help:"Only tickets with one of these labels; repeatable."`
	Follow bool     `help:"Reconnect from the last seq after a lagged event or error." default:"true" negatable:""`
}

// Run prints events.subscribe as JSON lines until Ctrl-C (#147).
func (c eventsCmd) Run(g *Globals) error {
	sock := g.Socket
	if sock == "" {
		r, err := g.root()
		if err != nil {
			return err
		}
		sock = r.AdminSocket()
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	enc := json.NewEncoder(stdout)
	since := c.Since
	for {
		cl, err := rpc.Dial(ctx, sock)
		if err != nil {
			return err
		}
		res, err := cl.Events(ctx, rpc.EventsSubscribeParams{SinceSeq: since, Kinds: c.Kind, Labels: c.Label}, func(ev rpc.Event) {
			_ = enc.Encode(ev)
		})
		_ = cl.Close()
		if ctx.Err() != nil {
			return nil
		}
		if err != nil {
			return err
		}
		if !c.Follow || !res.Lagged {
			return nil
		}
		since = res.Seq
	}
}

// LogFlags set the level and format of the log handler shared by serve,
// desk, ingest and gateway (JOB-49).
type LogFlags struct {
	LogLevel  string `help:"Log level: debug, info, warn or error." env:"JOBSHOP_LOG_LEVEL" default:"info"`
	LogFormat string `help:"Log format: text or json." env:"JOBSHOP_LOG_FORMAT" default:"text" enum:"text,json"`
}

// logger builds the process logger on stderr.
func (f LogFlags) logger() (*slog.Logger, error) { return f.loggerTo(os.Stderr) }

func (f LogFlags) loggerTo(w io.Writer) (*slog.Logger, error) {
	var lvl slog.Level
	if err := lvl.UnmarshalText([]byte(strings.TrimSpace(f.LogLevel))); err != nil {
		return nil, fmt.Errorf("--log-level %q: want debug, info, warn or error", f.LogLevel)
	}
	opts := &slog.HandlerOptions{Level: lvl}
	var h slog.Handler
	switch f.LogFormat {
	case "", "text":
		h = slog.NewTextHandler(w, opts)
	case "json":
		h = slog.NewJSONHandler(w, opts)
	default:
		return nil, fmt.Errorf("--log-format %q: want text or json", f.LogFormat)
	}
	return slog.New(logctx.NewHandler(h)), nil
}
