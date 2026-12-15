package cli

import (
	"bufio"
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"

	host "github.com/gfx-labs/acphost/pkg/acphost"

	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

type sessionCmd struct {
	New      sessionNewCmd      `cmd:"" help:"Register a session and open its CLI socket (admin). Phase 2 starts agents automatically."`
	List     sessionListCmd     `cmd:"" help:"List sessions with live host state, plus orphaned hosts (admin)."`
	Reap     sessionReapCmd     `cmd:"" help:"Stop hosts with no open session; with --closed also delete old closed session dirs (admin)."`
	Restart  sessionRestartCmd  `cmd:"" help:"Restart a session's host with a fresh spec, keeping its conversation and claims (admin)."`
	Attach   sessionAttachCmd   `cmd:"" help:"Follow a session's conversation; --rw also sends stdin lines as messages. Ctrl-C detaches."`
	Journal  sessionJournalCmd  `cmd:"" help:"Print a session's journal frames as JSON lines, redacted, through the controller (own session, admin or session-journal grant)."`
	Prompt   sessionPromptCmd   `cmd:"" help:"Print the prompt a session's next turn would get, each part labeled by source (admin)."`
	Sandbox  sessionSandboxCmd  `cmd:"" help:"Print the sandbox mounts and bwrap argv a session's next spawn would use (admin)."`
	Cordon   sessionCordonCmd   `cmd:"" help:"Take a session out of rotation: it finishes its ticket and claims nothing new, but stays open (admin or session-cordon grant)."`
	Uncordon sessionUncordonCmd `cmd:"" help:"Return a cordoned session to rotation."`
	Drain    sessionDrainCmd    `cmd:"" help:"Cordon a session and end it once it holds nothing."`
	Close    sessionCloseCmd    `cmd:"" help:"End a session now and free its slot: a running turn is cancelled and each claimed ticket goes back to its pool, or to --handoff, without counting a failure. --dry-run lists what it holds (admin or session-close grant)."`
	Config   sessionConfigCmd   `cmd:"" help:"Set ACP config options (model=<route> effort=<level>) on one session, applied between turns; --reset goes back to the pool's (admin or session-config grant)."`
	Rename   sessionRenameCmd   `cmd:"" help:"Set this session's display name, a non-unique label for lists; --id renames another (admin or session-rename grant). An empty name restores the default."`
}

type sessionRenameCmd rpc.SessionRenameParams

func (c sessionRenameCmd) Run(g *Globals) error {
	return g.call(rpc.MethodSessionRename, rpc.SessionRenameParams(c), nil)
}

type sessionConfigCmd struct {
	ID      string   `arg:"" help:"Session id."`
	Options []string `arg:"" optional:"" help:"<id>=<value> pairs, e.g. model=openai-oauth:gpt-5 effort=high."`
	Reset   bool     `help:"Drop the session's override first, back to the pool's values."`
}

func (c sessionConfigCmd) Run(g *Globals) error {
	p := rpc.SessionConfigParams{ID: c.ID, Reset: c.Reset, Options: map[string]string{}}
	for _, kv := range c.Options {
		k, v, ok := strings.Cut(kv, "=")
		if !ok || k == "" || v == "" {
			return fmt.Errorf("option %q: want <id>=<value>", kv)
		}
		p.Options[k] = v
	}
	return g.call(rpc.MethodSessionConfig, p, nil)
}

type sessionCordonCmd struct {
	ID string `arg:"" help:"Session id."`
}

func (c sessionCordonCmd) Run(g *Globals) error {
	return g.call(rpc.MethodSessionCordon, rpc.SessionCordonParams{ID: c.ID}, nil)
}

type sessionUncordonCmd sessionCordonCmd

func (c sessionUncordonCmd) Run(g *Globals) error {
	return g.call(rpc.MethodSessionCordon, rpc.SessionCordonParams{ID: c.ID, Uncordon: true}, nil)
}

type sessionDrainCmd sessionCordonCmd

func (c sessionDrainCmd) Run(g *Globals) error {
	return g.call(rpc.MethodSessionCordon, rpc.SessionCordonParams{ID: c.ID, Drain: true}, nil)
}

type sessionCloseCmd rpc.SessionCloseParams

func (c sessionCloseCmd) Run(g *Globals) error {
	return g.call(rpc.MethodSessionClose, rpc.SessionCloseParams(c), nil)
}

// sessionPromptCmd shows pool prompt, prompt rules and ticket as the
// session's next turn would get them. Rule commands run.
type sessionPromptCmd struct {
	ID   string `arg:"" help:"Session id."`
	JSON bool   `name:"json" help:"Print the parts as JSON."`
}

func (c sessionPromptCmd) Run(g *Globals) error {
	if c.JSON {
		return g.call(rpc.MethodSessionPrompt, rpc.SessionPromptParams{ID: c.ID}, nil)
	}
	var res rpc.SessionPromptResult
	if err := g.call(rpc.MethodSessionPrompt, rpc.SessionPromptParams{ID: c.ID}, &res); err != nil {
		return err
	}
	_, err := fmt.Print(res.Text)
	return err
}

// sessionSandboxCmd prints the mounts and bwrap argv the session's next
// spawn would use (#262), and its isolation user and cgroup (#388).
type sessionSandboxCmd struct {
	ID   string `arg:"" help:"Session id."`
	JSON bool   `name:"json" help:"Print the result as JSON."`
}

func (c sessionSandboxCmd) Run(g *Globals) error {
	if c.JSON {
		return g.call(rpc.MethodSessionSandbox, rpc.SessionSandboxParams{ID: c.ID}, nil)
	}
	var res rpc.SessionSandboxResult
	if err := g.call(rpc.MethodSessionSandbox, rpc.SessionSandboxParams{ID: c.ID}, &res); err != nil {
		return err
	}
	if u := res.User; u != nil {
		slot := ""
		if res.Slot != nil {
			slot = fmt.Sprintf(" (per-session slot %d)", *res.Slot)
		}
		fmt.Printf("user uid %d gid %d mapped to %d:%d%s, groups %v\n", u.UID, u.GID, u.MapUID, u.MapGID, slot, u.Groups)
	}
	if cg := res.Cgroup; cg != nil {
		fmt.Printf("cgroup %s: cpu.max %q memory.max %q memory.high %q swap.max %q pids.max %d\n",
			res.CgroupPath, cg.CPUMax, cg.MemoryMax, cg.MemoryHigh, cg.SwapMax, cg.PidsMax)
	}
	if res.Sandbox == nil {
		fmt.Printf("session %s (pool %s): not sandboxed\n", res.Session, res.Pool)
		if res.Error != "" {
			fmt.Println("error:", res.Error)
		}
		return nil
	}
	s := res.Sandbox
	fmt.Printf("session %s (pool %s): %s, network %s\n", res.Session, res.Pool, s.Backend, cmp.Or(s.Network, "host"))
	if len(s.Deny) > 0 {
		fmt.Println("deny", strings.Join(s.Deny, " "))
	}
	for _, m := range s.RO {
		fmt.Println("ro  ", m.Src)
	}
	for _, m := range s.RW {
		fmt.Println("rw  ", m.Src)
	}
	for _, o := range s.Overlay {
		fmt.Printf("overlay %s (%s): %s\n", o.Dst, cmp.Or(o.Mode, "ro"), strings.Join(o.Layers, " "))
	}
	for _, h := range s.Hide {
		fmt.Println("hide", h)
	}
	fmt.Println("env ", strings.Join(s.EnvKeep, " "))
	if res.Error != "" {
		fmt.Println("error:", res.Error)
		return nil
	}
	fmt.Println("argv:", strings.Join(res.Argv, " "))
	return nil
}

type sessionAttachCmd struct {
	ID     string `arg:"" help:"Session id."`
	Since  *int64 `help:"Start after this journal seq (default: the last 50 frames)."`
	JSON   bool   `name:"json" help:"Print raw journal frames."`
	Follow bool   `default:"true" negatable:"" help:"Keep following new frames."`
	RW     bool   `name:"rw" help:"Send each stdin line as a message (admin; the pool must set attach: rw). A line starting with ! interrupts the turn."`
}

// Run reads the session's journal file directly rather than asking the
// controller to stream it: the host writes the journal even while the
// controller is down, and reading a file needs no new RPC (plan.md phase 3).
func (c sessionAttachCmd) Run(g *Globals) error {
	if c.RW {
		return c.runRW(g)
	}
	r, err := g.root()
	if err != nil {
		return err
	}
	path := filepath.Join(r.SessionDir(c.ID), host.JournalFile)
	since := int64(-50)
	if c.Since != nil {
		since = *c.Since
	}
	frames, off, err := host.ReadJournal(path, since)
	if err != nil {
		return err
	}
	render := &host.Renderer{W: stdout}
	show := func(f host.Frame) {
		if c.JSON {
			_, _ = stdout.Write(host.RawFrame(f))
			return
		}
		render.Render(f)
	}
	for _, f := range frames {
		show(f)
	}
	if !c.Follow {
		return nil
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	return host.FollowJournal(ctx, path, off, show)
}

type sessionListCmd rpc.SessionListParams

func (c sessionListCmd) Run(g *Globals) error {
	return g.call(rpc.MethodSessionList, rpc.SessionListParams(c), nil)
}

// sessionRestartCmd: a busy session restarts after its current turn; the
// conversation is resumed and held tickets stay claimed.
type sessionRestartCmd rpc.SessionRestartParams

func (c sessionRestartCmd) Run(g *Globals) error {
	return g.call(rpc.MethodSessionRestart, rpc.SessionRestartParams(c), nil)
}

type sessionReapCmd rpc.SessionReapParams

func (c sessionReapCmd) Run(g *Globals) error {
	return g.call(rpc.MethodSessionReap, rpc.SessionReapParams(c), nil)
}

type sessionNewCmd struct {
	Agent   string `required:"" help:"Agent name."`
	Pool    string `help:"Pool the session works."`
	Project string `help:"Project."`
	Key     string `help:"External key, e.g. matrix:<room>; unique while open."`
	Title   string `help:"Title."`
	Name    string `help:"Display name, a non-unique label for lists. Default: the pool's display_name, else pool and ticket title."`
	Repo    string `help:"Repo key (owner/name) of a pool keyed by repo: the session claims only that repo's tickets and works in its checkout. Needs --pool."`
}

func (c sessionNewCmd) Run(g *Globals) error {
	return g.call(rpc.MethodSessionNew, rpc.SessionNewParams{
		Project: c.Project, Pool: c.Pool, Agent: c.Agent, Key: c.Key, Title: c.Title, DisplayName: c.Name,
		Repo: c.Repo,
	}, nil)
}

// stdin is swapped by tests.
var stdin io.Reader = os.Stdin

// runRW is `session attach --rw`: output comes from session.subscribe
// rather than the journal file, since sending needs the controller anyway.
// Each stdin line is a session.send; "!text" interrupts the running turn.
// EOF or Ctrl-C detaches; the session keeps running.
func (c sessionAttachCmd) runRW(g *Globals) error {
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
	// Subscribe holds its connection's call open, so sends use another.
	sub, err := rpc.Dial(ctx, sock)
	if err != nil {
		return err
	}
	defer func() { _ = sub.Close() }()
	send, err := rpc.Dial(ctx, sock)
	if err != nil {
		return err
	}
	defer func() { _ = send.Close() }()
	// Refuse before reading input when the pool does not allow it.
	if err := send.Call(ctx, rpc.MethodSessionSend, rpc.SessionSendParams{ID: c.ID, Attach: true}, nil); err != nil {
		return err
	}
	var since int64
	if c.Since != nil {
		since = *c.Since
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		res, err := sub.Subscribe(ctx, rpc.SessionSubscribeParams{ID: c.ID, SinceSeq: since}, func(ev rpc.SessionEvent) {
			renderEvent(stdout, ev, c.JSON)
		})
		if err == nil && res.Closed {
			_, _ = fmt.Fprintf(stdout, "\n[session closed: %s]\n", res.Resolution)
		}
		done <- err
	}()
	lines := make(chan string)
	go func() {
		defer close(lines)
		sc := bufio.NewScanner(stdin)
		sc.Buffer(make([]byte, 64*1024), 1<<20)
		for sc.Scan() {
			select {
			case lines <- sc.Text():
			case <-ctx.Done():
				return
			}
		}
	}()
	for {
		select {
		case err := <-done:
			if ctx.Err() != nil {
				return nil
			}
			return err
		case line, ok := <-lines:
			if !ok {
				// EOF detaches; the session keeps running. The canceled
				// subscribe ends with a context error, which is expected.
				cancel()
				if err := <-done; err != nil && ctx.Err() == nil {
					return err
				}
				return nil
			}
			text, interrupt := strings.CutPrefix(line, "!")
			if strings.TrimSpace(text) == "" {
				continue
			}
			p := rpc.SessionSendParams{ID: c.ID, Text: text, Interrupt: interrupt, Attach: true}
			if err := send.Call(ctx, rpc.MethodSessionSend, p, nil); err != nil && ctx.Err() == nil {
				_, _ = fmt.Fprintf(os.Stderr, "send: %v\n", err)
			}
		}
	}
}

// renderEvent prints one session event: message text as it streams, one
// line per tool state change and turn boundary.
func renderEvent(w io.Writer, ev rpc.SessionEvent, raw bool) {
	if raw {
		_ = json.NewEncoder(w).Encode(ev)
		return
	}
	switch ev.Type {
	case rpc.EventTurnStart:
		_, _ = fmt.Fprintf(w, "\n> %s\n", ev.Text)
	case rpc.EventText:
		_, _ = fmt.Fprint(w, ev.Text)
	case rpc.EventTool:
		_, _ = fmt.Fprintf(w, "\n[tool %s: %s]\n", ev.Tool.Status, ev.Tool.Title)
	case rpc.EventTurnEnd:
		if ev.Error != "" {
			_, _ = fmt.Fprintf(w, "\n[turn error: %s]\n", ev.Error)
		} else {
			_, _ = fmt.Fprintf(w, "\n[turn end: %s]\n", ev.StopReason)
		}
	case rpc.EventState:
		_, _ = fmt.Fprintf(w, "[%s %s %s]\n", ev.Session, ev.Status, ev.Resolution)
	}
}
