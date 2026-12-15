package cli

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/transport/desk"
	"github.com/gfx-labs/jobshop/pkg/transport/gateway"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

type deskCmd struct {
	LogFlags
	Action       string        `arg:"" optional:"" help:"View command: navigate, filter, select, attach, expand or collapse. Empty serves Desk."`
	Args         []string      `arg:"" optional:"" help:"View arguments as key=value, for example view=trace ref=js-123."`
	Session      string        `help:"Named chat session to target. Defaults to the calling agent's session."`
	UIDir        string        `name:"ui-dir" help:"Trusted Desk static build directory. Omit for API only." type:"existingdir"`
	Listen       string        `help:"Address to serve on. Non-loopback needs --allow-remote." default:"127.0.0.1:7480"`
	Host         []string      `help:"Extra Host header values to accept (e.g. a tailnet name); loopback is always accepted."`
	AllowRemote  bool          `help:"Allow a non-loopback listen address. Desk has no login; expose it only on a trusted network."`
	ChatPool     string        `help:"type: chat pool for Desk chat (escalation threads, new sessions). Empty disables sending." default:"operator"`
	ChatHistory  time.Duration `help:"How long closed chats stay in the chat list. 0 lists open chats only." default:"72h"`
	UserHeader   string        `help:"Header an authenticating proxy sets to the user (e.g. Tailscale-User-Login). Writes record desk:<user>. Empty: no user."`
	BasePath     string        `help:"URL prefix Desk is served under behind a proxy, e.g. /desk/. The proxy may keep or strip it." default:"/"`
	TrustedProxy []string      `help:"Peer address or CIDR (repeatable) whose --user-header and X-Forwarded-Prefix Desk trusts. Required with --user-header. --base-path wins over X-Forwarded-Prefix."`
	Push         bool          `help:"Send Web Push notifications for new attention items. Browsers allow push only over HTTPS (or localhost)."`
	PushSubject  string        `name:"push-subject" help:"VAPID contact push services see (mailto: or https: URL)." default:"mailto:jobshop@localhost"`
	Favicon      string        `help:"Image file (SVG, PNG or ICO) used as the browser tab icon instead of the built-in one." type:"existingfile"`
}

// Run serves Jobshop Desk over the admin socket (#202).
func (c deskCmd) Run(g *Globals) error {
	if c.Action != "" {
		args := map[string]string{}
		for _, arg := range c.Args {
			key, value, ok := strings.Cut(arg, "=")
			if !ok || key == "" {
				return fmt.Errorf("desk: want key=value, got %q", arg)
			}
			args[key] = value
		}
		return g.call(rpc.MethodDeskCommand, rpc.DeskCommandParams{Session: c.Session, Action: c.Action, Args: args}, nil)
	}
	r, err := g.root()
	if err != nil {
		return err
	}
	// Always the admin socket, as for the gateway: JOBSHOP_SOCKET in an
	// agent's env names its session socket, which cannot list pools.
	sock := r.AdminSocket()
	if !desk.Loopback(c.Listen) && !c.AllowRemote {
		return fmt.Errorf("desk: %s is not a loopback address; pass --allow-remote to expose it", c.Listen)
	}
	base := desk.CleanBasePath(c.BasePath)
	if base == "" {
		return fmt.Errorf("desk: --base-path %q: want a path such as /desk/", c.BasePath)
	}
	proxies, err := desk.ParseTrustedProxies(c.TrustedProxy)
	if err != nil {
		return err
	}
	if c.UserHeader != "" && len(proxies) == 0 {
		return errors.New("desk: --user-header needs at least one --trusted-proxy")
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	tel, err := startTelemetry(ctx, r, "desk", c.LogFlags)
	if err != nil {
		return err
	}
	defer func() { _ = tel.Shutdown(context.WithoutCancel(ctx)) }()
	log := tel.Log.With("component", "desk")
	cfg := desk.Config{Hosts: c.Host, ChatPool: c.ChatPool, ChatHistory: c.ChatHistory, UserHeader: c.UserHeader, BasePath: base, TrustedProxies: proxies, Root: r.Dir}
	if c.Favicon != "" {
		if cfg.Favicon, err = os.ReadFile(c.Favicon); err != nil {
			return fmt.Errorf("desk: --favicon: %w", err)
		}
	}
	if c.Push {
		// Under the root, with the key and subscriptions: only Desk reads it.
		cfg.Push = &desk.Push{File: filepath.Join(r.Dir, "desk", "push.json"), Subject: c.PushSubject}
	}
	d := desk.New(cfg, desk.Socket{Path: sock}, log)
	if c.UIDir != "" {
		root, err := os.OpenRoot(c.UIDir)
		if err != nil {
			return fmt.Errorf("desk: --ui-dir: %w", err)
		}
		defer func() { _ = root.Close() }()
		if err := d.MountUI(root.FS()); err != nil {
			return fmt.Errorf("desk: --ui-dir: %w", err)
		}
	}
	srv := &http.Server{
		Handler:           d.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
	}
	ln, err := net.Listen("tcp", c.Listen)
	if err != nil {
		return err
	}
	if err := d.Start(ctx); err != nil {
		return err
	}
	srv.BaseContext = func(net.Listener) context.Context { return ctx }
	go func() {
		<-ctx.Done()
		sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(sctx)
	}()
	log.Info("desk: serving", "url", "http://"+ln.Addr().String()+base)
	if err := srv.Serve(ln); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

type gatewayCmd struct {
	LogFlags
	Name string `arg:"" help:"A2A gateway name under gateway: in jobshop.yaml."`
}

func (c gatewayCmd) Run(g *Globals) error {
	r, err := g.root()
	if err != nil {
		return err
	}
	cfg, err := config.Load(r)
	if err != nil {
		return err
	}
	gc, ok := cfg.Gateway[c.Name]
	if !ok {
		return fmt.Errorf("no gateway %q in %s", c.Name, r.Config())
	}
	tok, err := config.ReadSecret(context.Background(), gc.TokenFile.In(r.Dir))
	if err != nil {
		return fmt.Errorf("gateway %s: token: %w", c.Name, err)
	}
	// Always the admin socket: JOBSHOP_SOCKET in an agent's env names its
	// session socket, which cannot send to other sessions.
	sock := r.AdminSocket()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	tel, err := startTelemetry(ctx, r, "gateway", c.LogFlags)
	if err != nil {
		return err
	}
	defer func() { _ = tel.Shutdown(context.WithoutCancel(ctx)) }()
	log := tel.Log.With("gateway", c.Name)
	if gc.Network != config.GatewayA2A {
		return fmt.Errorf("gateway %s: network %q: only a2a is supported (Matrix and Discord were removed, use Desk)", c.Name, gc.Network)
	}
	// The token goes only into the Authorization header (#547).
	a := gateway.NewA2A(gateway.A2AConfig{
		Name: c.Name, URL: gc.URL, Token: strings.TrimSpace(string(tok)), Pool: gc.Pool,
		Escalations: gc.Escalations, Poll: gc.PollDuration(), DeskURL: gc.DeskURL,
	}, socketController{sock: sock}, log)
	log.Info("gateway: running", "network", gc.Network, "url", gc.URL, "escalations", gc.Escalations)
	return a.Run(ctx)
}

// socketController dials the admin socket per call, so a controller
// restart costs one failed call, not a dead gateway.
type socketController struct{ sock string }

func (s socketController) call(ctx context.Context, method string, p, out any) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	c, err := rpc.Dial(ctx, s.sock)
	if err != nil {
		return err
	}
	defer func() { _ = c.Close() }()
	return c.Call(ctx, method, p, out)
}

func (s socketController) Send(ctx context.Context, p rpc.SessionSendParams) (rpc.SessionSendResult, error) {
	var res rpc.SessionSendResult
	return res, s.call(ctx, rpc.MethodSessionSend, p, &res)
}

func (s socketController) List(ctx context.Context, p rpc.ListParams) ([]domain.Ticket, error) {
	var res []domain.Ticket
	return res, s.call(ctx, rpc.MethodTicketList, p, &res)
}

func (s socketController) Show(ctx context.Context, id string) (rpc.ShowResult, error) {
	var res rpc.ShowResult
	return res, s.call(ctx, rpc.MethodTicketShow, rpc.IDParams{ID: id}, &res)
}

func (s socketController) Update(ctx context.Context, p rpc.UpdateParams) (domain.Ticket, error) {
	var res domain.Ticket
	return res, s.call(ctx, rpc.MethodTicketUpdate, p, &res)
}

func (s socketController) Comment(ctx context.Context, p rpc.CommentParams) error {
	return s.call(ctx, rpc.MethodCommentAdd, p, nil)
}

func (s socketController) Events(ctx context.Context, p rpc.EventsSubscribeParams, fn func(rpc.Event)) (rpc.EventsSubscribeResult, error) {
	c, err := rpc.Dial(ctx, s.sock)
	if err != nil {
		return rpc.EventsSubscribeResult{Seq: p.SinceSeq}, err
	}
	defer func() { _ = c.Close() }()
	return c.Events(ctx, p, fn)
}

func (s socketController) Subscribe(ctx context.Context, p rpc.SessionSubscribeParams, fn func(rpc.SessionEvent)) (rpc.SessionSubscribeResult, error) {
	c, err := rpc.Dial(ctx, s.sock)
	if err != nil {
		return rpc.SessionSubscribeResult{Seq: p.SinceSeq}, err
	}
	defer func() { _ = c.Close() }()
	return c.Subscribe(ctx, p, fn)
}
