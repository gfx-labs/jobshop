package config

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"strings"
	"time"

	"github.com/gfx-labs/jobshop/pkg/pack"
)

// DefaultJournalLagMax is when unshipped journal frames become an
// attention item (#530).
const DefaultJournalLagMax = 10 * time.Minute

// Journal configures journal shipping and search (#530).
type Journal struct {
	// VictoriaLogs is where frames are shipped and searched. Absent: no
	// shipping, and journal.search errors.
	VictoriaLogs *VictoriaLogs `yaml:"victorialogs"`
	// LagMax is the oldest unshipped frame age that raises attention
	// journal-lag (Go duration). Default 10m.
	LagMax Days `yaml:"lag_max"`
	// Compress compresses closed sessions' journals with zstd (#631).
	Compress JournalCompress `yaml:"compress"`
}

// JournalCompress compresses a closed session's journal.ndjson to
// journal.ndjson.zst (acphost#74). Readers serve both forms.
type JournalCompress struct {
	// After is how long after a session closed its journal is compressed
	// (Go duration or Nd). Empty: off.
	After Days `yaml:"after"`
	// Level is the zstd level, 1-22. 0: 3.
	Level int `yaml:"level"`
}

// Sessions configures closed session directories (#1324). Host-only.
type Sessions struct {
	// PruneAfter is how long after a session closed its directory is
	// pruned to the journal, spec and exit files (Go duration or Nd). A
	// dir with a live host or an open ticket is never touched. Empty:
	// off, nothing is removed.
	PruneAfter Days `yaml:"prune_after"`
}

// VictoriaLogs is one VictoriaLogs instance.
type VictoriaLogs struct {
	// URL is the base URL, e.g. http://127.0.0.1:9428.
	URL string `yaml:"url"`
	// Headers go on every request. ${VAR} expands from the controller env.
	Headers map[string]string `yaml:"headers"`
	// RetentionHint is the instance's retention as set on its side, for
	// display only: jobshop does not delete rows.
	RetentionHint string `yaml:"retention_hint"`
}

// HeaderValues returns Headers with ${VAR} expanded by getenv.
func (v VictoriaLogs) HeaderValues(getenv func(string) string) map[string]string {
	return expandValues(v.Headers, getenv)
}

func (j Journal) check() error {
	if err := cmp.Or(
		j.LagMax.check("journal.lag_max", "10m"),
		j.Compress.After.check("journal.compress.after", "24h"),
	); err != nil {
		return err
	}
	if l := j.Compress.Level; l < 0 || l > 22 {
		return fmt.Errorf("journal.compress.level %d must be 1-22 (0: 3)", l)
	}
	if v := j.VictoriaLogs; v != nil {
		if _, err := checkHTTPURL("journal.victorialogs.url", v.URL); err != nil {
			return err
		}
	}
	return nil
}

// Dur is an optional Go duration string (e.g. "30s", "10m").
type Dur string

// Or parses d as a positive duration, returning fallback when unset or invalid.
func (d Dur) Or(fallback time.Duration) time.Duration {
	if v, err := time.ParseDuration(string(d)); err == nil && v > 0 {
		return v
	}
	return fallback
}

// OrOff parses d, returning 0 when d == "off" and fallback when unset.
func (d Dur) OrOff(fallback time.Duration) time.Duration {
	if d == "off" {
		return 0
	}
	return d.Or(fallback)
}

func (d Dur) check(field string) error {
	if d != "" && d.Or(0) == 0 {
		return fmt.Errorf("%s %q must be a positive duration", field, d)
	}
	return nil
}

func (d Dur) checkNonNeg(field string) error {
	if d == "" {
		return nil
	}
	if v, err := time.ParseDuration(string(d)); err != nil || v < 0 {
		return fmt.Errorf("%s %q must be a non-negative duration", field, d)
	}
	return nil
}

func (d Dur) checkOrOff(field string) error {
	if d != "" && d != "off" && d.Or(0) == 0 {
		return fmt.Errorf("%s %q must be a positive duration or off", field, d)
	}
	return nil
}

func (d Dur) checkMin(field string, minDur time.Duration, minLabel string, allowOff bool) error {
	if d == "" || (allowOff && d == "off") {
		return nil
	}
	if v, err := time.ParseDuration(string(d)); err != nil || v < minDur {
		suffix := ""
		if allowOff {
			suffix = ", or off"
		}
		return fmt.Errorf("%s %q must be a duration of at least %s%s", field, d, minLabel, suffix)
	}
	return nil
}

// Days is an optional duration string accepting Go durations or "Nd" day counts.
type Days string

// Or parses d as a positive duration (Go duration or Nd), returning fallback when unset or invalid.
func (d Days) Or(fallback time.Duration) time.Duration {
	if v, err := parseDays(string(d)); err == nil && v > 0 {
		return v
	}
	return fallback
}

// OrZero parses d as a non-negative duration (Go duration or Nd), returning
// fallback when unset or invalid (preserving explicit 0).
func (d Days) OrZero(fallback time.Duration) time.Duration {
	if s := strings.TrimSpace(string(d)); s != "" {
		if v, err := parseDays(s); err == nil && v >= 0 {
			return v
		}
	}
	return fallback
}

func (d Days) check(field, example string) error {
	if d != "" && d.Or(0) == 0 {
		return fmt.Errorf("%s %q must be a positive duration (e.g. %s)", field, d, example)
	}
	return nil
}

func (d Days) checkNonNeg(field string) error {
	if s := strings.TrimSpace(string(d)); s != "" {
		if v, err := parseDays(s); err != nil || v < 0 {
			return fmt.Errorf("%s %q must be a duration (30m, 14d) or 0", field, s)
		}
	}
	return nil
}

// checkHTTPURL parses raw and verifies it is an absolute http or https URL with a host.
func checkHTTPURL(where, raw string) (*url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, fmt.Errorf("%s %q must be an http or https URL", where, raw)
	}
	return u, nil
}

// checkGlobs validates path.Match globs. When nonEmpty is true, empty entries are rejected.
func checkGlobs(where string, globs []string, nonEmpty bool) error {
	for _, g := range globs {
		if nonEmpty && g == "" {
			return fmt.Errorf("%s: bad glob %q", where, g)
		}
		if _, err := path.Match(g, ""); err != nil {
			return fmt.Errorf("%s: bad glob %q: %w", where, g, err)
		}
	}
	return nil
}

func checkName(where, v string) error {
	if !pack.NamePattern.MatchString(v) {
		return fmt.Errorf("%s %q must match %s", where, v, pack.NamePattern)
	}
	return nil
}

// parseDays is time.ParseDuration that also takes "Nd".
func parseDays(s string) (time.Duration, error) {
	if n, ok := strings.CutSuffix(s, "d"); ok {
		const maxDays = (1<<63 - 1) / (24 * time.Hour)
		var days int64
		if _, err := fmt.Sscanf(n, "%d", &days); err != nil || fmt.Sprint(days) != n || days > int64(maxDays) || days < -int64(maxDays) {
			return 0, fmt.Errorf("bad day count %q", s)
		}
		return time.Duration(days) * 24 * time.Hour, nil
	}
	return time.ParseDuration(s)
}

// Limits are host-wide caps (#281).
type Limits struct {
	// MaxSessions caps supervisor-started sessions across all ticket
	// pools. 0 means no host cap.
	MaxSessions int `yaml:"max_sessions"`
	// Cgroup splits the controller's delegated cgroup into the controller
	// and its sessions, so session load cannot starve the controller
	// (JOB-91). Nil: one cgroup, as before.
	Cgroup *HostCgroup `yaml:"cgroup"`
	// CgroupDriver is how session cgroups are made (#944): "cgroupfs"
	// (the default) under the controller's delegated cgroup, or "systemd":
	// a transient scope per session in SessionsSlice, from the manager the
	// controller runs under. systemd needs no Delegate= on the unit, so a
	// restart with live limited sessions works; the controller must be in
	// that manager's tree (a user unit, or root).
	CgroupDriver string `yaml:"cgroup_driver"`
	// SessionsSlice is the slice session scopes go in with the systemd
	// driver. Default DefaultSessionsSlice.
	SessionsSlice string `yaml:"sessions_slice"`
}

// Cgroup drivers for limits.cgroup_driver.
const (
	CgroupDriverCgroupfs = "cgroupfs"
	CgroupDriverSystemd  = "systemd"
	DefaultSessionsSlice = "jobshop-sessions.slice"
)

// Systemd reports whether session cgroups are systemd scopes.
func (l Limits) Systemd() bool { return l.CgroupDriver == CgroupDriverSystemd }

// Slice is SessionsSlice or its default.
func (l Limits) Slice() string { return cmp.Or(l.SessionsSlice, DefaultSessionsSlice) }

// checkDriver validates the driver and slice. It returns a warning when
// limits.cgroup sets values the controller cannot apply with systemd:
// those belong on the slice unit.
func (l Limits) checkDriver() (string, error) {
	switch l.CgroupDriver {
	case "", CgroupDriverCgroupfs, CgroupDriverSystemd:
	default:
		return "", fmt.Errorf("limits.cgroup_driver %q: want %s or %s", l.CgroupDriver, CgroupDriverCgroupfs, CgroupDriverSystemd)
	}
	if l.SessionsSlice != "" {
		if !l.Systemd() {
			return "", fmt.Errorf("limits.sessions_slice needs limits.cgroup_driver: systemd")
		}
		name, ok := strings.CutSuffix(l.SessionsSlice, ".slice")
		if !ok || name == "" || strings.ContainsAny(name, "/ ") {
			return "", fmt.Errorf("limits.sessions_slice %q: want a slice unit name such as %s", l.SessionsSlice, DefaultSessionsSlice)
		}
	}
	if hc := l.Cgroup; l.Systemd() && hc != nil && (hc.SessionsCPU != "" || hc.SessionsCPUWeight != 0 || hc.ControllerCPUWeight != 0) {
		return "limits.cgroup sessions_cpu and the cpu weights are ignored with cgroup_driver systemd: set CPUQuota= and CPUWeight= on " + l.Slice() + " and the controller's unit", nil
	}
	return "", nil
}

// Cgroup weight bounds and defaults (cpu.weight, kernel range 1-10000).
const (
	cgroupWeightMax         = 10000
	DefaultSessionsWeight   = 100
	DefaultControllerWeight = 1000
)

// HostCgroup tunes the two children of the controller's delegated cgroup:
// <own>/controller holds the controller and what it runs itself (admission
// and other hooks, git), <own>/sessions every session host and agent. It
// needs a delegated cgroup (Delegate= on the unit); without one the
// controller logs a warning and runs unsplit.
type HostCgroup struct {
	// SessionsCPU caps all sessions together, in CPUs ("5", "0.5"), as
	// cpu.max. Unset: no cap below the slice's own. Leave the slice room
	// above it: the gap is what the controller can always use.
	SessionsCPU string `yaml:"sessions_cpu"`
	// SessionsCPUWeight and ControllerCPUWeight are cpu.weight of the two
	// children (1-10000), the share each gets when the slice is full.
	// Defaults 100 and 1000.
	SessionsCPUWeight   int `yaml:"sessions_cpu_weight"`
	ControllerCPUWeight int `yaml:"controller_cpu_weight"`
}

// SessionsWeight is SessionsCPUWeight or its default.
func (h HostCgroup) SessionsWeight() int {
	return cmp.Or(h.SessionsCPUWeight, DefaultSessionsWeight)
}

// ControllerWeight is ControllerCPUWeight or its default.
func (h HostCgroup) ControllerWeight() int {
	return cmp.Or(h.ControllerCPUWeight, DefaultControllerWeight)
}

// SessionsCPUMax is SessionsCPU as a cpu.max value, "max" when unset.
func (h HostCgroup) SessionsCPUMax() (string, error) {
	v, err := CgroupLimits{CPU: h.SessionsCPU}.CPUMax()
	if err != nil {
		return "", fmt.Errorf("limits.cgroup.sessions_cpu: %w", err)
	}
	if v == "" {
		return "max", nil
	}
	return v, nil
}

func (h *HostCgroup) check() error {
	if h == nil {
		return nil
	}
	if _, err := h.SessionsCPUMax(); err != nil {
		return err
	}
	for _, w := range []struct {
		k string
		v int
	}{{"sessions_cpu_weight", h.SessionsCPUWeight}, {"controller_cpu_weight", h.ControllerCPUWeight}} {
		if w.v < 0 || w.v > cgroupWeightMax {
			return fmt.Errorf("limits.cgroup.%s %d must be 1-%d", w.k, w.v, cgroupWeightMax)
		}
	}
	return nil
}

// Telemetry configures observability.
type Telemetry struct {
	// MetricsListen is the TCP address for Prometheus /metrics, e.g.
	// 127.0.0.1:9464. Empty: no metrics server.
	MetricsListen string `yaml:"metrics_listen"`
	// OTLPEndpoint is an OTLP/HTTP base URL (e.g. http://127.0.0.1:4318);
	// traces go to /v1/traces and logs to /v1/logs. Empty: no export.
	OTLPEndpoint string `yaml:"otlp_endpoint"`
	// OTLPTracesEndpoint and OTLPLogsEndpoint are full URLs that override
	// the base for one signal (VictoriaTraces and VictoriaLogs use their own
	// paths). Either one alone enables that signal.
	OTLPTracesEndpoint string `yaml:"otlp_traces_endpoint"`
	OTLPLogsEndpoint   string `yaml:"otlp_logs_endpoint"`
	// OTLPHeaders are sent on every export. Values expand ${VAR} from the
	// controller environment so tokens stay out of the file.
	OTLPHeaders map[string]string `yaml:"otlp_headers"`
	// Instance names this jobshop on every signal (service.instance.id
	// and jobshop.instance, JOB-106). Empty: the root directory's base
	// name, or hostname:root when that is "jobshop".
	Instance string `yaml:"instance"`
	// Resource adds resource attributes to traces, logs and metrics, e.g.
	// deployment.environment. Values expand ${VAR} like OTLPHeaders.
	Resource map[string]string `yaml:"resource"`
}

// ResourceAttrs returns Resource with ${VAR} expanded by getenv.
func (t Telemetry) ResourceAttrs(getenv func(string) string) map[string]string {
	return expandValues(t.Resource, getenv)
}

// TracesURL is the traces export URL, or "" for none.
func (t Telemetry) TracesURL() string { return t.signalURL(t.OTLPTracesEndpoint, "/v1/traces") }

// LogsURL is the logs export URL, or "" for none.
func (t Telemetry) LogsURL() string { return t.signalURL(t.OTLPLogsEndpoint, "/v1/logs") }

func (t Telemetry) signalURL(full, path string) string {
	if full != "" {
		return full
	}
	if t.OTLPEndpoint == "" {
		return ""
	}
	return strings.TrimSuffix(t.OTLPEndpoint, "/") + path
}

// Headers returns OTLPHeaders with ${VAR} expanded by getenv. Expansion
// happens at use, not parse, so config show never prints secrets.
func (t Telemetry) Headers(getenv func(string) string) map[string]string {
	return expandValues(t.OTLPHeaders, getenv)
}

func expandValues(m map[string]string, getenv func(string) string) map[string]string {
	if len(m) == 0 {
		return nil
	}
	h := make(map[string]string, len(m))
	for k, v := range m {
		h[k] = os.Expand(v, getenv)
	}
	return h
}

// DefaultReloadDebounce is reload.debounce when unset (#533).
const DefaultReloadDebounce = 2 * time.Second

// ReloadConfig turns on watch-and-reload (#533). Off by default.
type ReloadConfig struct {
	// Watch reloads after jobshop.yaml, an include or a file in a pack
	// dir changes.
	Watch bool `yaml:"watch"`
	// Debounce waits this long after the last change (Go duration).
	// Default 2s.
	Debounce Dur `yaml:"debounce,omitempty"`
}

// Store drivers (#493).
const (
	StoreSQLite   = "sqlite"
	StorePostgres = "postgres"
)

// Store selects the ticket store backend (#493). The default is SQLite
// at Root.DB. The controller reads it at start; a change takes effect
// on restart.
type Store struct {
	// Driver is "sqlite" (default) or "postgres".
	Driver string `yaml:"driver"`
	// DSNFile holds the Postgres connection string (a URL or libpq
	// key=value string), kept out of the config because it may carry
	// a password. Required for postgres.
	DSNFile Secret `yaml:"dsn_file"`
}

// DriverName is Driver, or sqlite when unset.
func (s Store) DriverName() string { return cmp.Or(s.Driver, StoreSQLite) }

func (s Store) check() error {
	switch s.DriverName() {
	case StoreSQLite:
		if !s.DSNFile.IsZero() {
			return fmt.Errorf("store: dsn_file is for driver postgres")
		}
	case StorePostgres:
		if s.DSNFile.IsZero() {
			return fmt.Errorf("store: driver postgres needs dsn_file")
		}
	default:
		return fmt.Errorf("store: unknown driver %q (want sqlite or postgres)", s.Driver)
	}
	return nil
}

// DSN reads the Postgres connection string, with relative paths taken
// from dir.
func (s Store) DSN(ctx context.Context, dir string) (string, error) {
	b, err := ReadSecret(ctx, s.DSNFile.In(dir))
	if err != nil {
		return "", fmt.Errorf("store: dsn_file: %w", err)
	}
	dsn := string(bytes.TrimSpace(b))
	if dsn == "" {
		return "", fmt.Errorf("store: dsn_file %s is empty", s.DSNFile)
	}
	return dsn, nil
}

// FileName is the config file that marks a Jobshop root directory.
const FileName = "jobshop.yaml"

// Root is a Jobshop root directory. Everything the server owns lives under
// it, so one directory is one deployment.
type Root struct{ Dir string }

// Config returns the config file path.
func (r Root) Config() string { return filepath.Join(r.Dir, FileName) }

// DB returns the SQLite database path.
func (r Root) DB() string { return filepath.Join(r.Dir, "jobshop.db") }

// AdminSocket returns the admin socket path.
func (r Root) AdminSocket() string { return filepath.Join(r.Dir, "admin.sock") }

// Lock returns the controller lock file path.
func (r Root) Lock() string { return filepath.Join(r.Dir, "controller.lock") }

// SessionDir returns a session's directory (host record, journal, sockets).
func (r Root) SessionDir(id string) string { return filepath.Join(r.Dir, "sessions", id) }

// Path resolves a config path: absolute as is, else relative to the root.
func (r Root) Path(p string) string {
	if p == "" || filepath.IsAbs(p) {
		return p
	}
	return filepath.Join(r.Dir, p)
}

// ErrNoRoot means no root was given and none was found above the cwd.
var ErrNoRoot = errors.New("no jobshop root: pass --root, set JOBSHOP_ROOT, or run inside a directory containing " + FileName)

// FindRoot resolves the root: explicit dir if non-empty, else the nearest
// ancestor of start (inclusive) that contains jobshop.yaml.
func FindRoot(explicit, start string) (Root, error) {
	if explicit != "" {
		abs, err := filepath.Abs(explicit)
		if err != nil {
			return Root{}, err
		}
		if _, err := os.Stat(filepath.Join(abs, FileName)); err != nil {
			return Root{}, fmt.Errorf("root %s: %w", abs, err)
		}
		return Root{Dir: abs}, nil
	}
	dir, err := filepath.Abs(start)
	if err != nil {
		return Root{}, err
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, FileName)); err == nil {
			return Root{Dir: dir}, nil
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return Root{}, ErrNoRoot
		}
		dir = parent
	}
}

// HTTPRetry retries a url hook call. A transport error, HTTP 5xx or 429
// is retried; any other status is final. Attempts counts the first try,
// so 0 or 1 is no retry. Backoff (default 1s) doubles after each try up
// to MaxBackoff (default 30s); a Retry-After header replaces it, capped
// the same way. The hook's timeout bounds each try.
type HTTPRetry struct {
	Attempts   int `yaml:"attempts"`
	Backoff    Dur `yaml:"backoff"`
	MaxBackoff Dur `yaml:"max_backoff"`
}

// Tries is the number of tries, at least one.
func (r HTTPRetry) Tries() int { return max(r.Attempts, 1) }

// Wait is the backoff before try n (1-based, n >= 2).
func (r HTTPRetry) Wait(n int) time.Duration {
	d := r.Backoff.Or(time.Second)
	limit := r.Limit()
	for i := 2; i < n && d < limit; i++ {
		d *= 2
	}
	return min(d, limit)
}

// Limit is the longest wait between tries.
func (r HTTPRetry) Limit() time.Duration { return r.MaxBackoff.Or(30 * time.Second) }

// Budget is the most time all tries can take with per-try timeout t.
func (r HTTPRetry) Budget(t time.Duration) time.Duration {
	total := time.Duration(r.Tries()) * t
	for n := 2; n <= r.Tries(); n++ {
		total += r.Limit() // a Retry-After may wait up to the limit
	}
	return total
}

func (r HTTPRetry) check() error {
	if r.Attempts < 0 || r.Attempts > 20 {
		return fmt.Errorf("retry.attempts %d must be 0 to 20", r.Attempts)
	}
	return cmp.Or(r.Backoff.check("retry.backoff"), r.MaxBackoff.check("retry.max_backoff"))
}

// checkHookURL checks a hook's url, secret_file and retry: exactly one of
// command and url, and secret_file and retry only with url.
func checkHookURL(command, u string, secret Secret, retry HTTPRetry) error {
	if (command == "") == (u == "") {
		return errors.New("set exactly one of command and url")
	}
	if u == "" {
		if !secret.IsZero() {
			return errors.New("secret_file is for url hooks")
		}
		if retry != (HTTPRetry{}) {
			return errors.New("retry is for url hooks")
		}
		return nil
	}
	if _, err := checkHTTPURL("url", u); err != nil {
		return err
	}
	if secret.IsZero() {
		return errors.New("secret_file is required with url")
	}
	return retry.check()
}
