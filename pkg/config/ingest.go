package config

import (
	"fmt"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"
)

// DefaultInboxRetention is how long terminal inbox items are kept.
const DefaultInboxRetention = 7 * 24 * time.Hour

// Ingest configures the ingest inbox (#321).
type Ingest struct {
	// Retention keeps dispatched, denied and failed items this long
	// after their last update (Go duration, or Nd for days). Default 7d
	// (JOB-63). Deliveries are deduped only within it.
	Retention string `yaml:"retention"`
	// Listen is the TCP address `jobshop ingest serve` listens on
	// (#334). Empty: 127.0.0.1:8740.
	Listen string `yaml:"listen"`
	// Spool is the SQLite database received deliveries wait in until
	// the drain (#339). Relative to the root; empty: ingest/spool.db.
	Spool string `yaml:"spool"`
	// Endpoints are the webhook endpoints, each with its own path and
	// secret (#339).
	Endpoints []IngestEndpoint `yaml:"endpoints"`
	// GitHubReconcile is how often failed GitHub App webhook deliveries
	// are redelivered (#335): a Go duration, "off", or empty for 15m.
	// Only github-app identities have a deliveries API; with none it is
	// off.
	GitHubReconcile string `yaml:"github_reconcile"`
	// Admission hooks run on pending inbox items (#348).
	Admission []AdmissionHook `yaml:"admission"`
	// Pollers read GitHub repos that send no webhook (#341) and write
	// inbox rows shaped like webhook deliveries.
	Pollers []IngestPoller `yaml:"pollers"`
	// Workers is where admission runs (#443): internal (default) in the
	// controller, external in `jobshop ingest work` processes.
	Workers string `yaml:"workers"`
	// Dispatch is where admitted items are dispatched (#633): internal
	// (default) in the controller, external in `jobshop ingest work
	// --dispatch` processes. Several dispatchers are safe either way.
	Dispatch string `yaml:"dispatch"`
	// WorkerMissing lists external mode with no worker heartbeat for
	// this Go duration as attention. Empty: 5m.
	WorkerMissing string `yaml:"worker_missing"`
	// BacklogAfter and BacklogMax list attention when more than
	// BacklogMax pending items are older than BacklogAfter. Empty: 10m
	// and 0.
	BacklogAfter string `yaml:"backlog_after"`
	BacklogMax   int    `yaml:"backlog_max"`
}

// Ingest endpoint sources.
const (
	IngestGitHub = "github"
	IngestLinear = "linear"
	// IngestGeneric is any other HMAC-signed JSON sender (#399).
	IngestGeneric = "generic"
)

// IngestSources are the endpoint sources.
var IngestSources = []string{IngestGitHub, IngestLinear, IngestGeneric}

// IngestEndpoint is one webhook endpoint (#339).
type IngestEndpoint struct {
	Name   string `yaml:"name"`
	Source string `yaml:"source"`
	// SecretFile is relative to the root. Identity instead names a
	// Linear identity (app or API key, #340) whose webhook_secret_file signs.
	SecretFile Secret `yaml:"secret_file"`
	Identity   string `yaml:"identity"`
	// Path defaults to /<source>/<name>.
	Path string `yaml:"path"`
	// Repos, GitHub only, allows deliveries for these owner/name repos.
	// Empty allows all, including deliveries with no repository.
	Repos []string `yaml:"repos"`
	// SignatureHeader, generic only, is the request header holding the
	// hex HMAC-SHA256 of the raw body, after SignaturePrefix (e.g.
	// "sha256=") is cut. DeliveryIDHeader, if set, names the sender's
	// delivery id; without one the body hash dedupes (#399).
	SignatureHeader  string `yaml:"signature_header"`
	SignaturePrefix  string `yaml:"signature_prefix"`
	DeliveryIDHeader string `yaml:"delivery_id_header"`
	// Map, generic only, says where the inbox subject fields are in the
	// JSON payload.
	Map IngestMap `yaml:"map"`
	// Implicit marks an endpoint made for an identity's webhook secret.
	Implicit bool `yaml:"-"`
}

// IngestMap maps a generic payload to inbox fields (#399). Each value
// is a dotted path into the JSON (`repo`, `prs.0`, `pull.head.sha`);
// NaturalKey is text with `{path}` parts filled the same way. An unset
// or missing path leaves the field empty.
type IngestMap struct {
	Kind       string `yaml:"kind" json:"kind,omitempty"`
	RepoOrTeam string `yaml:"repo_or_team" json:"repo_or_team,omitempty"`
	Number     string `yaml:"number" json:"number,omitempty"`
	Actor      string `yaml:"actor" json:"actor,omitempty"`
	CommentID  string `yaml:"comment_id" json:"comment_id,omitempty"`
	DeliveryID string `yaml:"delivery_id" json:"delivery_id,omitempty"`
	NaturalKey string `yaml:"natural_key" json:"natural_key,omitempty"`
}

// LinearWebhookPath is the shared path of implicit identity endpoints.
const LinearWebhookPath = "/linear/webhook"

var endpointName = regexp.MustCompile(`^[a-z0-9-]+$`)

// IngestEndpoints is ingest.endpoints plus an implicit endpoint
// linear-<identity> at /linear/webhook for every Linear identity
// with a webhook secret that no endpoint names, so #300 setups keep
// working.
func (c *Config) IngestEndpoints() []IngestEndpoint {
	out := slices.Clone(c.Ingest.Endpoints)
	named := map[string]bool{}
	for _, e := range out {
		if e.Identity != "" {
			named[e.Identity] = true
		}
	}
	for _, name := range c.IdentityNames() {
		id := c.Identities[name]
		if !IsLinear(id.Kind) || id.WebhookSecretFile.IsZero() || named[name] {
			continue
		}
		out = append(out, IngestEndpoint{
			Name: "linear-" + name, Source: IngestLinear, Identity: name,
			Path: LinearWebhookPath, Implicit: true,
		})
	}
	return out
}

// EndpointPath is Path or the default /<source>/<name>.
func (e IngestEndpoint) EndpointPath() string {
	if e.Path != "" {
		return e.Path
	}
	return "/" + e.Source + "/" + e.Name
}

func (c *Config) validateIngest() error {
	i := c.Ingest
	if i.Workers != "" && i.Workers != IngestWorkersInternal && i.Workers != IngestWorkersExternal {
		return fmt.Errorf("%s: ingest.workers %q must be internal or external", FileName, i.Workers)
	}
	if i.Dispatch != "" && i.Dispatch != IngestWorkersInternal && i.Dispatch != IngestWorkersExternal {
		return fmt.Errorf("%s: ingest.dispatch %q must be internal or external", FileName, i.Dispatch)
	}
	for k, v := range map[string]string{"worker_missing": i.WorkerMissing, "backlog_after": i.BacklogAfter} {
		if v != "" && Duration(v, 0) == 0 {
			return fmt.Errorf("%s: ingest.%s %q must be a positive duration", FileName, k, v)
		}
	}
	if i.BacklogMax < 0 {
		return fmt.Errorf("%s: ingest.backlog_max must not be negative", FileName)
	}
	if r := i.GitHubReconcile; r != "" && r != "off" {
		if d, err := time.ParseDuration(r); err != nil || d < time.Minute {
			return fmt.Errorf("%s: ingest.github_reconcile %q must be a duration of at least 1m, or off", FileName, r)
		}
	}
	names, paths := map[string]bool{}, map[string]string{}
	for _, e := range i.Endpoints {
		where := fmt.Sprintf("%s: ingest.endpoints %q", FileName, e.Name)
		if !endpointName.MatchString(e.Name) {
			return fmt.Errorf("%s: name must match [a-z0-9-]+", where)
		}
		if names[e.Name] {
			return fmt.Errorf("%s: duplicate name", where)
		}
		names[e.Name] = true
		if !slices.Contains(IngestSources, e.Source) {
			return fmt.Errorf("%s: source must be github, linear or generic", where)
		}
		if e.Source == IngestGeneric {
			if e.SignatureHeader == "" {
				return fmt.Errorf("%s: a generic endpoint needs signature_header", where)
			}
		} else if e.SignatureHeader != "" || e.SignaturePrefix != "" || e.DeliveryIDHeader != "" || e.Map != (IngestMap{}) {
			return fmt.Errorf("%s: signature_header, signature_prefix, delivery_id_header and map are for generic endpoints", where)
		}
		if e.SecretFile.IsZero() == (e.Identity == "") {
			return fmt.Errorf("%s: set exactly one of secret_file and identity", where)
		}
		if e.Identity != "" {
			id, ok := c.Identities[e.Identity]
			if !ok || !IsLinear(id.Kind) || id.WebhookSecretFile.IsZero() || e.Source != IngestLinear {
				return fmt.Errorf("%s: identity %q must be a Linear identity with webhook_secret_file, on a linear endpoint", where, e.Identity)
			}
		}
		if len(e.Repos) > 0 && e.Source != IngestGitHub {
			return fmt.Errorf("%s: repos is for github endpoints", where)
		}
		for _, r := range e.Repos {
			if !RepoPattern.MatchString(r) {
				return fmt.Errorf("%s: repo %q must be owner/name", where, r)
			}
		}
		p := e.EndpointPath()
		if !strings.HasPrefix(p, "/") || strings.ContainsAny(p, " {}") {
			return fmt.Errorf("%s: path %q must start with / and hold no spaces or braces", where, p)
		}
		if other, ok := paths[p]; ok {
			return fmt.Errorf("%s: path %s already used by %q", where, p, other)
		}
		paths[p] = e.Name
	}
	if err := c.validatePollers(names); err != nil {
		return err
	}
	// Implicit endpoints share /linear/webhook; an explicit endpoint
	// there would shadow them.
	for _, e := range c.IngestEndpoints() {
		if e.Implicit {
			if other, ok := paths[LinearWebhookPath]; ok {
				return fmt.Errorf("%s: ingest.endpoints %q uses %s, which identity %q's webhook secret also serves; name the identity in that endpoint instead", FileName, other, LinearWebhookPath, e.Identity)
			}
			break
		}
	}
	return nil
}

// IngestPoller polls GitHub repos into the inbox (#341).
type IngestPoller struct {
	Name   string   `yaml:"name"`
	Source string   `yaml:"source"` // github
	Repos  []string `yaml:"repos"`
	// Events are webhook event names: issues, issue_comment,
	// pull_request, pull_request_review. Empty: all four.
	Events []string `yaml:"events"`
	// Interval between polls, default 1m, at least 10s.
	Interval string `yaml:"interval"`
	// Identity is a github-app or github-token identity covering the
	// repos. Empty: the identity that covers each repo.
	Identity string `yaml:"identity"`
}

// PollerEvents are the events an ingest poller can read.
var PollerEvents = []string{"issues", "issue_comment", "pull_request", "pull_request_review"}

// DefaultPollInterval is a poller's interval when unset.
const DefaultPollInterval = time.Minute

// Every is the poll interval.
func (p IngestPoller) Every() time.Duration {
	return Duration(p.Interval, DefaultPollInterval)
}

// EventSet is Events, or all of them when empty.
func (p IngestPoller) EventSet() []string {
	if len(p.Events) == 0 {
		return PollerEvents
	}
	return p.Events
}

func (c *Config) validatePollers(endpoints map[string]bool) error {
	names := map[string]bool{}
	for _, p := range c.Ingest.Pollers {
		where := fmt.Sprintf("%s: ingest.pollers %q", FileName, p.Name)
		if !endpointName.MatchString(p.Name) {
			return fmt.Errorf("%s: name must match [a-z0-9-]+", where)
		}
		if names[p.Name] || endpoints[p.Name] {
			return fmt.Errorf("%s: name already used by a poller or endpoint", where)
		}
		names[p.Name] = true
		if p.Source != IngestGitHub {
			return fmt.Errorf("%s: source must be github", where)
		}
		if len(p.Repos) == 0 {
			return fmt.Errorf("%s: needs repos", where)
		}
		for _, r := range p.Repos {
			if !RepoPattern.MatchString(r) {
				return fmt.Errorf("%s: repo %q must be owner/name", where, r)
			}
		}
		for _, e := range p.Events {
			if !slices.Contains(PollerEvents, e) {
				return fmt.Errorf("%s: event %q must be one of %s", where, e, strings.Join(PollerEvents, ", "))
			}
		}
		if p.Interval != "" {
			if d, err := time.ParseDuration(p.Interval); err != nil || d < 10*time.Second {
				return fmt.Errorf("%s: interval %q must be a duration of at least 10s", where, p.Interval)
			}
		}
		if p.Identity != "" {
			id, ok := c.Identities[p.Identity]
			if !ok || (id.Kind != IdentityGitHubApp && id.Kind != IdentityGitHubToken) {
				return fmt.Errorf("%s: identity %q must be a github-app or github-token identity", where, p.Identity)
			}
			for _, r := range p.Repos {
				if !id.CoversRepo(r) {
					return fmt.Errorf("%s: identity %q does not cover %s", where, p.Identity, r)
				}
			}
		}
	}
	return nil
}

// DefaultIngestListen is the ingest serve address when unset.
const DefaultIngestListen = "127.0.0.1:8740"

// ListenAddr is Listen or the default.
func (i Ingest) ListenAddr() string {
	if i.Listen == "" {
		return DefaultIngestListen
	}
	return i.Listen
}

// SpoolPath is the spool database path under root.
func (i Ingest) SpoolPath(r Root) string {
	if i.Spool == "" {
		return filepath.Join(r.Dir, "ingest", "spool.db")
	}
	return r.Path(i.Spool)
}

// DefaultGitHubReconcile is the reconcile interval when unset.
const DefaultGitHubReconcile = 15 * time.Minute

// ReconcileEvery is the GitHub reconcile interval; 0 is off.
func (i Ingest) ReconcileEvery() time.Duration {
	if i.GitHubReconcile == "off" {
		return 0
	}
	return Duration(i.GitHubReconcile, DefaultGitHubReconcile)
}

// Ingest worker modes (#443).
const (
	IngestWorkersInternal = "internal"
	IngestWorkersExternal = "external"
)

// External reports that admission runs in `jobshop ingest work`, not the controller.
func (i Ingest) External() bool { return i.Workers == IngestWorkersExternal }

// ExternalDispatch reports that the controller does not dispatch
// admitted items: `jobshop ingest work --dispatch` does (#633).
func (i Ingest) ExternalDispatch() bool { return i.Dispatch == IngestWorkersExternal }

// WorkerMissingAfter is WorkerMissing or 5m.
func (i Ingest) WorkerMissingAfter() time.Duration { return Duration(i.WorkerMissing, 5*time.Minute) }

// BacklogAge is BacklogAfter or 10m.
func (i Ingest) BacklogAge() time.Duration { return Duration(i.BacklogAfter, 10*time.Minute) }

// RetentionDuration is Retention parsed, or the default.
func (i Ingest) RetentionDuration() time.Duration {
	return daysOr(i.Retention, DefaultInboxRetention)
}

// DefaultWriteKeyRetention is how long local write keys are kept (#415).
const DefaultWriteKeyRetention = 48 * time.Hour

// WriteKeys configures the write key cache (#415). The remote key or
// marker is the record; the local row only saves a remote check.
type WriteKeys struct {
	// Retention keeps keys this long, done or pending (Go duration or
	// Nd). Default 48h.
	Retention string `yaml:"retention"`
}

// RetentionDuration is Retention parsed, or the default.
func (w WriteKeys) RetentionDuration() time.Duration {
	return daysOr(w.Retention, DefaultWriteKeyRetention)
}

// DefaultArtifactMaxBytes caps one artifact's attachments (#508).
const DefaultArtifactMaxBytes = 10 << 20

// DefaultArtifactRetention is how long attachments are kept after ack.
const DefaultArtifactRetention = 90 * 24 * time.Hour

// Artifacts configures artifact attachments under <root>/artifacts (#508).
type Artifacts struct {
	// MaxBytes caps the total attachment size of one artifact. Default 10MB.
	MaxBytes int64 `yaml:"max_bytes"`
	// Retention deletes an acked artifact's attachments this long after
	// the ack (Go duration or Nd). The ticket stays. Default 90d.
	Retention string `yaml:"retention"`
}

// MaxBytesOrDefault is MaxBytes, or the default when unset.
func (a Artifacts) MaxBytesOrDefault() int64 {
	if a.MaxBytes <= 0 {
		return DefaultArtifactMaxBytes
	}
	return a.MaxBytes
}

// RetentionDuration is Retention parsed, or the default.
func (a Artifacts) RetentionDuration() time.Duration {
	return daysOr(a.Retention, DefaultArtifactRetention)
}
