package rpc

import (
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
)

// NewTicket translates ticket.create after the controller resolves project
// scope. Other entry points own session, run and batch creation.
func (p CreateParams) NewTicket(project string) (store.NewTicket, error) {
	switch p.Kind {
	case "":
		p.Kind = domain.KindTask
	case domain.KindSession:
		return store.NewTicket{}, fmt.Errorf("%w: use session new to create sessions", domain.ErrInvalid)
	case domain.KindRun, domain.KindStep:
		return store.NewTicket{}, fmt.Errorf("%w: use run start to create runs and steps", domain.ErrInvalid)
	case domain.KindBatch:
		return store.NewTicket{}, fmt.Errorf("%w: use batch start to create batches", domain.ErrInvalid)
	}
	return store.NewTicket{
		Project: project, Kind: p.Kind, Title: p.Title, Body: p.Body, Priority: p.Priority,
		Pool: p.Pool, Holder: p.Holder, ParentID: p.ParentID, Labels: p.Labels,
		Fields: p.Fields, Meta: p.Meta,
	}, nil
}

// Filter translates the ticket.list query after the controller scopes it.
func (p ListParams) Filter() (store.Filter, error) {
	f := store.Filter{
		Query:   p.Query,
		Project: p.Project, Kind: p.Kind, Status: p.Status, Pool: p.Pool,
		Holder: p.Holder, ParentID: p.ParentID, Label: p.Label, Limit: p.Limit,
		Workflow: p.Workflow, State: p.State, Since: p.Since, After: p.After,
	}
	if p.Run != "" {
		if p.ParentID != "" && p.ParentID != p.Run {
			return store.Filter{}, fmt.Errorf("%w: run and parent_id differ", domain.ErrInvalid)
		}
		f.ParentID = p.Run
	}
	if p.Order != "" && p.Order != "priority" && p.Order != "newest" {
		return store.Filter{}, fmt.Errorf("%w: order %q: want priority or newest", domain.ErrInvalid, p.Order)
	}
	if p.Newest || p.Order == "newest" {
		f.Order = store.OrderNewest
	}
	for _, k := range slices.Sorted(maps.Keys(p.Meta)) {
		pack, key, ok := strings.Cut(k, ".")
		if !ok || pack == "" || key == "" {
			return store.Filter{}, fmt.Errorf("%w: meta filter %q: want pack.key", domain.ErrInvalid, k)
		}
		f.Meta = append(f.Meta, store.MetaMatch{Pack: pack, Key: key, Value: p.Meta[k]})
	}
	return f, nil
}

// Update keeps omitted and explicitly empty fields distinct.
func (p UpdateParams) Update() store.Update {
	return store.Update{
		Title: p.Title, Body: p.Body, Priority: p.Priority, Pool: p.Pool, Holder: p.Holder,
		DeferUntil: p.DeferUntil, Fields: p.Fields, Meta: p.Meta, IfRevision: p.IfRevision,
	}
}

// ChangesCommand compares the submitted fields with the current step, including
// changes that remove an existing command or give it another type.
func (p UpdateParams) ChangesCommand(ticket domain.Ticket) (bool, error) {
	before, err := domain.DecodeFields[domain.StepFields](ticket)
	if err != nil {
		return false, err
	}
	var after domain.StepFields
	if err := json.Unmarshal(p.Fields, &after); err != nil {
		return false, fmt.Errorf("%w: step fields: %w", domain.ErrInvalid, err)
	}
	oldSpec, _ := json.Marshal(before.CommandSpec)
	newSpec, _ := json.Marshal(after.CommandSpec)
	return !bytes.Equal(oldSpec, newSpec) || before.CommandSpec != nil && before.Type != after.Type, nil
}

// CheckMetaPacks rejects top-level meta keys that are not known packs, so
// a typo such as "gihtub" is not stored where no pack filter finds it.
func CheckMetaPacks(cfg *config.Config, raw json.RawMessage) error {
	if len(bytes.TrimSpace(raw)) == 0 {
		return nil
	}
	var m map[string]json.RawMessage
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil // shape errors come from store.NormalizeMeta
	}
	for name := range m {
		if !cfg.KnownMetaPack(name) {
			return fmt.Errorf("%w: meta: unknown pack %q (add it to meta_packs in %s)", domain.ErrInvalid, name, config.FileName)
		}
	}
	return nil
}

// Normalize applies the default resolution and maps `close --outcome request_changes` to the resolution,
// so either spelling works. Any other resolution with that outcome is a
// contradiction.
func (p *CloseParams) Normalize() error {
	if p.Resolution == "" {
		p.Resolution = "done"
	}
	if p.Outcome != domain.ResolutionRequestChanges {
		return nil
	}
	switch p.Resolution {
	case "done", domain.ResolutionRequestChanges:
		// The resolution is the record; fields.outcome stays for when:
		// gates, which never open on a request.
		p.Resolution, p.Outcome = domain.ResolutionRequestChanges, ""
		return nil
	}
	return fmt.Errorf("%w: --outcome request_changes closes with resolution request_changes, not %q", domain.ErrInvalid, p.Resolution)
}

// Validate checks the destination before the controller resolves a claim.
func (p HandoffParams) Validate(cfg *config.Config) error {
	if p.Pool == "" {
		return fmt.Errorf("%w: handoff needs --to <pool>", domain.ErrInvalid)
	}
	if _, ok := cfg.Pools[p.Pool]; !ok {
		return fmt.Errorf("%w: unknown pool %q", domain.ErrInvalid, p.Pool)
	}
	return nil
}

// ValidWorker is shared by claim, admit and dispatch.
func ValidWorker(worker string) error {
	if worker == "" {
		return fmt.Errorf("%w: worker is required", domain.ErrInvalid)
	}
	return nil
}
