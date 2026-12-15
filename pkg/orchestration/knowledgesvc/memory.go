package knowledgesvc

import (
	"context"
	"fmt"
	"strings"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/knowledge"
	"github.com/gfx-labs/jobshop/pkg/knowledge/memory"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// MemoryDir is the local memory directory (<root>/memory).
func (s *Service) MemoryDir() string { return s.Root.Path("memory") }

// MemoryCap is the cap of the first prompt rule reading MemoryDir, else the
// default.
func (s *Service) MemoryCap() int {
	dir := s.MemoryDir()
	for _, r := range s.Config().PromptRules {
		if r.Memory != nil && r.Memory.Dir != "" && s.Root.Path(r.Memory.Dir) == dir && r.Memory.Cap > 0 {
			return r.Memory.Cap
		}
	}
	return memory.DefaultCap
}

// MemoryWrite writes local memory under <root>/memory and records a memory edit
// holding the replaced text (#592).
func (s *Service) MemoryWrite(ctx context.Context, sc rpc.Whoami, p rpc.MemoryWriteParams) (any, error) {
	if err := s.RequireGrant(sc, "memory-write", "memory write"); err != nil {
		return nil, err
	}
	rel, err := memory.Target(p.Scope)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", domain.ErrInvalid, err)
	}
	if strings.TrimSpace(p.Text) == "" {
		return nil, fmt.Errorf("%w: memory write needs text; to drop a file write one line saying so", domain.ErrInvalid)
	}
	cited, err := knowledge.GetLearnings(ctx, s.Store, p.Learnings)
	if err != nil {
		return nil, err
	}
	for _, l := range cited {
		if l.Status == domain.LearningDuplicate {
			return nil, fmt.Errorf("%w: learning %d is a duplicate of %d: cite %d", domain.ErrInvalid, l.ID, l.DuplicateOf, l.DuplicateOf)
		}
	}
	var pools []string
	if s.EditPools != nil {
		pools = s.EditPools(ctx, cited)
	}
	out, err := s.localMemory.Write(ctx, s.Store, knowledge.LocalWrite{
		Dir: s.MemoryDir(), Rel: rel, Text: p.Text, Cap: s.MemoryCap(),
		Cited: cited, Pools: pools, Now: s.Now(), Baseline: s.GateBaseline,
	})
	if err != nil {
		if knowledge.IsOverCap(err) {
			return nil, fmt.Errorf("%w: %w", domain.ErrInvalid, err)
		}
		return nil, err
	}
	s.Log.InfoContext(ctx, "memory write", "edit", out.ID, "path", rel, "learnings", out.Learnings, "session", sc.Session)
	return out, nil
}

// MemoryShow lists local memory files under <root>/memory.
func (s *Service) MemoryShow(p rpc.MemoryShowParams) (any, error) {
	dir := s.MemoryDir()
	want := ""
	if p.Scope != "" {
		rel, err := memory.Target(p.Scope)
		if err != nil {
			return nil, fmt.Errorf("%w: %w", domain.ErrInvalid, err)
		}
		want = rel
	}
	files, err := memory.List(dir)
	if err != nil {
		return nil, err
	}
	out := rpc.MemoryShowResult{Dir: dir, Files: []rpc.MemoryFile{}}
	for _, f := range files {
		if want != "" && f.Path != want {
			continue
		}
		out.Files = append(out.Files, rpc.MemoryFile{Path: f.Path, Chars: f.Chars, Text: f.Text})
	}
	return out, nil
}

// RestoreEdit undoes a local write the gate found not helping (#592).
func (s *Service) RestoreEdit(ctx context.Context, e domain.MemoryEdit) error {
	if e.Path == "" {
		return nil
	}
	res, err := s.localMemory.Restore(ctx, s.Store, s.MemoryDir(), e)
	if err != nil {
		return err
	}
	if res.Newer != 0 {
		s.Log.WarnContext(ctx, "memory edit not restored: a newer write replaced it", "edit", e.ID, "newer", res.Newer, "path", e.Path)
		return nil
	}
	s.Log.InfoContext(ctx, "memory edit restored", "edit", e.ID, "path", e.Path, "existed", e.Existed)
	return nil
}
