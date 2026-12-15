package control

import (
	"context"
	"sync"
	"sync/atomic"

	"github.com/gfx-labs/jobshop/pkg/orchestration/sessionmanager"
)

// The controller owns CLI listeners and the shutdown gate shared with non-session work.
type supervisor struct {
	*sessionmanager.Supervisor
	manager  lazy[sessionmanager.Manager]
	mu       sync.Mutex
	sessions map[string]context.CancelFunc
	drain    atomic.Bool
}

func newSupervisor() supervisor {
	return supervisor{Supervisor: sessionmanager.NewSupervisor(), sessions: map[string]context.CancelFunc{}}
}

func (s *supervisor) setReadOnly(id string, on bool) { s.SetReadOnly(id, on) }
func (s *supervisor) isReadOnly(id string) bool      { return s.IsReadOnly(id) }
func (s *supervisor) watch(id string) func()         { return s.Watch(id) }
func (s *supervisor) watched(id string) bool         { return s.Watched(id) }
func (s *supervisor) wakeRunner(id string)           { s.WakeRunner(id) }
