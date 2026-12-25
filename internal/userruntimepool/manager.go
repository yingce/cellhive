package userruntimepool

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"sync"
	"time"

	"cellhive/internal/userruntime"
	"cellhive/internal/workerdpool"
)

const poolDrainGrace = 35 * time.Second

// workerdLogWriter copies adaptive-pool workerd logs to the container log.
// Set CELLHIVE_WORKERD_LOG_STDOUT=0 to keep them only in the per-slot file.
func workerdLogWriter() io.Writer {
	if os.Getenv("CELLHIVE_WORKERD_LOG_STDOUT") == "0" {
		return nil
	}
	return os.Stdout
}

// Manager owns a runtime-lifetime context. Incoming request cancellation must
// never cancel a shared child process. Shared launches are serialized; a
// dedicated launch for one function no longer blocks unrelated functions.
type Manager struct {
	Supervisor   *workerdpool.Supervisor
	ctx          context.Context
	cancel       context.CancelFunc
	launchShared sync.Mutex
	launchMu     sync.Mutex
	launches     map[workerdpool.FunctionKey]*sync.Mutex
	mu           sync.Mutex
	counts       map[workerdpool.FunctionKey]int
	last         map[workerdpool.FunctionKey]time.Time
	closed       bool
	done         chan struct{}
}

func NewManager(parent context.Context, bin, dir string, cfg userruntime.Config, poolCfg workerdpool.Config) (*Manager, error) {
	ctx, cancel := context.WithCancel(parent)
	m := &Manager{ctx: ctx, cancel: cancel, counts: map[workerdpool.FunctionKey]int{}, last: map[workerdpool.FunctionKey]time.Time{}, launches: map[workerdpool.FunctionKey]*sync.Mutex{}, done: make(chan struct{})}
	p := &workerdpool.Pool{Config: poolCfg}
	if resources, err := (workerdpool.ResourceReader{}).Read(); err == nil {
		p.UpdateResources(resources)
	}
	s := &workerdpool.Supervisor{Pool: p, Events: make(chan workerdpool.ProcessEvent, 64), DrainGrace: 30 * time.Second}
	s.Launcher = workerdpool.WorkerdLauncher{LogWriter: workerdLogWriter(), Prepare: func(ctx context.Context, slot workerdpool.Slot, ports workerdpool.Ports) (workerdpool.Prepared, error) {
		child := cfg
		child.PublicPort = ports.Public
		child.InternalPort = ports.Internal
		child.PoolMode = true
		if slot.Mode == workerdpool.Dedicated {
			child.PoolTarget = &userruntime.ExecutionTarget{Namespace: slot.Key.Namespace, Worker: slot.Key.Worker, Version: slot.Key.Version, BundleSHA: slot.Key.BundleSHA, StorageID: slot.Key.StorageID}
		}
		root := filepath.Join(dir, fmt.Sprintf("%s-g%d", slot.ID, slot.Generation))
		path, err := userruntime.Render(root, child)
		if err != nil {
			return workerdpool.Prepared{}, err
		}
		env, err := userruntime.WorkerdEnv(child)
		prepared := workerdpool.Prepared{Binary: bin, ConfigPath: path, Dir: root, Env: env}
		if cfg.LogSpool != nil {
			prepared.Output = cfg.LogSpool.Writer()
		}
		return prepared, err
	}}
	m.Supervisor = s
	if _, err := s.Start(ctx, workerdpool.FunctionKey{}, time.Now()); err != nil {
		cancel()
		s.Close(context.Background())
		return nil, err
	}
	m.ensureShared()
	go m.control()
	return m, nil
}

func (m *Manager) Acquire(ctx context.Context, key workerdpool.FunctionKey) (workerdpool.Slot, error) {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return workerdpool.Slot{}, workerdpool.ErrClosed
	}
	m.counts[key]++
	m.last[key] = time.Now()
	m.mu.Unlock()
	if slot, ok := m.Supervisor.Pool.Select(key, time.Now()); ok {
		return slot, nil
	}
	m.launchShared.Lock()
	defer m.launchShared.Unlock()
	if err := ctx.Err(); err != nil {
		return workerdpool.Slot{}, err
	}
	// A concurrent recovery may already have started a usable child.
	if slot, ok := m.Supervisor.Pool.Select(key, time.Now()); ok {
		return slot, nil
	}
	if _, err := m.Supervisor.Start(m.ctx, workerdpool.FunctionKey{}, time.Now()); err != nil {
		return workerdpool.Slot{}, err
	}
	if slot, ok := m.Supervisor.Pool.Select(key, time.Now()); ok {
		return slot, nil
	}
	return workerdpool.Slot{}, workerdpool.ErrCapacity
}

// Keep one spare in pools with room for a shared pair and a dedicated
// generation. Smaller pools keep their last slot for on-demand isolation.
// Also rebuild the last shared process without waiting for external traffic:
// a Pod removed from Endpoints cannot depend on traffic for recovery.
func (m *Manager) ensureShared() {
	m.launchShared.Lock()
	defer m.launchShared.Unlock()
	s := m.Supervisor
	want := 1
	if s.Pool.Config.MaxSlots >= 3 {
		want = 2
	}
	for _, slot := range s.Pool.Slots() {
		if slot.Mode == workerdpool.Shared && !slot.Draining {
			want--
		}
	}
	if want > 0 && s.Pool.HasCapacity() && m.ctx.Err() == nil {
		if _, err := s.Start(m.ctx, workerdpool.FunctionKey{}, time.Now()); err != nil && m.ctx.Err() == nil && !errors.Is(err, workerdpool.ErrCapacity) {
			log.Printf("shared workerd start failed: %v", err)
		}
	}
}

func (m *Manager) keyLaunch(key workerdpool.FunctionKey) *sync.Mutex {
	m.launchMu.Lock()
	defer m.launchMu.Unlock()
	launch := m.launches[key]
	if launch == nil {
		launch = &sync.Mutex{}
		m.launches[key] = launch
	}
	return launch
}

func (m *Manager) pruneLaunches(keep map[workerdpool.FunctionKey]struct{}) {
	m.launchMu.Lock()
	for key := range m.launches {
		if _, ok := keep[key]; !ok {
			delete(m.launches, key)
		}
	}
	m.launchMu.Unlock()
}

func (m *Manager) control() {
	defer close(m.done)
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-m.ctx.Done():
			return
		case <-ticker.C:
			m.reconcile()
		case ev := <-m.Supervisor.Events:
			log.Printf("workerd exit slot=%s generation=%d reason=%v error=%v", ev.Slot.ID, ev.Slot.Generation, ev.Reason, ev.Err)
			// Do not replay interrupted calls. Next request will reacquire another
			// healthy generation or start one within admission limits.
		}
	}
}

func (m *Manager) reconcile() {
	if r, err := (workerdpool.ResourceReader{}).Read(); err == nil {
		m.Supervisor.Pool.UpdateResources(r)
	}
	if !m.Supervisor.Pool.HasReadyShared() {
		m.ensureShared()
	}
	now := time.Now()
	m.mu.Lock()
	counts := m.counts
	m.counts = map[workerdpool.FunctionKey]int{}
	keys := make([]workerdpool.FunctionKey, 0, len(m.last))
	keep := make(map[workerdpool.FunctionKey]struct{}, len(m.last))
	for key, last := range m.last {
		if now.Sub(last) > 10*time.Minute {
			delete(m.last, key)
		} else {
			keys = append(keys, key)
			keep[key] = struct{}{}
		}
	}
	m.mu.Unlock()
	// Launch mutexes are only needed while a key is active. Drop idle ones so a
	// long-lived process with churning functions does not grow this map forever.
	m.pruneLaunches(keep)
	for _, key := range keys {
		// Requests/sec is a first measured signal, not CPU attribution. Production
		// promotion also needs queue wait/capability placement validation.
		mode := m.Supervisor.Pool.ObserveFunction(key, counts[key] >= 32)
		slots := m.Supervisor.Pool.Slots()
		hasDedicated := false
		dedicatedCount := 0
		sharedCount := 0
		for _, slot := range slots {
			if slot.Mode == workerdpool.Dedicated {
				dedicatedCount++
				if slot.Key == key {
					hasDedicated = true
				}
			} else {
				sharedCount++
			}
		}
		cap := m.Supervisor.Pool.TargetSlots()
		if mode == workerdpool.Dedicated && !hasDedicated && sharedCount > 0 && dedicatedCount < cap/2 {
			launch := m.keyLaunch(key)
			launch.Lock()
			_, _ = m.Supervisor.Start(m.ctx, key, now)
			launch.Unlock()
		}
		if mode == workerdpool.Shared {
			for _, slot := range slots {
				if slot.Mode == workerdpool.Dedicated && !slot.Draining && slot.Key == key && slot.Inflight == 0 {
					m.retireIdle(slot)
				}
			}
		}
	}
	// Budget shrink evicts idle generations only; active requests remain valid.
	slots := m.Supervisor.Pool.Slots()
	target := m.Supervisor.Pool.TargetSlots()
	// A draining generation still counts for launch admission, but it will
	// exit on its own. Never evict its replacement to satisfy a shrink.
	live := 0
	for _, slot := range slots {
		if !slot.Draining {
			live++
		}
	}
	for _, slot := range slots {
		if live <= target {
			break
		}
		if m.retireIdle(slot) {
			live--
		}
	}
	m.ensureShared()
}

// Stop includes a grace period for background work. Close admission before
// starting that wait so the control loop can still replace a failed peer.
func (m *Manager) retireIdle(slot workerdpool.Slot) bool {
	if !m.Supervisor.Pool.DrainIdle(slot.ID, slot.Generation) {
		return false
	}
	go func() {
		ctx, cancel := context.WithTimeout(m.ctx, poolDrainGrace)
		defer cancel()
		m.Supervisor.Stop(ctx, slot.ID, slot.Generation)
	}()
	return true
}

func (m *Manager) Close(ctx context.Context) error {
	m.mu.Lock()
	m.closed = true
	m.mu.Unlock()
	m.cancel()
	select {
	case <-m.done:
	case <-ctx.Done():
		return ctx.Err()
	}
	return m.Supervisor.Close(ctx)
}

func (m *Manager) Ready() bool {
	m.mu.Lock()
	closed := m.closed
	m.mu.Unlock()
	if closed || m.Supervisor == nil {
		return false
	}
	return m.Supervisor.Pool.HasReadyShared()
}
