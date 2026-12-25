// Package workerdpool contains the process-pool control model. It intentionally
// does not start processes or proxy requests yet; those adapters will consume
// this generation-safe model after its policy is validated.
package workerdpool

import (
	"errors"
	"hash/fnv"
	"sort"
	"strconv"
	"sync"
	"time"
)

var ErrCapacity = errors.New("workerdpool: execution capacity exhausted")

type Mode uint8

const (
	Shared Mode = iota
	Dedicated
)

type FunctionKey struct {
	Namespace string
	Worker    string
	Version   int
	BundleSHA string
	StorageID string
}

type Config struct {
	MemoryUtilization      float64
	MaxSlots               int
	SupervisorReserveBytes int64
	PromoteSamples         int
	DemoteSamples          int
}

type Slot struct {
	ID               string
	Generation       uint64
	Key              FunctionKey
	StartedAt        time.Time
	Mode             Mode
	Busy             bool
	Draining         bool
	Ready            bool
	Inflight         int
	LastUsed         time.Time
	ActiveSSE        int
	ActiveWebSockets int
	rssEstimate      int64
	// At most one candidate per busy interval. Never infer a culprit
	// from the last arrival in a multiplexed child.
	soleKey  FunctionKey
	suspect  bool
	probeKey FunctionKey
}

type functionState struct {
	mode         Mode
	hot, cold    int
	isolateUntil time.Time
}

// maxFunctionStates bounds the per-function promotion state. Keys include the
// immutable version and bundle SHA, so a long-lived runtime would otherwise
// leak one entry for every deploy it has ever seen.
const maxFunctionStates = 4096

type Pool struct {
	Config           Config
	MemoryLimitBytes int64
	mu               sync.Mutex
	slots            map[string]*Slot
	states           map[FunctionKey]*functionState
	nextID           int
	nextGeneration   uint64
	resources        Resources
}

func (p *Pool) init() {
	if p.slots == nil {
		p.slots = map[string]*Slot{}
	}
	if p.states == nil {
		p.states = map[FunctionKey]*functionState{}
	}
	if p.Config.MemoryUtilization <= 0 || p.Config.MemoryUtilization >= 1 {
		p.Config.MemoryUtilization = .70
	}
	if p.Config.MaxSlots <= 0 {
		p.Config.MaxSlots = 1
	}
	if p.Config.SupervisorReserveBytes <= 0 {
		p.Config.SupervisorReserveBytes = 64 << 20
	}
	if p.Config.PromoteSamples <= 0 {
		p.Config.PromoteSamples = 3
	}
	if p.Config.DemoteSamples <= 0 {
		p.Config.DemoteSamples = 5
	}
}

// ObserveSlot retains each process's own high-water estimate until it exits.
// A delayed sample for a reaped generation cannot constrain its replacement.
func (p *Pool) ObserveSlot(id string, generation uint64, bytes int64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if s := p.slots[id]; s != nil && s.Generation == generation && bytes > s.rssEstimate {
		s.rssEstimate = bytes
	}
}

func (p *Pool) slotEstimate() int64 {
	estimate := int64(96 << 20)
	for _, s := range p.slots {
		if s.rssEstimate > estimate {
			estimate = s.rssEstimate
		}
	}
	return estimate
}

func (p *Pool) TargetSlots() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.init()
	return p.targetSlots()
}

func (p *Pool) targetSlots() int {
	if p.MemoryLimitBytes <= 0 {
		return p.Config.MaxSlots
	}
	budget := int64(float64(p.MemoryLimitBytes)*p.Config.MemoryUtilization) - p.Config.SupervisorReserveBytes
	if budget <= 0 {
		return 0
	}
	n := int(budget / p.slotEstimate())
	if n > p.Config.MaxSlots {
		n = p.Config.MaxSlots
	}
	if n < 0 {
		n = 0
	}
	return n
}

// DrainIdle rechecks the lease and shared capacity under the admission
// lock. A draining child consumes launch capacity but is already leaving.
// Keep an existing pair while measured usage fits, even when the largest
// child's RSS would prevent launching a second copy of it today.
func (p *Pool) DrainIdle(id string, generation uint64) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	s := p.slots[id]
	if s == nil || s.Generation != generation || !s.Ready || s.Draining || s.Inflight != 0 {
		return false
	}
	if s.Mode == Shared {
		healthy := 0
		for _, peer := range p.slots {
			if peer != s && peer.readyShared() {
				healthy++
			}
		}
		if healthy == 0 {
			return false
		}
		budget := int64(float64(p.MemoryLimitBytes)*p.Config.MemoryUtilization) - p.Config.SupervisorReserveBytes
		if healthy == 1 && s.readyShared() && (p.MemoryLimitBytes <= 0 || (p.resources.MemoryCurrent > 0 && p.resources.MemoryCurrent <= budget)) {
			return false
		}
	}
	s.Draining = true
	return true
}

func (s *Slot) readyShared() bool {
	return s.Mode == Shared && s.Ready && !s.Draining && !s.suspect
}

func (p *Pool) UpdateResources(r Resources) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.init()
	p.resources = r
	p.MemoryLimitBytes = r.MemoryLimit
}

// ReserveSlot performs atomic admission before the process is launched. Starting
// slots count against capacity. No finite cgroup limit still has MaxSlots as a
// hard process cap; this is not a per-process heap quota.
func (p *Pool) ReserveSlot(key FunctionKey, mode Mode, now time.Time) (Slot, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.init()
	if len(p.slots) >= p.targetSlots() {
		return Slot{}, ErrCapacity
	}
	if p.MemoryLimitBytes > 0 && p.resources.MemoryCurrent > 0 {
		budget := int64(float64(p.MemoryLimitBytes) * p.Config.MemoryUtilization)
		if p.resources.MemoryCurrent > budget-p.slotEstimate()-p.Config.SupervisorReserveBytes {
			return Slot{}, ErrCapacity
		}
	}
	p.nextID++
	p.nextGeneration++
	s := &Slot{ID: "slot-" + strconv.Itoa(p.nextID), Generation: p.nextGeneration, Key: key, Mode: mode, StartedAt: now, LastUsed: now}
	p.slots[s.ID] = s
	return *s, nil
}

func (p *Pool) SetReady(id string, g uint64) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	s := p.slots[id]
	if s == nil || s.Generation != g || s.Draining {
		return false
	}
	s.Ready = true
	return true
}
func (p *Pool) Acquire(id string, g uint64, now time.Time) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	s := p.slots[id]
	if s == nil || s.Generation != g || !s.Ready || s.Draining {
		return false
	}
	s.soleKey = FunctionKey{} // unkeyed admission
	s.Inflight++
	s.Busy = true
	s.LastUsed = now
	return true
}
func (p *Pool) Release(id string, g uint64, now time.Time) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	s := p.slots[id]
	if s == nil || s.Generation != g || s.Inflight <= 0 {
		return false
	}
	s.Inflight--
	s.Busy = s.Inflight > 0
	if !s.Busy {
		s.soleKey = FunctionKey{}
		s.probeKey = FunctionKey{}
	}
	s.LastUsed = now
	return true
}

type ConnectionKind uint8

const (
	SSE ConnectionKind = iota
	WebSocket
)

func (p *Pool) AddConnection(id string, g uint64, kind ConnectionKind) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	s := p.slots[id]
	if s == nil || s.Generation != g {
		return false
	}
	if kind == SSE {
		s.ActiveSSE++
	} else {
		s.ActiveWebSockets++
	}
	return true
}
func (p *Pool) RemoveConnection(id string, g uint64, kind ConnectionKind) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	s := p.slots[id]
	if s == nil || s.Generation != g {
		return false
	}
	if kind == SSE && s.ActiveSSE > 0 {
		s.ActiveSSE--
	} else if kind == WebSocket && s.ActiveWebSockets > 0 {
		s.ActiveWebSockets--
	} else {
		return false
	}
	return true
}
func (p *Pool) Drain(id string, g uint64) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	s := p.slots[id]
	if s == nil || s.Generation != g {
		return false
	}
	s.Draining = true
	return true
}

// probeResult records the first missed probe immediately. A later success
// restores preference, but can never resurrect a drained generation.
func (p *Pool) probeResult(id string, generation uint64, misses, threshold int, now time.Time) FunctionKey {
	p.mu.Lock()
	defer p.mu.Unlock()
	s := p.slots[id]
	if s == nil || s.Generation != generation || s.Draining {
		return FunctionKey{}
	}
	s.suspect = misses > 0
	if misses == 1 {
		s.probeKey = s.soleKey
	}
	if misses < threshold {
		return FunctionKey{}
	}
	s.Draining = true
	if k := s.probeKey; k.Worker != "" && k.Version > 0 && k == s.soleKey && s.Inflight > 0 {
		state := p.state(k)
		state.mode = Dedicated
		state.isolateUntil = now.Add(time.Minute)
		state.cold = 0
		return k
	}
	return FunctionKey{}
}

// HasReadyShared reports general admission capacity. A pinned child cannot
// handle unrelated versions even if its own health check succeeds.
func (p *Pool) HasReadyShared() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, s := range p.slots {
		if s.readyShared() {
			return true
		}
	}
	return false
}

func (p *Pool) CanStop(id string, g uint64) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	s := p.slots[id]
	return s != nil && s.Generation == g && s.Inflight == 0
}

func (s *Slot) preferredTo(other *Slot, score, rank uint64) bool {
	// A single missed probe on a dedicated process must not move its
	// workload onto the shared pair. Prefer health within the same mode.
	if s.Mode != other.Mode {
		return s.Mode == Dedicated
	}
	if s.suspect != other.suspect {
		return !s.suspect
	}
	if s.Inflight != other.Inflight {
		return s.Inflight < other.Inflight
	}
	return score > rank
}

// Select acquires a lease while holding the same lock as drain/admission.
// Dedicated exact-version slots have priority; shared rendezvous affinity is
// only a tie-breaker after inflight load, never ownership or a hard mapping.
func (p *Pool) Select(key FunctionKey, now time.Time) (Slot, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.init()
	var selected *Slot
	var rank uint64
	for _, s := range p.slots {
		if !s.Ready || s.Draining || (s.Mode == Dedicated && s.Key != key) {
			continue
		}
		h := fnv.New64a()
		h.Write([]byte(key.Namespace + "/" + key.Worker + "\x00" + s.ID))
		score := h.Sum64()
		if selected == nil || s.preferredTo(selected, score, rank) {
			selected = s
			rank = score
		}
	}
	if selected == nil {
		return Slot{}, false
	}
	if selected.Inflight == 0 {
		selected.soleKey = key
	} else if selected.soleKey != key {
		selected.soleKey = FunctionKey{}
	}
	selected.Inflight++
	selected.Busy = true
	selected.LastUsed = now
	return *selected, true
}

func (p *Pool) ObserveFunction(key FunctionKey, hot bool) Mode {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.init()
	s := p.state(key)
	if time.Now().Before(s.isolateUntil) {
		return Dedicated
	}
	if hot {
		s.hot++
		s.cold = 0
		if s.mode == Shared && s.hot >= p.Config.PromoteSamples {
			s.mode = Dedicated
			s.hot = 0
		}
	} else {
		s.cold++
		s.hot = 0
		if s.mode == Dedicated && s.cold >= p.Config.DemoteSamples {
			s.mode = Shared
			s.cold = 0
		}
	}
	return s.mode
}

// state requires p.mu.
func (p *Pool) state(key FunctionKey) *functionState {
	s := p.states[key]
	if s == nil {
		if len(p.states) >= maxFunctionStates {
			for k, old := range p.states {
				if old.mode == Shared {
					delete(p.states, k)
					break
				}
			}
			if len(p.states) >= maxFunctionStates {
				for k := range p.states {
					delete(p.states, k)
					break
				}
			}
		}
		s = &functionState{}
		p.states[key] = s
	}
	return s
}

func (p *Pool) Mode(key FunctionKey) Mode {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.init()
	if s := p.states[key]; s != nil {
		return s.mode
	}
	return Shared
}

func (p *Pool) Finish(id string, generation uint64) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	s := p.slots[id]
	if s == nil || s.Generation != generation {
		return false
	}
	delete(p.slots, id)
	return true
}

func (p *Pool) HasCapacity() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.init()
	return len(p.slots) < p.targetSlots()
}
func (p *Pool) Slots() []Slot {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]Slot, 0, len(p.slots))
	for _, s := range p.slots {
		out = append(out, *s)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}
