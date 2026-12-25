package workerdpool

import (
	"testing"
	"time"
)

func TestAdaptiveSlotTargetUsesMemoryCoefficientAndCap(t *testing.T) {
	p := Pool{Config: Config{MemoryUtilization: 0.5, MaxSlots: 8, SupervisorReserveBytes: 64 << 20}, MemoryLimitBytes: 512 << 20}
	slot, err := p.ReserveSlot(FunctionKey{}, Shared, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	p.ObserveSlot(slot.ID, slot.Generation, 96<<20)
	if got := p.TargetSlots(); got != 2 {
		t.Fatalf("target = %d, want 2", got)
	}
	p.ObserveSlot(slot.ID, slot.Generation, 171<<20)
	if got := p.TargetSlots(); got != 1 {
		t.Fatalf("high-water target = %d, want 1", got)
	}
}

func TestHotspotPromotionHysteresis(t *testing.T) {
	p := Pool{Config: Config{PromoteSamples: 3, DemoteSamples: 5}}
	key := FunctionKey{Namespace: "demo", Worker: "api", Version: 3, BundleSHA: "sha"}
	for i := 0; i < 2; i++ {
		p.ObserveFunction(key, true)
	}
	if p.Mode(key) != Shared {
		t.Fatal("promoted too early")
	}
	p.ObserveFunction(key, true)
	if p.Mode(key) != Dedicated {
		t.Fatal("did not promote")
	}
	for i := 0; i < 4; i++ {
		p.ObserveFunction(key, false)
	}
	if p.Mode(key) != Dedicated {
		t.Fatal("demoted too early")
	}
	p.ObserveFunction(key, false)
	if p.Mode(key) != Shared {
		t.Fatal("did not demote")
	}
}

func TestGenerationRejectsStaleExit(t *testing.T) {
	p := Pool{Config: Config{MaxSlots: 2}}
	slot, err := p.ReserveSlot(FunctionKey{Namespace: "demo", Worker: "api", Version: 1}, Shared, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	p.Finish(slot.ID, slot.Generation)
	next, err := p.ReserveSlot(slot.Key, Shared, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if p.Finish(next.ID, slot.Generation) {
		t.Fatal("stale generation changed live slot")
	}
	if !p.Finish(next.ID, next.Generation) {
		t.Fatal("current generation did not finish")
	}
}

func TestFunctionStateMapIsBounded(t *testing.T) {
	p := &Pool{}
	for i := 0; i < maxFunctionStates+100; i++ {
		p.ObserveFunction(FunctionKey{Namespace: "n", Worker: "w", Version: i, BundleSHA: "sha"}, false)
	}
	p.mu.Lock()
	n := len(p.states)
	p.mu.Unlock()
	if n > maxFunctionStates {
		t.Fatalf("function states = %d, want <= %d", n, maxFunctionStates)
	}
}

func readySlot(t *testing.T, p *Pool, mode Mode, key FunctionKey) Slot {
	t.Helper()
	s, err := p.ReserveSlot(key, mode, time.Now())
	if err != nil || !p.SetReady(s.ID, s.Generation) {
		t.Fatalf("start slot: %v", err)
	}
	return s
}

func TestResidentPairAndGenerationMemory(t *testing.T) {
	p := &Pool{Config: Config{MaxSlots: 3, MemoryUtilization: .60}}
	p.UpdateResources(Resources{MemoryLimit: 4 << 30, MemoryCurrent: 1220 << 20})
	large := readySlot(t, p, Shared, FunctionKey{})
	peer := readySlot(t, p, Shared, FunctionKey{})
	p.ObserveSlot(large.ID, large.Generation, 1400<<20)
	p.ObserveSlot(peer.ID, peer.Generation, 900<<20)
	if p.TargetSlots() != 1 || p.DrainIdle(peer.ID, peer.Generation) {
		t.Fatal("resident spare lost despite actual headroom")
	}
	if _, err := p.ReserveSlot(FunctionKey{}, Shared, time.Now()); err != ErrCapacity {
		t.Fatalf("exceeded forecast: %v", err)
	}
	p.Drain(large.ID, large.Generation)
	p.UpdateResources(Resources{MemoryLimit: 4 << 30, MemoryCurrent: 2600 << 20})
	if p.DrainIdle(peer.ID, peer.Generation) {
		t.Fatal("evicted last ready shared")
	}
	p.Finish(large.ID, large.Generation)
	p.ObserveSlot(large.ID, large.Generation, 2000<<20)
	if p.TargetSlots() != 2 {
		t.Fatal("did not retain exactly the surviving generation's high water")
	}
	if _, err := p.ReserveSlot(FunctionKey{}, Shared, time.Now()); err != ErrCapacity {
		t.Fatalf("exceeded measured budget: %v", err)
	}
	p.UpdateResources(Resources{MemoryLimit: 4 << 30, MemoryCurrent: 950 << 20})
	replacement := readySlot(t, p, Shared, FunctionKey{})
	p.UpdateResources(Resources{MemoryLimit: 4 << 30, MemoryCurrent: 2600 << 20})
	p.probeResult(replacement.ID, replacement.Generation, 1, 3, time.Now())
	if p.DrainIdle(peer.ID, peer.Generation) || !p.DrainIdle(replacement.ID, replacement.Generation) {
		t.Fatal("shrink must preserve healthy child under memory pressure")
	}
}

func TestProbeSteeringAndVersionIsolation(t *testing.T) {
	p := &Pool{Config: Config{MaxSlots: 3, DemoteSamples: 2}}
	a := FunctionKey{Namespace: "n", Worker: "a", Version: 1, BundleSHA: "sha", StorageID: "storage"}
	now := time.Now()
	readySlot(t, p, Shared, FunctionKey{})
	readySlot(t, p, Shared, FunctionKey{})
	first, _ := p.Select(a, now)
	p.Release(first.ID, first.Generation, now)
	p.probeResult(first.ID, first.Generation, 1, 3, now)
	peer, ok := p.Select(a, now)
	if !ok || peer.ID == first.ID {
		t.Fatal("missed probe did not steer new work")
	}
	p.Release(peer.ID, peer.Generation, now)
	p.probeResult(first.ID, first.Generation, 0, 3, now)
	recovered, ok := p.Select(a, now)
	if !ok || recovered.ID != first.ID {
		t.Fatal("success did not restore preference")
	}
	p.probeResult(first.ID, first.Generation+1, 3, 3, now)
	if p.Mode(a) != Shared {
		t.Fatal("stale generation promoted version")
	}
	for i := 1; i <= 3; i++ {
		p.probeResult(first.ID, first.Generation, i, 3, now)
	}
	if p.CanStop(first.ID, first.Generation) || p.DrainIdle(first.ID, first.Generation) {
		t.Fatal("lost lease")
	}
	p.Release(first.ID, first.Generation, now)
	p.probeResult(first.ID, first.Generation, 0, 3, now)
	if !p.CanStop(first.ID, first.Generation) || !p.HasReadyShared() {
		t.Fatal("unavailable peer or lost drain")
	}
	b := a
	b.StorageID = "new"
	if p.Mode(b) != Shared {
		t.Fatal("isolation leaked across storage identities")
	}
	b = a
	b.Version++
	if p.Mode(b) != Shared {
		t.Fatal("isolation leaked across versions")
	}
	for i := 0; i < 5; i++ {
		if p.ObserveFunction(a, false) != Dedicated {
			t.Fatal("cooldown ended early")
		}
	}
	p.states[a].isolateUntil = now.Add(-time.Second)
	if p.ObserveFunction(a, false) != Dedicated || p.ObserveFunction(a, false) != Shared {
		t.Fatal("hysteresis did not resume")
	}
	readySlot(t, p, Dedicated, b)
	p.Drain(peer.ID, peer.Generation)
	if p.HasReadyShared() {
		t.Fatal("dedicated and drained slots cannot serve general traffic")
	}
}

func TestAmbiguousProbeNeverPinsLastArrival(t *testing.T) {
	for _, overlap := range []bool{false, true} {
		p := &Pool{Config: Config{MaxSlots: 1}}
		s := readySlot(t, p, Shared, FunctionKey{})
		a := FunctionKey{Worker: "a", Version: 1}
		b := FunctionKey{Worker: "b", Version: 1}
		now := time.Now()
		p.Select(a, now)
		p.probeResult(s.ID, s.Generation, 1, 3, now)
		if !overlap {
			p.Release(s.ID, s.Generation, now)
		}
		p.Select(b, now)
		if overlap {
			p.Release(s.ID, s.Generation, now)
		}
		p.probeResult(s.ID, s.Generation, 2, 3, now)
		p.probeResult(s.ID, s.Generation, 3, 3, now)
		if p.Mode(a) != Shared || p.Mode(b) != Shared || p.HasReadyShared() {
			t.Fatalf("ambiguous interval, overlap=%t", overlap)
		}
	}
}

func TestTransientMissDoesNotSpillDedicatedWork(t *testing.T) {
	p := &Pool{Config: Config{MaxSlots: 2}}
	key := FunctionKey{Namespace: "n", Worker: "compute", Version: 1}
	d := readySlot(t, p, Dedicated, key)
	readySlot(t, p, Shared, FunctionKey{})
	p.probeResult(d.ID, d.Generation, 1, 3, time.Now())
	if s, ok := p.Select(key, time.Now()); !ok || s.ID != d.ID {
		t.Fatal("moved dedicated work to shared pool")
	}
}
