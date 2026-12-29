package cc

import (
	"math"
	"sync"
	"testing"
	"time"
)

func TestRWLockGroup_Basic(t *testing.T) {
	var g RWLockGroup[string]
	const n = 100
	var wg sync.WaitGroup
	wg.Add(n)

	// Test Concurrent Readers
	for range n {
		go func() {
			defer wg.Done()
			g.RLock("key")
			time.Sleep(time.Microsecond)
			g.RUnlock("key")
		}()
	}
	wg.Wait()

	// Test Writer Exclusion
	g.Lock("key")
	done := make(chan struct{})
	go func() {
		g.RLock("key") // Should block
		close(done)
		g.RUnlock("key")
	}()

	select {
	case <-done:
		t.Fatal("RLock acquired while Lock held")
	case <-time.After(10 * time.Millisecond):
	}
	g.Unlock("key")

	select {
	case <-done:
	case <-time.After(100 * time.Millisecond):
		t.Fatal("RLock not acquired after Unlock")
	}
}

func TestRWLockGroup_RefCounting(t *testing.T) {
	var g RWLockGroup[int]

	// 1. RLock -> Ref=1
	g.RLock(1)
	if _, ok := g.m.Load(1); !ok {
		t.Fatal("Entry should exist after RLock")
	}

	// 2. Lock -> Ref=2
	// Note: Lock will block if we try to acquire it on same goroutine,
	// but here we just check ref count logic via another goroutine or carefully.
	// Actually Lock() waits for RLock. So we can't Lock() on same thread without deadlock if implemented correctly.
	// Let's just RUnlock and check cleanup.

	g.RUnlock(1)

	// 3. Ref=0 -> Deleted
	if _, ok := g.m.Load(1); ok {
		t.Fatal("Entry should be auto-deleted after RUnlock (ref=0)")
	}
}

func TestLockGroupsRejectNaNKeys(t *testing.T) {
	var rw RWLockGroup[float64]
	var ticket TicketLockGroup[float64]
	for name, op := range map[string]func(float64){
		"RWLock": rw.Lock, "RWUnlock": rw.Unlock,
		"RLock": rw.RLock, "RUnlock": rw.RUnlock,
		"TicketLock": ticket.Lock, "TicketUnlock": ticket.Unlock,
	} {
		t.Run(name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Error("expected panic for NaN key")
				}
			}()
			op(math.NaN())
		})
	}
	if rw.m.Size() != 0 || ticket.m.Size() != 0 {
		t.Fatal("invalid keys left registered locks")
	}
}

func TestLockGroupsReuseActiveEntry(t *testing.T) {
	var rw RWLockGroup[int]
	rw.RLock(1)
	defer rw.RUnlock(1)
	var ticket TicketLockGroup[int]
	// Keep a reference as a registered waiter would between selecting its
	// per-key lock and acquiring it. A second caller can acquire it first.
	ticket.m.Store(1, &lockGroupEntry{ref: 1})
	for name, run := range map[string]func(){
		"reader": func() { rw.RLock(1); rw.RUnlock(1) },
		"ticket": func() { ticket.Lock(1); ticket.Unlock(1) },
	} {
		t.Run(name, func(t *testing.T) {
			if n := testing.AllocsPerRun(100, run); n != 0 {
				t.Fatalf("acquiring an existing per-key lock allocated %v times", n)
			}
		})
	}
}
