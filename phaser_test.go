package cc

import (
	"testing"
)

func TestPhaser_Boundary(t *testing.T) {
	p := NewPhaser()
	// Set state to have 65535 parties.
	p.state.Store(uint64(65535) << 16)

	defer func() {
		if r := recover(); r == nil {
			t.Error("Phaser.Register should panic on overflow")
		} else if r != "cc: Phaser parties overflow" {
			t.Errorf("Unexpected panic: %v", r)
		}
	}()

	p.Register()
}

func TestPhaser_ArrivalRequiresRegisteredParty(t *testing.T) {
	for _, name := range []string{"Arrive", "ArriveAndAwaitAdvance", "ArriveAndDeregister"} {
		t.Run(name, func(t *testing.T) {
			p := NewPhaser()
			defer func() {
				if r := recover(); r != "cc: Phaser has no registered parties" {
					t.Fatalf("panic = %v, want cc: Phaser has no registered parties", r)
				}
			}()
			switch name {
			case "Arrive":
				p.Arrive()
			case "ArriveAndAwaitAdvance":
				p.ArriveAndAwaitAdvance()
			default:
				p.ArriveAndDeregister()
			}
		})
	}
}

func TestPhaser_Basic(t *testing.T) {
	p := NewPhaser()
	p.Register() // 1 party (Main)

	// Start a worker
	p.Register() // 2 parties
	go func() {
		// Phase 0
		p.ArriveAndAwaitAdvance()
		// Phase 1
		p.ArriveAndDeregister()
	}()

	// Phase 0
	phase := p.ArriveAndAwaitAdvance()
	if phase != 1 {
		t.Errorf("expected phase 1, got %d", phase)
	}

	// Phase 1: worker deregisters.
	// Only 1 party left (me).
	// Calling Arrive should advance immediately.
	phase = p.ArriveAndAwaitAdvance()
	if phase != 2 {
		t.Errorf("expected phase 2, got %d", phase)
	}
}

func TestPhaser_SplitPhase(t *testing.T) {
	for _, name := range []string{"Arrive", "ArriveAndDeregister", "ArriveThenDeregister"} {
		t.Run(name, func(t *testing.T) {
			p := NewPhaser()
			p.Register()
			p.Register()
			arrive := p.Arrive
			if name == "ArriveAndDeregister" {
				arrive = p.ArriveAndDeregister
			}
			for i := range 2 {
				if name == "ArriveThenDeregister" && i == 1 {
					arrive = p.ArriveAndDeregister
				}
				phase := arrive()
				if phase != 0 {
					t.Fatalf("arrival phase = %d, want 0", phase)
				}
			}
			if next := p.AwaitAdvance(0); next != 1 {
				t.Fatalf("AwaitAdvance = %d, want 1", next)
			}
		})
	}
}

func TestPhaser_Dynamic(t *testing.T) {
	p := NewPhaser()
	p.Register() // Me

	const n = 5
	for range n {
		p.Register()
		go func() {
			p.ArriveAndAwaitAdvance()
		}()
	}

	// Wait for all to arrive
	p.ArriveAndAwaitAdvance()
	// All should pass
}
