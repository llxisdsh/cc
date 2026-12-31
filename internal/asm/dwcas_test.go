//go:build !race && (amd64 || arm64)

package asm

import (
	"runtime"
	"testing"
	"unsafe"
)

func TestDWCAS(t *testing.T) {
	type testSlot struct {
		ctrl  uint64
		entry unsafe.Pointer
	}
	raw := make([]testSlot, 3)
	var slot *testSlot
	for i := range raw[:2] {
		candidate := &raw[i]
		if uintptr(unsafe.Pointer(candidate))%16 == 0 {
			slot = candidate
			break
		}
	}
	if slot == nil {
		t.Fatal("could not allocate a 16-byte-aligned DWCAS slot")
	}
	base := unsafe.Pointer(slot)
	var oldValue, newValue, failedOldValue, failedNewValue uint64
	slot.ctrl = 10
	slot.entry = unsafe.Pointer(&oldValue)

	// successful CAS
	ok := DWCAS(base, uint64(10), unsafe.Pointer(&oldValue), uint64(30), unsafe.Pointer(&newValue))
	if !ok {
		t.Fatalf("expected CAS to succeed")
	}
	if slot.ctrl != 30 || slot.entry != unsafe.Pointer(&newValue) {
		t.Fatalf("CAS published the wrong pair")
	}

	// failed CAS
	ok = DWCAS(base, uint64(10), unsafe.Pointer(&failedOldValue), uint64(50), unsafe.Pointer(&failedNewValue))
	if ok {
		t.Fatalf("expected CAS to fail")
	}
	if slot.ctrl != 30 || slot.entry != unsafe.Pointer(&newValue) {
		t.Fatalf("failed CAS changed the pair")
	}
	runtime.KeepAlive(&oldValue)
	runtime.KeepAlive(&newValue)
	runtime.KeepAlive(&failedOldValue)
	runtime.KeepAlive(&failedNewValue)
}

func TestDWCASPublishesPayload(t *testing.T) {
	// The pair carries the sequence only. Payload is deliberately separate:
	// a reader that acquired an odd sequence must see the preceding write.
	var words [3]uint64
	slot := unsafe.Pointer(&words[0])
	if uintptr(slot)%16 != 0 {
		slot = unsafe.Pointer(&words[1])
	}
	advance := func(from, to uint64) {
		for !DWCAS(slot, from, nil, to, nil) {
			runtime.Gosched()
		}
	}
	const rounds = 1024
	var payload uint64
	done := make(chan struct{})
	go func() {
		for i := uint64(1); i <= rounds; i++ {
			even := 2 * (i - 1)
			advance(even, even) // Acquire the previous reader's acknowledgement.
			payload = i
			advance(even, even+1)
		}
		close(done)
	}()
	for i := uint64(1); i <= rounds; i++ {
		odd := 2*i - 1
		advance(odd, odd)
		if got := payload; got != i {
			t.Errorf("sequence %d published payload %d, want %d", odd, got, i)
		}
		advance(odd, odd+1)
	}
	<-done
}
