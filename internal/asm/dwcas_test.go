//go:build !race && (amd64 || arm64)

package asm

import (
	"runtime"
	"testing"
	"unsafe"
)

func TestDWCAS(t *testing.T) {
	raw := make([]unsafe.Pointer, 3)
	base := unsafe.Pointer(&raw[0])
	if uintptr(base)%16 != 0 {
		base = unsafe.Pointer(&raw[1])
	}

	ptr := (*[2]uintptr)(base)
	ptr[0] = 10
	ptr[1] = 20

	// successful CAS
	ok := DWCAS(base, uint64(10), unsafe.Pointer(uintptr(20)), uint64(30), unsafe.Pointer(uintptr(40))) //nolint:all
	if !ok {
		t.Fatalf("expected CAS to succeed")
	}
	if ptr[0] != 30 || ptr[1] != 40 {
		t.Fatalf("expected 30, 40, got %d, %d", ptr[0], ptr[1])
	}

	// failed CAS
	ok = DWCAS(base, uint64(10), unsafe.Pointer(uintptr(20)), uint64(50), unsafe.Pointer(uintptr(60))) //nolint:all
	if ok {
		t.Fatalf("expected CAS to fail")
	}
	if ptr[0] != 30 || ptr[1] != 40 {
		t.Fatalf("expected 30, 40, got %d, %d", ptr[0], ptr[1])
	}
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
