# Concurrent Core

[![Go Reference](https://pkg.go.dev/badge/github.com/llxisdsh/cc.svg)](https://pkg.go.dev/github.com/llxisdsh/cc)

**Concurrent Core for Go** is a compact toolkit for concurrent maps and synchronization primitives, with a focus on predictable latency and low allocation.

## Installation

```bash
go get github.com/llxisdsh/cc
```

## Components

### Concurrent maps

Several map implementations cover general-purpose, flat-storage, ordered, and experimental open-addressing workloads.

| Component                        | Description                                                                      | Typical use                                                                      |
| -------------------------------- | -------------------------------------------------------------------------------- | -------------------------------------------------------------------------------- |
| [**Map**](./map.go)              | Lock-free reads with fine-grained write locking. Drop-in `sync.Map` replacement. | General-purpose mixed read/write workloads.                                      |
| [**FlatMap**](./flat_map.go)     | Flat storage with compact open addressing and low GC pressure.                   | Read-heavy workloads that benefit from fast lookup and iteration.                |
| [**SkipMap**](./skip_map.go)     | Ordered map with concurrent lookup, read, and iteration support.                 | Concurrent ordered data access.                                                   |
| [**FunnelMap**](./funnel_map.go) | Uses `SkipMap` for collision handling and `PLocal` for size tracking.             | Workloads with difficult or adversarial hash distributions.                      |
| [**OFHTMap**](./ofht_map.go)     | Experimental optimistic open addressing with inline key/value storage.           | Allocation-sensitive workloads.                                                   |
| [**DWHTMap**](./dwht_map.go)     | Experimental lock-free open addressing with DWCAS slot publication.              | Concurrent reads and writes with inline storage.                                  |
| [**V28Map**](./v28_map.go)       | Experimental portable SIMD-probed open addressing with separate entries.         | High load factors when SIMD acceleration is available.                            |
| [**V6Map**](./v6_map.go)         | Experimental SWAR-probed open addressing with compact six-slot buckets.          | Portable probing with low GC overhead.                                            |

The map implementations are related as follows:

- `Map` is a streamlined version of [llxisdsh/pb](https://github.com/llxisdsh/pb).
- `FlatMap` is the stable flat-storage API, currently backed by `V6Map`.
- `V28Map` uses portable `simd` by default on Go 1.28 and later, with software emulation when hardware acceleration is unavailable. Go 1.26 and 1.27 use the AVX2 backend on `amd64` when built with `GOEXPERIMENT=simd` and require an AVX2 CPU. In all other configurations, including Go 1.24/1.25, `GOEXPERIMENT=nosimdstable`, and all `-race` builds, `V28Map` is an alias for `Map`.
- See the [benchmark](./benchmark) directory for throughput, tail latency, memory usage, cold starts, and implementation details.

### Processor-local storage

- [**PLocal[T]**](./p_local.go): Processor-local storage. Shards data by P (`GOMAXPROCS`) to reduce contention for counters and temporary buffers.

### Execution patterns

Tools to manage task execution and flow.

- [**WorkerPool**](./worker_pool.go): Worker pool with zero allocation on the common path.
- [**OnceGroup[K, V]**](./once_group.go): Coalesces in-flight duplicate requests with panic propagation.

### Synchronization primitives

Low-overhead coordination tools built on atomics and runtime semaphores.

| Primitive                                     | Behavior                                                                  | Typical use                               |
| :-------------------------------------------- | :------------------------------------------------------------------------ | :---------------------------------------- |
| [**Latch**](./latch.go)                       | One-shot signal; `Open()` releases all waiters and stays open.             | Initialization and shutdown signals.      |
| [**Gate**](./gate.go)                         | Reusable `Open()`/`Close()`/`Pulse()` barrier with broadcast wakeups.      | Pausing and resuming workers.             |
| [**Rally**](./rally.go)                       | Cyclic barrier; `Meet(n)` releases all parties once n arrive.              | Batch coordination and MapReduce stages.  |
| [**Phaser**](./phaser.go)                     | Dynamic barrier with split-phase arrival and advance.                       | Pipeline stages and phased algorithms.    |
| [**Epoch**](./epoch.go)                       | `WaitAtLeast(n)` waits for a counter threshold without a thundering herd.  | Phase coordination and version gates.    |
| [**Barter**](./barter.go)                     | Exchanges values between two goroutines at a synchronization point.       | Producer-consumer handoff.               |
| [**RWLock**](./rw_lock.go)                    | Writer-preferred spin-based read-write lock.                               | Low-latency paths with bounded spinning.  |
| [**TicketLock**](./ticket_lock.go)            | FIFO spin lock based on ticket ownership.                                  | Fair mutual exclusion.                   |
| [**BitLock**](./bit_lock.go)                  | Locks a selected bit in a word.                                             | Fine-grained, compact locking.            |
| [**SeqLock**](./seq_lock.go)                  | Optimistic reads protected by a sequence counter.                           | Tear-free snapshots for read-heavy data. |
| [**FairSemaphore**](./fair_semaphore.go)      | Strict FIFO ordering for permit acquisition.                                | Fair resource admission.                 |
| [**TicketLockGroup**](./ticket_lock_group.go) | Per-key ticket locks with automatic cleanup.                                 | User or resource isolation.              |
| [**RWLockGroup**](./rw_lock_group.go)         | Per-key read-write locks with automatic cleanup.                             | Partitioned data access.                 |
| [**WaitGroup**](./wait_group.go)              | Reusable wait group with `TryWait()` and `Waiters()`.                        | Repeated batch processing.               |

**Implementation note.** The primitives favor a small footprint, direct runtime semaphore integration, and allocation-free hot paths where practical.

### Concurrency helpers

Generic helpers for adding context cancellation and timeouts to blocking operations, plus utilities for periodic and parallel execution.

- **`Wait` / `WaitTimeout`**: Add context cancellation or timeouts to blocking functions.
- **`Do`**: Execute a function returning an error with context support.
- **`Repeat`**: Run an action periodically until the context is cancelled or an error occurs.
- **`Parallel`**: Execute tasks concurrently with fail-fast error handling.

## Quick Start

### Concurrent Map

```go
package main

import "github.com/llxisdsh/cc"

func main() {
    // Map: sync.Map-compatible API with lock-free reads
    var m cc.Map[string, int]
    m.Store("foo", 1)

    // FlatMap: flat storage
    fm := cc.NewFlatMap[string, int](cc.WithCapacity(1000))
    fm.Store("bar", 2)

    // SkipMap: ordered concurrent map
    sm := cc.NewSkipMap[string, int]()
    sm.Store("baz", 3)

    // FunnelMap: resilient collision handling
    funnel := cc.NewFunnelMap[string, int]()
    funnel.Store("qux", 4)

    // Compute: atomic read-modify-write
    // The callback runs under the key's root bucket lock.
    m.Compute("foo", func(e *cc.MapEntry[string, int]) {
        if e.Loaded() {
            // Atomically increment if exists
            e.Update(e.Value() + 1)
        } else {
            // Initialize if missing
            e.Update(1)
        }
    })

    // Rebuild blocks new writers while running a batch of updates.
    // Readers can observe each update during the rebuild.
    m.Rebuild(func(r *cc.MapRebuild[string, int]) {
        r.Store("new", 1)
        r.Delete("old")
        r.Compute("counter", func(e *cc.MapEntry[string, int]) {
            e.Update(e.Value() + 1)
        })
    })

    // By default, cc's hash maps use the int key itself as the initial hash.
    // This is fast for sequential or uniformly random IDs.
    var sequential cc.Map[int, int]

    // If shared low bits (as in i << 12) cause IDs to cluster in a few
    // buckets, try Go's built-in hasher for a more even distribution.
    shifted := cc.NewMap[int, int](cc.WithBuiltInHasher[int]())
    for i := range 1000 {
        sequential.Store(i, i)
        shifted.Store(i<<12, i)
    }
}
```

### Processor-local storage

`PLocal` keeps one shard per Go P, reducing contention when a shared counter or
temporary state would otherwise become a hot spot. The common forms are:

```go
// One counter distributed across the available Ps.
var c cc.PLocalCounter
c.Add(1)
total := c.Value()

// A fixed group of P-local counters for a hot path.
counters := cc.NewPooledLocalCounterN(2)
counters.Add(0, 1)
counters.Add(1, 2)
total0 := counters.Value(0)

// Generic processor-local state.
var p cc.PLocal[*bytes.Buffer]
p.With(func(buf **bytes.Buffer) {
    if *buf == nil { *buf = new(bytes.Buffer) }
    (*buf).WriteString("data")
})
```

### WorkerPool

```go
// Create a pool with 10 workers and queue size of 100
wp := cc.NewWorkerPool(10, 100)

// Optional: Handle panics from workers
wp.OnPanic = func(r any) {
    log.Printf("Worker panicked: %v", r)
}

// Submit non-blocking task (blocks if queue full)
wp.Submit(func() {
    process()
})

// Wait for all tasks to complete without closing
wp.Wait()

// Graceful shutdown
wp.Close()
```

### OnceGroup

```go
var g cc.OnceGroup[string, string]
// Coalesce in-flight duplicate requests.
// Results are not cached; later calls for the same key run again.
// Panic and Goexit are propagated to current waiters only.
val, err, shared := g.Do("key", func() (string, error) {
    return "expensive-op", nil
})
```

### Concurrency Helpers

```go
// Wait: Add Context cancellation to a blocking function
err := cc.Wait(ctx, func() {
    wg.Wait()
})

// WaitTimeout: Add Timeout to a blocking function
if err := cc.WaitTimeout(time.Second, wg.Wait); err != nil {
    // timed out
}

// Do: Execute a function that returns error, with Context support
err := cc.Do(ctx, func() error {
    return complexOp()
})

// Repeat: Run action periodically until Context cancelled or error
cc.Repeat(ctx, 5*time.Second, func(ctx context.Context) error {
    return reloadConfig()
})

// Parallel: Execute N tasks concurrently (fail-fast on error)
err := cc.Parallel(ctx, 10, func(ctx context.Context, i int) error {
    return processItem(i)
})
```

### Primitive examples

#### Coordination

```go
// Latch: One-shot signal (e.g., init finished)
var l cc.Latch
go func() { l.Open() }()
l.Wait() // Blocks until Open()

// Gate: Reusable stop/go barrier
var g cc.Gate
g.Open()   // All waiters pass
g.Close()  // Future waiters block
g.Pulse()  // Wake current waiters only, remain closed

// Rally: Cyclic barrier for N parties
var r cc.Rally
r.Meet(3)  // Blocks until 3 goroutines arrive

// WaitGroup: Reusable
var wg cc.WaitGroup
wg.Go(func() { /* work */ })
// Add timeout support via cc.WaitTimeout
err := cc.WaitTimeout(time.Second, wg.Wait)
```

#### Locking

```go
// RWLock: Writer-preferred R/W lock (avoids writer starvation)
var rw cc.RWLock
rw.Lock() // Higher priority than RLock

// TicketLock: Fair mutex (FIFO), no starvation
var mu cc.TicketLock
mu.Lock()
defer mu.Unlock()

// BitLock: Memory-efficient lock using a single bit in uint64
var state uint64
const lockBit = 1 << 63
cc.BitLockUint64(&state, lockBit) // Spins until bit 63 is 0, then sets it
cc.BitUnlockUint64(&state, lockBit)

// SeqLock: Tear-free snapshots for read-heavy small data
var sl cc.SeqLock
var slot cc.SeqLockSlot[string]
cc.SeqLockWrite(&sl, &slot, "data") // Writer
val := cc.SeqLockRead(&sl, &slot)   // Reader (optimistic, no blocking)
```

#### Keyed locks

```go
// Lock by key (string, int, etc.) without memory leaks
var locks cc.TicketLockGroup[string]

locks.Lock("user:123")
// Critical section for user:123
locks.Unlock("user:123")
```

#### Other primitives

```go
// Phaser: Dynamic barrier (Java-style)
p := cc.NewPhaser()
p.Register()
phase := p.ArriveAndAwaitAdvance()

// Epoch: Wait for counter to reach target (e.g., version waits)
var e cc.Epoch
e.WaitAtLeast(5) // Blocks until e.Add() reaches 5

// Barter: Exchanger for 2 goroutines
b := cc.NewBarter[string]()
// G1: b.Exchange("ping") -> returns "pong"
// G2: b.Exchange("pong") -> returns "ping"
```
