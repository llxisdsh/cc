package cc

import (
	"errors"
	"sync/atomic"
)

var ErrPoolClosed = errors.New("cc: pool closed")

// WorkerPool uses the Reusable WaitGroup and robust worker logic.
type WorkerPool struct {
	jobs      chan func()
	wg        WaitGroup // cc.WaitGroup for worker goroutine lifecycle
	taskWg    WaitGroup // cc.WaitGroup for task completion tracking
	maxWorker int32
	workers   atomic.Int32
	closed    bool
	mu        RWLock
	// OnPanic is called when a worker panics.
	// If nil, the panic is ignored.
	OnPanic func(r any)
}

// NewWorkerPool creates a new pool with the given number of workers and queue size.
// The workers are started lazily as tasks are submitted.
// workers must be positive and fit in int32; queueSize must be non-negative
// (zero is unbuffered).
func NewWorkerPool(workers int, queueSize int) *WorkerPool {
	if workers <= 0 {
		panicWorkerPoolWorkersMustBePositive()
	}
	if int64(workers) > int64(1<<31-1) {
		panicWorkerPoolWorkersOverflow()
	}
	return &WorkerPool{
		jobs:      make(chan func(), queueSize),
		maxWorker: int32(workers),
	}
}

// Submit sends a task to the pool.
//
// Tasks run on reusable workers. If a task or its OnPanic handler calls
// runtime.Goexit, that worker exits and queued tasks can be left unrun.
//
// Blocking Behavior:
//   - If the queue is full, this method blocks until a slot becomes available.
//   - If the pool is closed, it returns ErrPoolClosed immediately.
//
// Notes:
//   - If Close() is called while Submit is blocked waiting for queue space,
//     Close() will also block waiting for the read-lock held by Submit to be released.
//     This can delay shutdown if workers are slow to process tasks.
func (p *WorkerPool) Submit(task func()) error {
	// Protected by RLock to ensure we don't send on closed channel
	p.mu.RLock()
	if p.closed {
		p.mu.RUnlock()
		return ErrPoolClosed
	}

	// Start before sending so an unbuffered queue has a receiver. Keep the read
	// lock until workers are registered so Close cannot miss a new worker.
	if p.workers.Load() < p.maxWorker {
		if p.workers.Add(1) <= p.maxWorker {
			p.startWorker()
		} else {
			p.workers.Add(-1)
		}
	}

	p.taskWg.Add(1)
	p.jobs <- task
	p.mu.RUnlock()

	return nil
}

func (p *WorkerPool) startWorker() {
	p.wg.Go(func() {
		defer func() {
			p.workers.Add(-1)
			if r := recover(); r != nil {
				// A later Submit can replace this worker.
				if p.OnPanic != nil {
					p.OnPanic(r)
				}
			}
		}()

		for task := range p.jobs {
			func() {
				defer p.taskWg.Done() // Includes completion of the panic handler.
				defer func() {
					if r := recover(); r != nil {
						// Recover from task panic so worker can continue.
						if p.OnPanic != nil {
							p.OnPanic(r)
						}
					}
				}()
				task()
			}()
		}
	})
}

// Close closes the queue once. Every caller waits for the workers to exit,
// even if another caller closed the queue. Subsequent Submit calls return
// ErrPoolClosed.
func (p *WorkerPool) Close() {
	p.mu.Lock()
	if !p.closed {
		p.closed = true
		close(p.jobs)
	}
	p.mu.Unlock()

	p.wg.Wait()
}

// Wait blocks until all submitted tasks complete, without closing the pool.
// This is useful for batch synchronization while keeping the pool alive.
//
// Notes:
//   - Concurrent batch reuse must obey [WaitGroup]'s generation restriction.
func (p *WorkerPool) Wait() {
	p.taskWg.Wait()
}

// Pending returns the number of tasks waiting in the queue.
func (p *WorkerPool) Pending() int {
	return len(p.jobs)
}

// Running returns the number of currently active workers.
func (p *WorkerPool) Running() int {
	return int(p.workers.Load())
}

//go:noinline
func panicWorkerPoolWorkersMustBePositive() {
	panic("cc: workers must be positive")
}

//go:noinline
func panicWorkerPoolWorkersOverflow() {
	panic("cc: workers exceed max int32")
}
