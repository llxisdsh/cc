package cc

import (
	"bytes"
	"fmt"
	"runtime"
	"runtime/debug"
)

// OnceGroupResult holds the results of Do, so they can be passed on a channel.
type OnceGroupResult[V any] struct {
	Val    V
	Err    error
	Shared bool
}

// call represents an in-flight or completed OnceGroup.Do call
type call[V any] struct {
	latch    Latch
	val      V
	err      error
	shared   bool
	returned bool // fn returned a result, including an ordinary error.
	chans    []chan<- OnceGroupResult[V]
}

// OnceGroup represents a class of work and forms a namespace in
// which units of work can be executed with duplicate suppression.
//
// OnceGroup has singleflight-style semantics, not sync.Once semantics:
// it suppresses only concurrent duplicate calls. When an in-flight call
// completes, whether it returns normally, panics, or calls runtime.Goexit,
// the key is forgotten and later calls for the same key execute fn again.
type OnceGroup[K comparable, V any] struct {
	m Map[K, *call[V]]
}

// Do execute and returns the results of the given function, making
// sure that only one execution is in-flight for a given key at a
// time. If a duplicate comes in, the duplicate caller waits for the
// original to complete and receives the same results.
// The return value shared indicates whether v was given to multiple callers.
//
// If fn panics or calls runtime.Goexit, the same outcome is propagated to all
// callers waiting on that in-flight call. The key is not marked as permanently
// complete, so a later Do call for the same key will invoke fn again.
func (g *OnceGroup[K, V]) Do(
	key K,
	fn func() (V, error),
) (V, error, bool) {
	c, loaded := g.join(key, nil)
	if loaded {
		c.latch.Wait()
		if !c.returned {
			if e, ok := c.err.(*panicError); ok {
				panicOnceGroup(e)
			}
			runtime.Goexit()
		}
		return c.val, c.err, true
	}

	// Primary executes with panic/Goexit semantics compatible with x/sync/singleflight.
	g.doCall(c, key, fn)
	return c.val, c.err, c.shared
}

// DoChan is like Do but returns a channel that will receive the
// results when they are ready.
//
// The returned channel will not be closed.
//
// If the primary execution panics, DoChan will propagate the panic to the
// caller's goroutine. To ensure the panic is not lost and is observed, the
// goroutine handling the channel will panic and then block forever (select {}),
// matching x/sync/singleflight behavior.
//
// Like Do, DoChan suppresses only in-flight duplicates. After the call finishes
// or panics, later calls for the same key execute fn again.
func (g *OnceGroup[K, V]) DoChan(
	key K,
	fn func() (V, error),
) <-chan OnceGroupResult[V] {
	ch := make(chan OnceGroupResult[V], 1)
	c, loaded := g.join(key, ch)
	if !loaded {
		go g.doCall(c, key, fn)
	}
	return ch
}

// Register waiters under the same key lock that removes the completed call.
// Once removed (or forgotten), the waiter list and shared flag are final.
func (g *OnceGroup[K, V]) join(key K, ch chan<- OnceGroupResult[V]) (*call[V], bool) {
	return g.m.Compute(key, func(e *MapEntry[K, *call[V]]) {
		c := e.Value()
		if e.Loaded() {
			c.shared = true
		} else {
			c = new(call[V])
			e.Update(c)
		}
		if ch != nil {
			c.chans = append(c.chans, ch)
		}
	})
}

// Forget tells the group to stop tracking a key. Future calls
// to Do for this key will invoke the function rather than waiting for
// an existing call to complete.
func (g *OnceGroup[K, V]) Forget(key K) {
	g.m.Delete(key)
}

// ForgetUnshared deletes the key only if no duplicates joined.
func (g *OnceGroup[K, V]) ForgetUnshared(key K) bool {
	deleted := false
	_, _ = g.m.Compute(
		key,
		func(it *MapEntry[K, *call[V]]) {
			if it.Loaded() && !it.Value().shared {
				it.Delete()
				deleted = true
			}
		},
	)
	return deleted
}

// doCall runs fn with panic/Goexit semantics and broadcasts results.
func (g *OnceGroup[K, V]) doCall(
	c *call[V],
	key K,
	fn func() (V, error),
) {
	defer func() {
		// Unregister before waking waiters. Forget may have installed
		// another call for this key while fn was running.
		g.m.Compute(key, func(it *MapEntry[K, *call[V]]) {
			if it.Loaded() && it.Value() == c {
				it.Delete()
			}
		})
		c.latch.Open()
		if !c.returned {
			if e, ok := c.err.(*panicError); ok {
				if len(c.chans) > 0 {
					go panicOnceGroup(e)
					select {}
				}
				panicOnceGroup(e)
			}
			return // runtime.Goexit is already unwinding the primary.
		}
		for _, ch := range c.chans {
			ch <- OnceGroupResult[V]{Val: c.val, Err: c.err, Shared: c.shared}
		}
	}()

	// A recovered panic returns from the inner call, even with panicnil=1.
	// Goexit unwinds straight to the outer defer and publishes no result.
	var panicErr error
	func() {
		defer func() {
			if !c.returned {
				panicErr = newPanicError(recover())
			}
		}()

		c.val, c.err = fn()
		c.returned = true
	}()

	if !c.returned {
		c.err = panicErr
	}
}

// -------------------------
// Panic/Goexit handling
// -------------------------

// panicError mirrors the type used by x/sync/singleflight.
// A panicError is an arbitrary value recovered from a panic
// with the stack trace during the execution of given function.
type panicError struct {
	value any
	stack []byte
}

// Error implements error interface.
func (p *panicError) Error() string {
	return fmt.Sprintf("%v\n\n%s", p.value, p.stack)
}

// Unwrap returns the underlying error value, if any.
func (p *panicError) Unwrap() error {
	if err, ok := p.value.(error); ok {
		return err
	}
	return nil
}

func newPanicError(v any) error {
	stack := debug.Stack()
	// Trim first line "goroutine N [status]:" which can be misleading.
	if line := bytes.IndexByte(stack, '\n'); line >= 0 {
		stack = stack[line+1:]
	}
	return &panicError{value: v, stack: stack}
}

//go:noinline
func panicOnceGroup(e *panicError) {
	panic(e)
}
