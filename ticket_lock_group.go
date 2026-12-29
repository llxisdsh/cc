package cc

// TicketLockGroup allows locking on arbitrary keys (string, int, struct, etc.).
// It dynamically manages a set of locks associated with values.
// Lock and Unlock panic if the key is unequal to itself (e.g. NaN).
//
// Features:
//   - Infinite Keys: No need to pre-allocate locks.
//   - Auto-Cleanup: Locks are automatically removed from memory when unlocked and no one else is waiting.
//   - Low Overhead: Uses a sharded map structure internally for concurrent access.
//
// Usage:
//
//	var group TicketLockGroup[string]
//	group.Lock("user-123")
//	// Critical section for user-123
//	group.Unlock("user-123")
//
// Implementation Note:
// It uses reference counting to safely delete entries.
type TicketLockGroup[K comparable] struct {
	_ noCopy
	m Map[K, *lockGroupEntry]
}

// ref includes callers waiting on mu. Compute serializes changes to ref,
// so acquiring an existing entry can reuse the pointer already in the map.
type lockGroupEntry struct {
	mu  TicketLock
	ref int32
}

// Both lock groups must be able to find the same entry again at unlock.
func checkLockKey[K comparable](key K) {
	if key != key {
		panic("cc: lock key must equal itself")
	}
}

// Lock acquires the lock for the given key.
func (g *TicketLockGroup[K]) Lock(k K) {
	checkLockKey(k)
	v, _ := g.m.Compute(k, func(e *MapEntry[K, *lockGroupEntry]) {
		val := e.Value()
		if val == nil {
			val = &lockGroupEntry{}
			e.Update(val)
		}
		val.ref++
	})
	v.mu.Lock()
}

// Unlock releases the lock for the given key.
func (g *TicketLockGroup[K]) Unlock(k K) {
	checkLockKey(k)
	v, ok := g.m.Load(k)
	if !ok {
		return
	}
	v.mu.Unlock()

	g.m.Compute(k, func(e *MapEntry[K, *lockGroupEntry]) {
		val := e.Value()
		if val == nil {
			return
		}
		val.ref--
		if val.ref <= 0 {
			e.Delete()
		}
	})
}
