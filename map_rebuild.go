package cc

// MapRebuild provides access to map operations during a rebuild.
// It delegates operations to the map currently being rebuilt.
// All operations on this struct ignore the rebuild hint (assuming the caller holds the rebuild lock).
//
// WARNING:
// - Only valid inside the callback; do NOT keep, return, or use it outside.
// - Callbacks have the same panic restrictions as [Map.Compute] and [Map.Rebuild].
// - Not safe across goroutines.
// 警告：仅在回调期间有效；不可保存或让其指针逃逸，不可跨协程使用，不得Panic或不外泄。
type MapRebuild[K comparable, V any] struct {
	m *Map[K, V]
	f *FlatMap[K, V]
}

// Load returns the value for key and true if present.
// Otherwise, it returns the zero value of V and false.
func (m *MapRebuild[K, V]) Load(key K) (value V, ok bool) {
	if m.m != nil {
		return m.m.Load(key)
	}
	return m.f.Load(key)
}

// LoadOrStore returns the existing value for key, if any. Otherwise, it
// stores and returns value. The loaded result reports whether key was present.
func (m *MapRebuild[K, V]) LoadOrStore(key K, value V) (actual V, loaded bool) {
	return m.Compute(key, func(e *MapEntry[K, V]) {
		if e.Loaded() {
			return
		}
		e.Update(value)
	})
}

// LoadOrStoreFn is like [MapRebuild.LoadOrStore] but calls valueFn
// only if key is absent.
func (m *MapRebuild[K, V]) LoadOrStoreFn(key K, valueFn func() V) (actual V, loaded bool) {
	return m.Compute(key, func(e *MapEntry[K, V]) {
		if e.Loaded() {
			return
		}
		e.Update(valueFn())
	})
}

// LoadAndUpdate replaces the value for key if present. It returns the
// previous value and reports whether key was present.
func (m *MapRebuild[K, V]) LoadAndUpdate(key K, value V) (previous V, loaded bool) {
	_, loaded = m.Compute(key, func(e *MapEntry[K, V]) {
		if e.Loaded() {
			previous = e.Value()
			e.Update(value)
		}
	})
	return previous, loaded
}

// LoadAndDelete removes key and returns its previous value, if any.
// The loaded result reports whether key was present.
func (m *MapRebuild[K, V]) LoadAndDelete(key K) (previous V, loaded bool) {
	_, loaded = m.Compute(key, func(e *MapEntry[K, V]) {
		if e.Loaded() {
			previous = e.Value()
			e.Delete()
		}
	})
	return previous, loaded
}

// Store sets the value for key.
//
// Note: Store and other writes preserve the original key on update.
// If +0 matches a stored -0, Range still yields -0. Reinserting after
// deletion uses the new key.
func (m *MapRebuild[K, V]) Store(key K, value V) {
	m.Compute(key, func(e *MapEntry[K, V]) {
		e.Update(value)
	})
}

// Swap stores value for key and returns the previous value, if any.
// The loaded result reports whether key was present.
func (m *MapRebuild[K, V]) Swap(key K, value V) (previous V, loaded bool) {
	_, loaded = m.Compute(key, func(e *MapEntry[K, V]) {
		previous = e.Value()
		e.Update(value)
	})
	return previous, loaded
}

// Delete removes key from the map if present.
func (m *MapRebuild[K, V]) Delete(key K) {
	m.Compute(key, func(e *MapEntry[K, V]) {
		e.Delete()
	})
}

// Compute applies fn to the entry for key during a rebuild.
// It returns the resulting value and reports whether key was present
// before fn ran.
func (m *MapRebuild[K, V]) Compute(
	key K,
	fn func(e *MapEntry[K, V]),
) (actual V, loaded bool) {
	if m.m != nil {
		return m.m.computeEntry(&key, fn, computeInit|computeIgnoreHint)
	}
	return m.f.computeEntry(&key, fn, computeInit|computeIgnoreHint)
}

// Range calls yield for each key-value pair until yield returns false.
func (m *MapRebuild[K, V]) Range(yield func(key K, value V) bool) {
	if m.m != nil {
		m.m.Range(yield)
		return
	}
	m.f.Range(yield)
}

// All returns an iterator over the key-value pairs visited by [MapRebuild.Range].
func (m *MapRebuild[K, V]) All() func(yield func(K, V) bool) {
	return m.Range
}

// ComputeRange applies yield to each entry during a rebuild. It stops
// after applying the change for which yield returns false.
func (m *MapRebuild[K, V]) ComputeRange(yield func(e *MapEntry[K, V]) bool) {
	if m.m != nil {
		m.m.computeRange(yield, true)
		return
	}
	m.f.computeRange(yield, true)
}

// Entries returns [MapRebuild.ComputeRange] as an iterator.
// The same callback restrictions apply to the loop body.
func (m *MapRebuild[K, V]) Entries() func(yield func(e *MapEntry[K, V]) bool) {
	return m.ComputeRange
}

// Size sums the striped counters. Earlier writers that started before the
// rebuild state was installed may still finish and update the count.
func (m *MapRebuild[K, V]) Size() int {
	if m.m != nil {
		return m.m.Size()
	}
	return m.f.Size()
}

// ToMap collects up to limit entries into a map[K]V.
// Omitting limit collects everything; limit <= 0 returns an empty map.
func (m *MapRebuild[K, V]) ToMap(limit ...int) map[K]V {
	if m.m != nil {
		return m.m.ToMap(limit...)
	}
	return m.f.ToMap(limit...)
}
