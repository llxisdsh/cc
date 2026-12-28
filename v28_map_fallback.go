//go:build race || !((go1.26 && !go1.28 && amd64 && goexperiment.simd) || (go1.28 && goexperiment.simdstable))

package cc

// Go 1.26 and 1.27 require amd64 and GOEXPERIMENT=simd. Starting with
// Go 1.28, only disabling stable SIMD or enabling -race forces this fallback.
type V28Map[K comparable, V any] = Map[K, V]

func NewV28Map[K comparable, V any](options ...func(*MapConfig)) *V28Map[K, V] {
	return NewMap[K, V](options...)
}
