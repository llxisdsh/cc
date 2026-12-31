//go:build wasm && !cc_cachelinesize_32 && !cc_cachelinesize_64 && !cc_cachelinesize_128 && !cc_cachelinesize_256

package opt

// wasm has no physical cache-line size in x/sys/cpu. Keep a non-zero logical
// size so shared layout formulas remain valid; wasm padding is disabled
// separately by padding_off.go.
const CacheLineSize_ = uintptr(64)
