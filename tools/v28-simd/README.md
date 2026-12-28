# V28 SIMD backend

This branch targets Go 1.28 stable SIMD. Stable `simd` is enabled by default
in Go 1.28, so ordinary users do not need to set `GOEXPERIMENT`. The probing
loop lives in `V28Map.Load`.

Go 1.28rc1 does not yet expose `simd.Mask8s.ToBits` or
`simd.MaxMaskBitsLen`. The rc1-compatible implementation converts the mask to
the portable byte vector and compresses its sign bits locally. It is kept
behind the same stable-SIMD build condition, so the source remains portable
while the upstream mask extraction API can be adopted later if it lands.

## Build selection

- Go 1.28+, stable SIMD, and a non-race build select the V28 backend.
- Older Go versions, `GOEXPERIMENT=nosimdstable`, and race builds expose
  `V28Map` as an alias of `Map`; they do not exercise V28.
- The root `go.mod` remains at Go 1.24 for those fallback builds.
- The SIMD CI job uses Go `1.28.x` and native Go commands. It requires that
  toolchain to be available; no temporary SDK or overlay is installed by CI.

## Before merging into main

1. Verify that the Go 1.28 toolchain exposes stable `simd` by default and can
   compile the direct generic `Load` method.
2. Run ordinary tests, then run the full suite and focused V28 tests. The
   following commands assume the Go 1.28 toolchain:

   ```powershell
   Remove-Item Env:GOEXPERIMENT -ErrorAction SilentlyContinue
   go test ./...
   go build ./...
   go test ./...
   go test -run '^TestV28' -count=10 ./...
   $env:GOEXPERIMENT = 'nosimdstable'
   go test ./...
   ```

3. Run V28 on amd64 and arm64, and check supported vector widths and
   hit/miss benchmarks. Race tests validate only the Map fallback.
4. Revisit the root README's Experimental label after validating V28 itself.
   Stable SIMD in Go does not by itself make the V28 map API stable.

The stable SIMD build condition is `goexperiment.simdstable`. If a future
toolchain adds a native mask-to-bits API, it can replace the local conversion
after a benchmark comparison; the build selection does not need another user
configurable switch.

## SIMD width

Vector width follows Go's portable SIMD feature selection, not just the
largest vector instruction supported by the CPU. The previously tested Go
1.27.3 requires both AVX2 and VPCLMULQDQ to select 256 bits by default. The
Threadripper 3970X supports AVX2 but not VPCLMULQDQ, so that toolchain selects
128 bits. Recheck the policy when Go 1.28 is released.

`GODEBUG=simd=+256` bypasses the full-feature check in that tested toolchain
and works for V28's AVX2-only byte operations. It affects the whole process
and does not make missing instructions available. V28 does not force this
setting; do not request widths or operations unsupported by the CPU.

V28 currently requires a power-of-two vector width from 16 to 64 bytes whose
mask fits in one native uint word. Supporting wider future vectors is
separate work; retain the layout guard. For js/wasm, use a cache-line override
such as `-tags=cc_cachelinesize_64` for this repository's configuration.
