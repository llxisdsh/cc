package benchmark

import (
	"runtime"
	"sync"
	"testing"
	"time"
	_ "unsafe"

	"github.com/alphadose/haxmap"
	"github.com/llxisdsh/cc"
	"github.com/puzpuzpuz/xsync/v4"
	"github.com/zhangyunhao116/skipmap"
)

//go:nosplit
//go:linkname runtime_cheaprand runtime.cheaprand
func runtime_cheaprand() uint32

// getMemUsage samples allocated Go heap memory in MiB.
func getMemUsage() uint64 {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return m.Alloc / 1024 / 1024
}

// Each phase times all workers together. Dividing its elapsed time by
// testOps gives wall time per operation across the whole group.
const (
	numMaps      = 1024 * 1024 // map count, must be power of 2
	numCPU       = 8
	opsPerWorker = 10_000_000
	testOps      = numCPU * opsPerWorker
)

func TestColdStart_cc_FlatMap(t *testing.T) {
	t.Logf("Initializing %d instances...", numMaps)

	// create array of 1 million map instance pointers
	maps := make([]*cc.FlatMap[int, int], numMaps)
	for i := 0; i < numMaps; i++ {
		maps[i] = cc.NewFlatMap[int, int]()
	}

	// Collect setup garbage before starting the timer.
	runtime.GC()
	runtime.GC()

	t.Logf("Starting formal test of %d Store operations...", testOps)
	var wg sync.WaitGroup
	wg.Add(numCPU)

	start := time.Now()

	for range numCPU {
		go func() {
			for range opsPerWorker {
				mapIdx := runtime_cheaprand() & (numMaps - 1)
				key := int(runtime_cheaprand())

				maps[mapIdx].Store(key, key+1)

			}

			wg.Done()
		}()
	}
	wg.Wait()
	elapsed := time.Since(start)
	avgNs := elapsed.Nanoseconds() / testOps
	opsPerSec := float64(testOps) / elapsed.Seconds()

	t.Logf("Store operation results:")
	t.Logf("  Total operations: %d", testOps)
	t.Logf("  Total time: %v", elapsed)
	t.Logf("  Wall time per operation: %d ns/op", avgNs)
	t.Logf("  Throughput: %.0f ops/sec", opsPerSec)
	t.Logf("  Memory usage: %d MiB", getMemUsage())

	t.Logf("Starting formal test of %d Load operations...", testOps)

	// Load test
	{
		time.Sleep(2 * time.Second)
		runtime.GC()
		runtime.GC()

		var wg sync.WaitGroup
		wg.Add(numCPU)

		start = time.Now()
		for range numCPU {
			go func() {
				for i := 0; i < opsPerWorker; i++ {
					mapIdx := runtime_cheaprand() & (numMaps - 1)
					key := int(runtime_cheaprand())
					_, _ = maps[mapIdx].Load(key)
				}

				wg.Done()
			}()
		}
		wg.Wait()
		elapsed := time.Since(start)
		avgNs := elapsed.Nanoseconds() / testOps
		opsPerSec := float64(testOps) / elapsed.Seconds()

		t.Logf("Load operation results:")
		t.Logf("  Total operations: %d", testOps)
		t.Logf("  Total time: %v", elapsed)
		t.Logf("  Wall time per operation: %d ns/op", avgNs)
		t.Logf("  Throughput: %.0f ops/sec", opsPerSec)
		t.Logf("  Memory usage: %d MiB", getMemUsage())
	}
}

func TestColdStart_cc_Map(t *testing.T) {
	t.Logf("Initializing %d instances...", numMaps)

	// create array of 1 million map instance pointers
	maps := make([]*cc.Map[int, int], numMaps)
	for i := 0; i < numMaps; i++ {
		maps[i] = cc.NewMap[int, int]()
	}

	runtime.GC()
	runtime.GC()

	t.Logf("Starting formal test of %d Store operations...", testOps)
	var wg sync.WaitGroup
	wg.Add(numCPU)

	start := time.Now()

	for range numCPU {
		go func() {
			for range opsPerWorker {
				mapIdx := runtime_cheaprand() & (numMaps - 1)
				key := int(runtime_cheaprand())

				maps[mapIdx].Store(key, key+1)

			}

			wg.Done()
		}()
	}
	wg.Wait()
	elapsed := time.Since(start)
	avgNs := elapsed.Nanoseconds() / testOps
	opsPerSec := float64(testOps) / elapsed.Seconds()

	t.Logf("Store operation results:")
	t.Logf("  Total operations: %d", testOps)
	t.Logf("  Total time: %v", elapsed)
	t.Logf("  Wall time per operation: %d ns/op", avgNs)
	t.Logf("  Throughput: %.0f ops/sec", opsPerSec)
	t.Logf("  Memory usage: %d MiB", getMemUsage())

	t.Logf("Starting formal test of %d Load operations...", testOps)

	// Load test
	{
		time.Sleep(2 * time.Second)
		runtime.GC()
		runtime.GC()

		var wg sync.WaitGroup
		wg.Add(numCPU)

		start = time.Now()
		for range numCPU {
			go func() {
				for i := 0; i < opsPerWorker; i++ {
					mapIdx := runtime_cheaprand() & (numMaps - 1)
					key := int(runtime_cheaprand())
					_, _ = maps[mapIdx].Load(key)
				}

				wg.Done()
			}()
		}
		wg.Wait()
		elapsed := time.Since(start)
		avgNs := elapsed.Nanoseconds() / testOps
		opsPerSec := float64(testOps) / elapsed.Seconds()

		t.Logf("Load operation results:")
		t.Logf("  Total operations: %d", testOps)
		t.Logf("  Total time: %v", elapsed)
		t.Logf("  Wall time per operation: %d ns/op", avgNs)
		t.Logf("  Throughput: %.0f ops/sec", opsPerSec)
		t.Logf("  Memory usage: %d MiB", getMemUsage())
	}
}

func TestColdStart_cc_FunnelMap(t *testing.T) {
	t.Logf("Initializing %d instances...", numMaps)

	// create array of 1 million map instance pointers
	maps := make([]*cc.FunnelMap[int, int], numMaps)
	for i := 0; i < numMaps; i++ {
		maps[i] = cc.NewFunnelMap[int, int]()
	}

	runtime.GC()
	runtime.GC()

	t.Logf("Starting formal test of %d Store operations...", testOps)
	var wg sync.WaitGroup
	wg.Add(numCPU)

	start := time.Now()

	for range numCPU {
		go func() {
			for range opsPerWorker {
				mapIdx := runtime_cheaprand() & (numMaps - 1)
				key := int(runtime_cheaprand())

				maps[mapIdx].Store(key, key+1)

			}

			wg.Done()
		}()
	}
	wg.Wait()
	elapsed := time.Since(start)
	avgNs := elapsed.Nanoseconds() / testOps
	opsPerSec := float64(testOps) / elapsed.Seconds()

	t.Logf("Store operation results:")
	t.Logf("  Total operations: %d", testOps)
	t.Logf("  Total time: %v", elapsed)
	t.Logf("  Wall time per operation: %d ns/op", avgNs)
	t.Logf("  Throughput: %.0f ops/sec", opsPerSec)
	t.Logf("  Memory usage: %d MiB", getMemUsage())

	t.Logf("Starting formal test of %d Load operations...", testOps)

	// Load test
	{
		time.Sleep(2 * time.Second)
		runtime.GC()
		runtime.GC()

		var wg sync.WaitGroup
		wg.Add(numCPU)

		start = time.Now()
		for range numCPU {
			go func() {
				for i := 0; i < opsPerWorker; i++ {
					mapIdx := runtime_cheaprand() & (numMaps - 1)
					key := int(runtime_cheaprand())
					_, _ = maps[mapIdx].Load(key)
				}

				wg.Done()
			}()
		}
		wg.Wait()
		elapsed := time.Since(start)
		avgNs := elapsed.Nanoseconds() / testOps
		opsPerSec := float64(testOps) / elapsed.Seconds()

		t.Logf("Load operation results:")
		t.Logf("  Total operations: %d", testOps)
		t.Logf("  Total time: %v", elapsed)
		t.Logf("  Wall time per operation: %d ns/op", avgNs)
		t.Logf("  Throughput: %.0f ops/sec", opsPerSec)
		t.Logf("  Memory usage: %d MiB", getMemUsage())
	}
}

func TestColdStart_RWLockShardedMap(t *testing.T) {
	t.Logf("Initializing %d instances...", numMaps)

	// create array of 1 million map instance pointers
	maps := make([]*RWLockShardedMap[int, int], numMaps)
	for i := 0; i < numMaps; i++ {
		maps[i] = NewRWLockShardedMap[int, int](256)
	}

	runtime.GC()
	runtime.GC()

	t.Logf("Starting formal test of %d Store operations...", testOps)
	var wg sync.WaitGroup
	wg.Add(numCPU)

	start := time.Now()

	for range numCPU {
		go func() {
			for range opsPerWorker {
				mapIdx := runtime_cheaprand() & (numMaps - 1)
				key := int(runtime_cheaprand())

				maps[mapIdx].Store(key, key+1)

			}

			wg.Done()
		}()
	}
	wg.Wait()
	elapsed := time.Since(start)
	avgNs := elapsed.Nanoseconds() / testOps
	opsPerSec := float64(testOps) / elapsed.Seconds()

	t.Logf("Store operation results:")
	t.Logf("  Total operations: %d", testOps)
	t.Logf("  Total time: %v", elapsed)
	t.Logf("  Wall time per operation: %d ns/op", avgNs)
	t.Logf("  Throughput: %.0f ops/sec", opsPerSec)
	t.Logf("  Memory usage: %d MiB", getMemUsage())

	t.Logf("Starting formal test of %d Load operations...", testOps)

	// Load test
	{
		time.Sleep(2 * time.Second)
		runtime.GC()
		runtime.GC()

		var wg sync.WaitGroup
		wg.Add(numCPU)

		start = time.Now()
		for range numCPU {
			go func() {
				for i := 0; i < opsPerWorker; i++ {
					mapIdx := runtime_cheaprand() & (numMaps - 1)
					key := int(runtime_cheaprand())
					_, _ = maps[mapIdx].Load(key)
				}

				wg.Done()
			}()
		}
		wg.Wait()
		elapsed := time.Since(start)
		avgNs := elapsed.Nanoseconds() / testOps
		opsPerSec := float64(testOps) / elapsed.Seconds()

		t.Logf("Load operation results:")
		t.Logf("  Total operations: %d", testOps)
		t.Logf("  Total time: %v", elapsed)
		t.Logf("  Wall time per operation: %d ns/op", avgNs)
		t.Logf("  Throughput: %.0f ops/sec", opsPerSec)
		t.Logf("  Memory usage: %d MiB", getMemUsage())
	}
}

func TestColdStart_xsync_Map(t *testing.T) {
	t.Logf("Initializing %d instances...", numMaps)

	// create array of 1 million map instance pointers
	maps := make([]*xsync.Map[int, int], numMaps)
	for i := 0; i < numMaps; i++ {
		maps[i] = xsync.NewMap[int, int]()
	}

	runtime.GC()
	runtime.GC()

	t.Logf("Starting formal test of %d Store operations...", testOps)
	var wg sync.WaitGroup
	wg.Add(numCPU)

	start := time.Now()

	for range numCPU {
		go func() {
			for range opsPerWorker {
				mapIdx := runtime_cheaprand() & (numMaps - 1)
				key := int(runtime_cheaprand())

				maps[mapIdx].Store(key, key+1)

			}

			wg.Done()
		}()
	}
	wg.Wait()
	elapsed := time.Since(start)
	avgNs := elapsed.Nanoseconds() / testOps
	opsPerSec := float64(testOps) / elapsed.Seconds()

	t.Logf("Store operation results:")
	t.Logf("  Total operations: %d", testOps)
	t.Logf("  Total time: %v", elapsed)
	t.Logf("  Wall time per operation: %d ns/op", avgNs)
	t.Logf("  Throughput: %.0f ops/sec", opsPerSec)
	t.Logf("  Memory usage: %d MiB", getMemUsage())

	t.Logf("Starting formal test of %d Load operations...", testOps)

	// Load test
	{
		time.Sleep(2 * time.Second)
		runtime.GC()
		runtime.GC()

		var wg sync.WaitGroup
		wg.Add(numCPU)

		start = time.Now()
		for range numCPU {
			go func() {
				for i := 0; i < opsPerWorker; i++ {
					mapIdx := runtime_cheaprand() & (numMaps - 1)
					key := int(runtime_cheaprand())
					_, _ = maps[mapIdx].Load(key)
				}

				wg.Done()
			}()
		}
		wg.Wait()
		elapsed := time.Since(start)
		avgNs := elapsed.Nanoseconds() / testOps
		opsPerSec := float64(testOps) / elapsed.Seconds()

		t.Logf("Load operation results:")
		t.Logf("  Total operations: %d", testOps)
		t.Logf("  Total time: %v", elapsed)
		t.Logf("  Wall time per operation: %d ns/op", avgNs)
		t.Logf("  Throughput: %.0f ops/sec", opsPerSec)
		t.Logf("  Memory usage: %d MiB", getMemUsage())
	}
}

func TestColdStart_sync_Map(t *testing.T) {
	t.Logf("Initializing %d instances...", numMaps)

	// create array of 1 million map instance pointers
	maps := make([]*sync.Map, numMaps)
	for i := 0; i < numMaps; i++ {
		maps[i] = &sync.Map{}
	}

	runtime.GC()
	runtime.GC()

	t.Logf("Starting formal test of %d Store operations...", testOps)
	var wg sync.WaitGroup
	wg.Add(numCPU)

	start := time.Now()

	for range numCPU {
		go func() {
			for range opsPerWorker {
				mapIdx := runtime_cheaprand() & (numMaps - 1)
				key := int(runtime_cheaprand())

				maps[mapIdx].Store(key, key+1)

			}

			wg.Done()
		}()
	}
	wg.Wait()
	elapsed := time.Since(start)
	avgNs := elapsed.Nanoseconds() / testOps
	opsPerSec := float64(testOps) / elapsed.Seconds()

	t.Logf("Store operation results:")
	t.Logf("  Total operations: %d", testOps)
	t.Logf("  Total time: %v", elapsed)
	t.Logf("  Wall time per operation: %d ns/op", avgNs)
	t.Logf("  Throughput: %.0f ops/sec", opsPerSec)
	t.Logf("  Memory usage: %d MiB", getMemUsage())

	t.Logf("Starting formal test of %d Load operations...", testOps)

	// Load test
	{
		time.Sleep(2 * time.Second)
		runtime.GC()
		runtime.GC()

		var wg sync.WaitGroup
		wg.Add(numCPU)

		start = time.Now()
		for range numCPU {
			go func() {
				for range opsPerWorker {
					mapIdx := runtime_cheaprand() & (numMaps - 1)
					key := int(runtime_cheaprand())
					_, _ = maps[mapIdx].Load(key)
				}

				wg.Done()
			}()
		}
		wg.Wait()
		elapsed := time.Since(start)
		avgNs := elapsed.Nanoseconds() / testOps
		opsPerSec := float64(testOps) / elapsed.Seconds()

		t.Logf("Load operation results:")
		t.Logf("  Total operations: %d", testOps)
		t.Logf("  Total time: %v", elapsed)
		t.Logf("  Wall time per operation: %d ns/op", avgNs)
		t.Logf("  Throughput: %.0f ops/sec", opsPerSec)
		t.Logf("  Memory usage: %d MiB", getMemUsage())
	}
}

func TestColdStart_zhangyunhao116_skipmap(t *testing.T) {
	t.Logf("Initializing %d instances...", numMaps)

	// create array of 1 million map instance pointers
	maps := make([]*skipmap.OrderedMap[int, int], numMaps)
	for i := 0; i < numMaps; i++ {
		maps[i] = skipmap.New[int, int]()
	}

	runtime.GC()
	runtime.GC()

	t.Logf("Starting formal test of %d Store operations...", testOps)
	var wg sync.WaitGroup
	wg.Add(numCPU)

	start := time.Now()

	for range numCPU {
		go func() {
			for range opsPerWorker {
				mapIdx := runtime_cheaprand() & (numMaps - 1)
				key := int(runtime_cheaprand())

				maps[mapIdx].Store(key, key+1)

			}

			wg.Done()
		}()
	}
	wg.Wait()
	elapsed := time.Since(start)
	avgNs := elapsed.Nanoseconds() / testOps
	opsPerSec := float64(testOps) / elapsed.Seconds()

	t.Logf("Store operation results:")
	t.Logf("  Total operations: %d", testOps)
	t.Logf("  Total time: %v", elapsed)
	t.Logf("  Wall time per operation: %d ns/op", avgNs)
	t.Logf("  Throughput: %.0f ops/sec", opsPerSec)
	t.Logf("  Memory usage: %d MiB", getMemUsage())

	t.Logf("Starting formal test of %d Load operations...", testOps)

	// Load test
	{
		time.Sleep(2 * time.Second)
		runtime.GC()
		runtime.GC()

		var wg sync.WaitGroup
		wg.Add(numCPU)

		start = time.Now()
		for range numCPU {
			go func() {
				for i := 0; i < opsPerWorker; i++ {
					mapIdx := runtime_cheaprand() & (numMaps - 1)
					key := int(runtime_cheaprand())
					_, _ = maps[mapIdx].Load(key)
				}

				wg.Done()
			}()
		}
		wg.Wait()
		elapsed := time.Since(start)
		avgNs := elapsed.Nanoseconds() / testOps
		opsPerSec := float64(testOps) / elapsed.Seconds()

		t.Logf("Load operation results:")
		t.Logf("  Total operations: %d", testOps)
		t.Logf("  Total time: %v", elapsed)
		t.Logf("  Wall time per operation: %d ns/op", avgNs)
		t.Logf("  Throughput: %.0f ops/sec", opsPerSec)
		t.Logf("  Memory usage: %d MiB", getMemUsage())
	}
}

func TestColdStart_alphadose(t *testing.T) {
	t.Logf("Initializing %d instances...", numMaps)

	// create array of 1 million map instance pointers
	maps := make([]*haxmap.Map[int, int], numMaps)
	for i := range numMaps {
		maps[i] = haxmap.New[int, int]()
	}

	runtime.GC()
	runtime.GC()

	t.Logf("Starting formal test of %d Set operations...", testOps)
	var wg sync.WaitGroup
	wg.Add(numCPU)

	start := time.Now()

	for range numCPU {
		go func() {
			for range opsPerWorker {
				mapIdx := runtime_cheaprand() & (numMaps - 1)
				key := int(runtime_cheaprand())

				maps[mapIdx].Set(key, key+1)

			}

			wg.Done()
		}()
	}
	wg.Wait()
	elapsed := time.Since(start)
	avgNs := elapsed.Nanoseconds() / testOps
	opsPerSec := float64(testOps) / elapsed.Seconds()

	t.Logf("Set operation results:")
	t.Logf("  Total operations: %d", testOps)
	t.Logf("  Total time: %v", elapsed)
	t.Logf("  Wall time per operation: %d ns/op", avgNs)
	t.Logf("  Throughput: %.0f ops/sec", opsPerSec)
	t.Logf("  Memory usage: %d MiB", getMemUsage())

	t.Logf("Starting formal test of %d Load operations...", testOps)

	// Load test
	{
		time.Sleep(2 * time.Second)
		runtime.GC()
		runtime.GC()

		var wg sync.WaitGroup
		wg.Add(numCPU)

		start = time.Now()
		for range numCPU {
			go func() {
				for i := 0; i < opsPerWorker; i++ {
					mapIdx := runtime_cheaprand() & (numMaps - 1)
					key := int(runtime_cheaprand())
					_, _ = maps[mapIdx].Get(key)
				}

				wg.Done()
			}()
		}
		wg.Wait()
		elapsed := time.Since(start)
		avgNs := elapsed.Nanoseconds() / testOps
		opsPerSec := float64(testOps) / elapsed.Seconds()

		t.Logf("Load operation results:")
		t.Logf("  Total operations: %d", testOps)
		t.Logf("  Total time: %v", elapsed)
		t.Logf("  Wall time per operation: %d ns/op", avgNs)
		t.Logf("  Throughput: %.0f ops/sec", opsPerSec)
		t.Logf("  Memory usage: %d MiB", getMemUsage())
	}
}
