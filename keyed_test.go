package ctxlock_test

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tai-kun/ctxlock"
)

func TestKeyed_ZeroValueAndPerKeyExclusion(t *testing.T) {
	// Arrange
	var k ctxlock.Keyed[string]
	const workers = 16
	const iterations = 20
	keys := []string{"a", "b", "c", "d"}
	counters := make([]int, len(keys))
	activePerKey := make([]atomic.Int64, len(keys))
	var wg sync.WaitGroup

	// Act
	for idx, key := range keys {
		for range workers {
			wg.Add(1)
			go func(idx int, key string) {
				defer wg.Done()
				for range iterations {
					_, h, err := k.Lock(context.Background(), key)
					if err != nil {
						t.Errorf("Lock(%q) failed: %v", key, err)
						return
					}
					if cur := activePerKey[idx].Add(1); cur != 1 {
						t.Errorf("concurrent writers for key %q: %d", key, cur)
					}
					counters[idx]++
					activePerKey[idx].Add(-1)
					h.ReleaseOnce()
				}
			}(idx, key)
		}
	}
	wg.Wait()

	// Assert
	for idx, key := range keys {
		if got, want := counters[idx], workers*iterations; got != want {
			t.Fatalf("counters[%q] = %d, want %d", key, got, want)
		}
	}
}

func TestKeyed_SharedRLockParallel(t *testing.T) {
	// Arrange
	var k ctxlock.Keyed[string]
	const readers = 8
	allInside := make(chan struct{})
	var inside atomic.Int64
	var wg sync.WaitGroup

	// Act
	for range readers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, h, err := k.RLock(context.Background(), "shared")
			if err != nil {
				t.Errorf("RLock failed: %v", err)
				return
			}
			defer h.ReleaseOnce()
			if inside.Add(1) == readers {
				close(allInside)
			}
			select {
			case <-allInside:
			case <-time.After(2 * time.Second):
				t.Error("readers did not enter concurrently")
			}
		}()
	}
	wg.Wait()

	// Assert
	if got := inside.Load(); got != readers {
		t.Fatalf("inside = %d, want %d", got, readers)
	}
}

func TestKeyed_GlobalLockAndRLockAll(t *testing.T) {
	t.Run("LockAll excludes local RLock, Lock, and RLockAll", func(t *testing.T) {
		// Arrange
		var k ctxlock.Keyed[string]
		_, globalH, err := k.LockAll(context.Background())
		if err != nil {
			t.Fatalf("LockAll failed: %v", err)
		}

		var localRDone, localWDone, globalRDone atomic.Bool
		var wg sync.WaitGroup
		wg.Add(3)
		go func() {
			defer wg.Done()
			_, h, lockErr := k.RLock(context.Background(), "a")
			if lockErr != nil {
				t.Errorf("RLock failed: %v", lockErr)
				return
			}
			localRDone.Store(true)
			h.ReleaseOnce()
		}()
		go func() {
			defer wg.Done()
			_, h, lockErr := k.Lock(context.Background(), "b")
			if lockErr != nil {
				t.Errorf("Lock failed: %v", lockErr)
				return
			}
			localWDone.Store(true)
			h.ReleaseOnce()
		}()
		go func() {
			defer wg.Done()
			_, h, lockErr := k.RLockAll(context.Background())
			if lockErr != nil {
				t.Errorf("RLockAll failed: %v", lockErr)
				return
			}
			globalRDone.Store(true)
			h.ReleaseOnce()
		}()

		time.Sleep(10 * time.Millisecond)

		// Assert
		if localRDone.Load() || localWDone.Load() || globalRDone.Load() {
			t.Fatalf("waiters bypassed LockAll: localR=%v localW=%v globalR=%v",
				localRDone.Load(), localWDone.Load(), globalRDone.Load())
		}

		// Act
		globalH.ReleaseOnce()
		wg.Wait()

		// Assert
		if !localRDone.Load() || !localWDone.Load() || !globalRDone.Load() {
			t.Fatal("waiters did not complete after LockAll release")
		}
	})

	t.Run("RLockAll runs concurrently with multiple RLockAll and local RLock", func(t *testing.T) {
		// Arrange
		var k ctxlock.Keyed[string]
		const count = 4
		allInside := make(chan struct{})
		var inside atomic.Int64
		var wg sync.WaitGroup

		// Act
		for i := range count {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				var (
					h   *ctxlock.Handle
					err error
				)
				if idx%2 == 0 {
					_, h, err = k.RLockAll(context.Background())
				} else {
					_, h, err = k.RLock(context.Background(), fmt.Sprintf("k-%d", idx))
				}
				if err != nil {
					t.Errorf("read lock %d failed: %v", idx, err)
					return
				}
				defer h.ReleaseOnce()
				if inside.Add(1) == count {
					close(allInside)
				}
				select {
				case <-allInside:
				case <-time.After(2 * time.Second):
					t.Error("RLockAll and local RLock did not run concurrently")
				}
			}(i)
		}
		wg.Wait()
	})
}

func TestKeyed_OvertakingInvariants(t *testing.T) {
	t.Run("non-conflicting key R/W overtakes blocked local W", func(t *testing.T) {
		// Arrange
		var k ctxlock.Keyed[string]
		_, holderA, err := k.Lock(context.Background(), "a")
		if err != nil {
			t.Fatalf("Lock(a) failed: %v", err)
		}
		defer holderA.ReleaseOnce()

		enteredWaiterA := make(chan struct{})
		waiterADone := make(chan struct{})
		go func() {
			defer close(waiterADone)
			close(enteredWaiterA)
			_, h, lockErr := k.Lock(context.Background(), "a")
			if lockErr != nil {
				t.Errorf("waiter Lock(a) failed: %v", lockErr)
				return
			}
			h.ReleaseOnce()
		}()
		<-enteredWaiterA
		time.Sleep(5 * time.Millisecond)

		// Act
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_, hBW, errW := k.Lock(ctx, "b")
		if errW != nil {
			t.Fatalf("Lock(b) failed to overtake blocked Lock(a): %v", errW)
		}
		hBW.ReleaseOnce()

		_, hBR, errR := k.RLock(ctx, "b")
		if errR != nil {
			t.Fatalf("RLock(b) failed to overtake blocked Lock(a): %v", errR)
		}
		hBR.ReleaseOnce()

		// Assert
		holderA.ReleaseOnce()
		select {
		case <-waiterADone:
		case <-time.After(2 * time.Second):
			t.Fatal("waiter Lock(a) did not finish after holderA release")
		}
	})

	t.Run("blocked global W prohibits subsequent local and global R/W from overtaking", func(t *testing.T) {
		// Arrange
		var k ctxlock.Keyed[string]
		_, holderA, err := k.RLock(context.Background(), "a")
		if err != nil {
			t.Fatalf("RLock(a) failed: %v", err)
		}

		enteredGW := make(chan struct{})
		gwAcquired := make(chan *ctxlock.Handle, 1)
		go func() {
			close(enteredGW)
			_, h, lockErr := k.LockAll(context.Background())
			if lockErr != nil {
				t.Errorf("LockAll failed: %v", lockErr)
				return
			}
			gwAcquired <- h
		}()
		<-enteredGW
		time.Sleep(5 * time.Millisecond)

		localRctx, localRCancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
		defer localRCancel()
		localWctx, localWCancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
		defer localWCancel()
		globalRctx, globalRCancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
		defer globalRCancel()

		// Act & Assert
		if _, _, err := k.RLock(localRctx, "b"); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("local RLock(b) overtook blocked LockAll: err=%v", err)
		}
		if _, _, err := k.Lock(localWctx, "b"); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("local Lock(b) overtook blocked LockAll: err=%v", err)
		}
		if _, _, err := k.RLockAll(globalRctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("RLockAll overtook blocked LockAll: err=%v", err)
		}

		holderA.ReleaseOnce()
		select {
		case h := <-gwAcquired:
			h.ReleaseOnce()
		case <-time.After(2 * time.Second):
			t.Fatal("LockAll was not acquired after holderA release")
		}
	})

	t.Run("canceling head global W wakes all blocked subsequent waiters", func(t *testing.T) {
		// Arrange
		var k ctxlock.Keyed[string]
		_, holderA, err := k.RLock(context.Background(), "a")
		if err != nil {
			t.Fatalf("RLock(a) failed: %v", err)
		}
		defer holderA.ReleaseOnce()

		gwCtx, gwCancel := context.WithCancel(context.Background())
		gwErrCh := make(chan error, 1)
		enteredGW := make(chan struct{})
		go func() {
			close(enteredGW)
			_, _, lockErr := k.LockAll(gwCtx)
			gwErrCh <- lockErr
		}()
		<-enteredGW
		time.Sleep(5 * time.Millisecond)

		woke := make(chan string, 3)
		spawn := func(label string, fn func() (*ctxlock.Handle, error)) {
			entered := make(chan struct{})
			go func() {
				close(entered)
				h, lockErr := fn()
				if lockErr != nil {
					t.Errorf("%s failed: %v", label, lockErr)
					return
				}
				h.ReleaseOnce()
				woke <- label
			}()
			<-entered
			time.Sleep(5 * time.Millisecond)
		}

		spawn("RLock(b)", func() (*ctxlock.Handle, error) {
			_, h, e := k.RLock(context.Background(), "b")
			return h, e
		})
		spawn("Lock(c)", func() (*ctxlock.Handle, error) {
			_, h, e := k.Lock(context.Background(), "c")
			return h, e
		})
		spawn("RLockAll", func() (*ctxlock.Handle, error) {
			_, h, e := k.RLockAll(context.Background())
			return h, e
		})

		// Act
		gwCancel()

		// Assert
		if gwErr := <-gwErrCh; !errors.Is(gwErr, context.Canceled) {
			t.Fatalf("LockAll err = %v, want context.Canceled", gwErr)
		}
		got := make(map[string]bool, 3)
		for range 3 {
			select {
			case label := <-woke:
				got[label] = true
			case <-time.After(2 * time.Second):
				t.Fatalf("not all waiters woke after global W cancel; got=%v", got)
			}
		}
	})
}

func TestKeyed_ReentrancyMatrix(t *testing.T) {
	type op func(k *ctxlock.Keyed[string], ctx context.Context) (context.Context, *ctxlock.Handle, error)

	lockKey := func(key string) op {
		return func(k *ctxlock.Keyed[string], ctx context.Context) (context.Context, *ctxlock.Handle, error) {
			return k.Lock(ctx, key)
		}
	}
	rlockKey := func(key string) op {
		return func(k *ctxlock.Keyed[string], ctx context.Context) (context.Context, *ctxlock.Handle, error) {
			return k.RLock(ctx, key)
		}
	}
	lockAll := func(k *ctxlock.Keyed[string], ctx context.Context) (context.Context, *ctxlock.Handle, error) {
		return k.LockAll(ctx)
	}
	rlockAll := func(k *ctxlock.Keyed[string], ctx context.Context) (context.Context, *ctxlock.Handle, error) {
		return k.RLockAll(ctx)
	}

	tests := []struct {
		name    string
		first   op
		second  op
		wantErr error
	}{
		{name: "same key W->W", first: lockKey("a"), second: lockKey("a"), wantErr: ctxlock.ErrReentrantLock},
		{name: "same key W->R", first: lockKey("a"), second: rlockKey("a"), wantErr: ctxlock.ErrReentrantLock},
		{name: "same key R->W", first: rlockKey("a"), second: lockKey("a"), wantErr: ctxlock.ErrReentrantLock},
		{name: "same key R->R allowed", first: rlockKey("a"), second: rlockKey("a"), wantErr: nil},
		{name: "different key W->W allowed", first: lockKey("a"), second: lockKey("b"), wantErr: nil},
		{name: "different key W->R allowed", first: lockKey("a"), second: rlockKey("b"), wantErr: nil},
		{name: "LockAll->Lock", first: lockAll, second: lockKey("a"), wantErr: ctxlock.ErrReentrantLock},
		{name: "LockAll->RLock", first: lockAll, second: rlockKey("a"), wantErr: ctxlock.ErrReentrantLock},
		{name: "LockAll->LockAll", first: lockAll, second: lockAll, wantErr: ctxlock.ErrReentrantLock},
		{name: "LockAll->RLockAll", first: lockAll, second: rlockAll, wantErr: ctxlock.ErrReentrantLock},
		{name: "Lock->LockAll", first: lockKey("a"), second: lockAll, wantErr: ctxlock.ErrReentrantLock},
		{name: "Lock->RLockAll", first: lockKey("a"), second: rlockAll, wantErr: ctxlock.ErrReentrantLock},
		{name: "RLock->LockAll", first: rlockKey("a"), second: lockAll, wantErr: ctxlock.ErrReentrantLock},
		{name: "RLock->RLockAll allowed", first: rlockKey("a"), second: rlockAll, wantErr: nil},
		{name: "RLockAll->RLock allowed", first: rlockAll, second: rlockKey("a"), wantErr: nil},
		{name: "RLockAll->RLockAll allowed", first: rlockAll, second: rlockAll, wantErr: nil},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			// Arrange
			var k ctxlock.Keyed[string]
			ctx1, h1, err := tc.first(&k, context.Background())
			if err != nil {
				t.Fatalf("first acquire failed: %v", err)
			}

			// Act
			_, h2, err2 := tc.second(&k, ctx1)

			// Assert
			if !errors.Is(err2, tc.wantErr) {
				t.Fatalf("second acquire err = %v, want %v", err2, tc.wantErr)
			}
			if tc.wantErr == nil {
				h2.ReleaseOnce()
			}

			// Act: after release, ctx1 must allow reacquiring via second op.
			h1.ReleaseOnce()
			_, h3, err3 := tc.second(&k, ctx1)
			if err3 != nil {
				t.Fatalf("reacquire after release failed: %v", err3)
			}
			h3.ReleaseOnce()
		})
	}
}

func TestKeyed_WithLockAndWithRLockPanicRelease(t *testing.T) {
	t.Run("WithLock releases on panic", func(t *testing.T) {
		// Arrange
		var k ctxlock.Keyed[string]
		var recovered any

		// Act
		func() {
			defer func() { recovered = recover() }()
			_ = k.WithLock(context.Background(), "k1", func(context.Context) error {
				panic("keyed write panic")
			})
		}()

		// Assert
		if recovered != "keyed write panic" {
			t.Fatalf("recovered = %v, want %q", recovered, "keyed write panic")
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := k.WithLock(ctx, "k1", func(context.Context) error { return nil }); err != nil {
			t.Fatalf("key remained locked after WithLock panic: %v", err)
		}
	})

	t.Run("WithRLock releases on panic", func(t *testing.T) {
		// Arrange
		var k ctxlock.Keyed[string]
		var recovered any

		// Act
		func() {
			defer func() { recovered = recover() }()
			_ = k.WithRLock(context.Background(), "k1", func(context.Context) error {
				panic("keyed read panic")
			})
		}()

		// Assert
		if recovered != "keyed read panic" {
			t.Fatalf("recovered = %v, want %q", recovered, "keyed read panic")
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := k.WithLock(ctx, "k1", func(context.Context) error { return nil }); err != nil {
			t.Fatalf("key remained read-locked after WithRLock panic: %v", err)
		}
	})
}

func TestKeyed_HighContentionManyKeysAndNoGoroutineLeak(t *testing.T) {
	// Arrange
	runtime.GC()
	baseline := runtime.NumGoroutine()
	var k ctxlock.Keyed[int]
	const workers = 32
	const opsPerWorker = 100
	var wg sync.WaitGroup

	// Act
	for w := range workers {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := range opsPerWorker {
				key := (id*31 + i*17) % 1000
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				switch (id + i) % 10 {
				case 0:
					_, h, err := k.LockAll(ctx)
					if err == nil {
						h.ReleaseOnce()
					}
				case 1:
					_, h, err := k.RLockAll(ctx)
					if err == nil {
						h.ReleaseOnce()
					}
				case 2, 3, 4:
					_, h, err := k.RLock(ctx, key)
					if err == nil {
						h.ReleaseOnce()
					}
				default:
					_, h, err := k.Lock(ctx, key)
					if err == nil {
						h.ReleaseOnce()
					}
				}
				cancel()
			}
		}(w)
	}
	wg.Wait()

	// Assert
	_, globalH, err := k.LockAll(context.Background())
	if err != nil {
		t.Fatalf("final LockAll failed: %v", err)
	}
	globalH.ReleaseOnce()

	deadline := time.Now().Add(2 * time.Second)
	for runtime.NumGoroutine() > baseline && time.Now().Before(deadline) {
		runtime.Gosched()
	}
	if got := runtime.NumGoroutine(); got > baseline {
		t.Fatalf("goroutine leak detected: got %d, baseline %d", got, baseline)
	}
}
