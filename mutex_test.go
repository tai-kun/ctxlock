package ctxlock_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tai-kun/ctxlock"
)

func TestMutex_ZeroValueAndMutualExclusion(t *testing.T) {
	// Arrange
	var mu ctxlock.Mutex
	const workers = 32
	const iterations = 25
	var active atomic.Int64
	var maxActive atomic.Int64
	var counter int
	var wg sync.WaitGroup

	// Act
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range iterations {
				_, handle, err := mu.Lock(context.Background())
				if err != nil {
					t.Errorf("unexpected Lock error: %v", err)
					return
				}
				cur := active.Add(1)
				for {
					prev := maxActive.Load()
					if cur <= prev || maxActive.CompareAndSwap(prev, cur) {
						break
					}
				}
				counter++
				active.Add(-1)
				if err := handle.Release(); err != nil {
					t.Errorf("unexpected Release error: %v", err)
					return
				}
			}
		}()
	}
	wg.Wait()

	// Assert
	if got, want := counter, workers*iterations; got != want {
		t.Fatalf("counter = %d, want %d", got, want)
	}
	if got := maxActive.Load(); got != 1 {
		t.Fatalf("max concurrent holders = %d, want 1", got)
	}
}

func TestMutex_FIFOOrder(t *testing.T) {
	// Arrange
	var mu ctxlock.Mutex
	_, holder, err := mu.Lock(context.Background())
	if err != nil {
		t.Fatalf("initial Lock failed: %v", err)
	}

	const waiters = 8
	orderCh := make(chan int, waiters)
	var wg sync.WaitGroup

	// Act
	for i := range waiters {
		entered := make(chan struct{})
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			close(entered)
			_, h, lockErr := mu.Lock(context.Background())
			if lockErr != nil {
				t.Errorf("waiter %d Lock failed: %v", id, lockErr)
				return
			}
			orderCh <- id
			h.ReleaseOnce()
		}(i)
		<-entered
		// Black-box API exposes no queue-depth hook; yield briefly so each waiter enqueues in index order.
		time.Sleep(5 * time.Millisecond)
	}

	if err := holder.Release(); err != nil {
		t.Fatalf("holder Release failed: %v", err)
	}
	wg.Wait()
	close(orderCh)

	// Assert
	var got []int
	for id := range orderCh {
		got = append(got, id)
	}
	if len(got) != waiters {
		t.Fatalf("got %d acquisitions, want %d", len(got), waiters)
	}
	for i, id := range got {
		if id != i {
			t.Fatalf("FIFO order violated: got %v", got)
		}
	}
}

func TestMutex_NilContext(t *testing.T) {
	// Arrange
	var mu ctxlock.Mutex
	var nilCtx context.Context

	// Act
	lockCtx, handle, err := mu.Lock(nilCtx)

	// Assert
	if err != nil {
		t.Fatalf("Lock(nil) failed: %v", err)
	}
	if lockCtx == nil || handle == nil {
		t.Fatalf("Lock(nil) returned nil ctx=%v or handle=%v", lockCtx, handle)
	}
	if err := handle.Release(); err != nil {
		t.Fatalf("Release failed: %v", err)
	}

	// Act
	_, tryHandle, ok := mu.TryLock(nilCtx)

	// Assert
	if !ok || tryHandle == nil {
		t.Fatalf("TryLock(nil) = (%v, %v), want non-nil handle and true", tryHandle, ok)
	}
	tryHandle.ReleaseOnce()

	// Act
	called := false
	err = mu.WithLock(nilCtx, func(ctx context.Context) error {
		called = ctx != nil
		return nil
	})

	// Assert
	if err != nil || !called {
		t.Fatalf("WithLock(nil) err=%v called=%v, want nil and true", err, called)
	}
}

func TestMutex_PreCanceledContext(t *testing.T) {
	tests := []struct {
		name    string
		ctxFn   func() context.Context
		wantErr error
		hold    bool
	}{
		{
			name: "canceled while unlocked",
			ctxFn: func() context.Context {
				ctx, cancel := context.WithCancel(context.Background())
				cancel()
				return ctx
			},
			wantErr: context.Canceled,
			hold:    false,
		},
		{
			name: "deadline exceeded while unlocked",
			ctxFn: func() context.Context {
				ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
				defer cancel()
				return ctx
			},
			wantErr: context.DeadlineExceeded,
			hold:    false,
		},
		{
			name: "canceled while locked",
			ctxFn: func() context.Context {
				ctx, cancel := context.WithCancel(context.Background())
				cancel()
				return ctx
			},
			wantErr: context.Canceled,
			hold:    true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			// Arrange
			var mu ctxlock.Mutex
			var holder *ctxlock.Handle
			if tc.hold {
				var err error
				_, holder, err = mu.Lock(context.Background())
				if err != nil {
					t.Fatalf("holder Lock failed: %v", err)
				}
				defer holder.ReleaseOnce()
			}
			ctx := tc.ctxFn()

			// Act
			lockCtx, handle, err := mu.Lock(ctx)

			// Assert
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("Lock err = %v, want %v", err, tc.wantErr)
			}
			if lockCtx != nil || handle != nil {
				t.Fatalf("expected nil ctx and handle on error, got (%v, %v)", lockCtx, handle)
			}
			if !tc.hold {
				_, h, ok := mu.TryLock(context.Background())
				if !ok {
					t.Fatal("mutex should remain unlocked after pre-canceled Lock")
				}
				h.ReleaseOnce()
			}
		})
	}
}

func TestMutex_CancelWhileWaitingRemovesWaiterAndWakesNext(t *testing.T) {
	t.Run("head waiter canceled wakes next", func(t *testing.T) {
		// Arrange
		var mu ctxlock.Mutex
		_, holder, err := mu.Lock(context.Background())
		if err != nil {
			t.Fatalf("holder Lock failed: %v", err)
		}

		ctx1, cancel1 := context.WithCancel(context.Background())
		errCh1 := make(chan error, 1)
		entered1 := make(chan struct{})
		go func() {
			close(entered1)
			_, _, lockErr := mu.Lock(ctx1)
			errCh1 <- lockErr
		}()
		<-entered1
		time.Sleep(5 * time.Millisecond)

		got2 := make(chan *ctxlock.Handle, 1)
		entered2 := make(chan struct{})
		go func() {
			close(entered2)
			_, h, lockErr := mu.Lock(context.Background())
			if lockErr != nil {
				t.Errorf("waiter 2 Lock failed: %v", lockErr)
				return
			}
			got2 <- h
		}()
		<-entered2
		time.Sleep(5 * time.Millisecond)

		// Act
		cancel1()
		err1 := <-errCh1
		if err := holder.Release(); err != nil {
			t.Fatalf("holder Release failed: %v", err)
		}

		// Assert
		if !errors.Is(err1, context.Canceled) {
			t.Fatalf("waiter 1 err = %v, want context.Canceled", err1)
		}
		select {
		case h2 := <-got2:
			h2.ReleaseOnce()
		case <-time.After(2 * time.Second):
			t.Fatal("waiter 2 was not woken after head waiter cancellation (lost wakeup)")
		}
	})

	t.Run("middle waiter canceled preserves queue", func(t *testing.T) {
		// Arrange
		var mu ctxlock.Mutex
		_, holder, err := mu.Lock(context.Background())
		if err != nil {
			t.Fatalf("holder Lock failed: %v", err)
		}

		orderCh := make(chan int, 2)
		var wg sync.WaitGroup

		entered1 := make(chan struct{})
		wg.Add(1)
		go func() {
			defer wg.Done()
			close(entered1)
			_, h, lockErr := mu.Lock(context.Background())
			if lockErr != nil {
				t.Errorf("waiter 1 Lock failed: %v", lockErr)
				return
			}
			orderCh <- 1
			h.ReleaseOnce()
		}()
		<-entered1
		time.Sleep(5 * time.Millisecond)

		ctx2, cancel2 := context.WithCancel(context.Background())
		errCh2 := make(chan error, 1)
		entered2 := make(chan struct{})
		go func() {
			close(entered2)
			_, _, lockErr := mu.Lock(ctx2)
			errCh2 <- lockErr
		}()
		<-entered2
		time.Sleep(5 * time.Millisecond)

		entered3 := make(chan struct{})
		wg.Add(1)
		go func() {
			defer wg.Done()
			close(entered3)
			_, h, lockErr := mu.Lock(context.Background())
			if lockErr != nil {
				t.Errorf("waiter 3 Lock failed: %v", lockErr)
				return
			}
			orderCh <- 3
			h.ReleaseOnce()
		}()
		<-entered3
		time.Sleep(5 * time.Millisecond)

		// Act
		cancel2()
		err2 := <-errCh2
		if err := holder.Release(); err != nil {
			t.Fatalf("holder Release failed: %v", err)
		}
		wg.Wait()
		close(orderCh)

		// Assert
		if !errors.Is(err2, context.Canceled) {
			t.Fatalf("waiter 2 err = %v, want context.Canceled", err2)
		}
		var order []int
		for id := range orderCh {
			order = append(order, id)
		}
		if len(order) != 2 || order[0] != 1 || order[1] != 3 {
			t.Fatalf("order = %v, want [1 3]", order)
		}
	})

	t.Run("timeout while waiting", func(t *testing.T) {
		// Arrange
		var mu ctxlock.Mutex
		_, holder, err := mu.Lock(context.Background())
		if err != nil {
			t.Fatalf("holder Lock failed: %v", err)
		}
		defer holder.ReleaseOnce()

		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancel()

		// Act
		_, h, lockErr := mu.Lock(ctx)

		// Assert
		if !errors.Is(lockErr, context.DeadlineExceeded) {
			t.Fatalf("Lock err = %v, want context.DeadlineExceeded", lockErr)
		}
		if h != nil {
			t.Fatalf("expected nil handle on timeout, got %v", h)
		}
	})
}

func TestMutex_ConcurrentReleaseAndCancelStress(t *testing.T) {
	// Arrange
	var mu ctxlock.Mutex
	const rounds = 200
	const waitersPerRound = 8

	// Act
	for round := range rounds {
		_, holder, err := mu.Lock(context.Background())
		if err != nil {
			t.Fatalf("round %d holder Lock failed: %v", round, err)
		}

		var wg sync.WaitGroup
		start := make(chan struct{})
		cancels := make([]context.CancelFunc, waitersPerRound)

		for i := range waitersPerRound {
			ctx, cancel := context.WithCancel(context.Background())
			cancels[i] = cancel
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				_, h, lockErr := mu.Lock(ctx)
				if lockErr == nil {
					h.ReleaseOnce()
				}
			}()
		}

		close(start)
		go func() {
			for _, cancel := range cancels {
				cancel()
			}
		}()
		holder.ReleaseOnce()
		wg.Wait()

		// Assert
		_, h, ok := mu.TryLock(context.Background())
		if !ok {
			t.Fatalf("round %d: mutex stuck locked after concurrent release/cancel", round)
		}
		h.ReleaseOnce()
	}
}

func TestMutex_CancelAfterAcquireDoesNotAffectHeldLock(t *testing.T) {
	// Arrange
	var mu ctxlock.Mutex
	ctx, cancel := context.WithCancel(context.Background())
	_, handle, err := mu.Lock(ctx)
	if err != nil {
		t.Fatalf("Lock failed: %v", err)
	}

	// Act
	cancel()

	// Assert
	if handle.Released() {
		t.Fatal("handle should still be held after parent ctx cancellation")
	}
	if _, _, ok := mu.TryLock(context.Background()); ok {
		t.Fatal("TryLock must fail while lock is still held after ctx cancel")
	}
	if err := handle.Release(); err != nil {
		t.Fatalf("Release failed: %v", err)
	}
	if !handle.Released() {
		t.Fatal("handle should report Released() == true after Release()")
	}
	_, nextHandle, ok := mu.TryLock(context.Background())
	if !ok {
		t.Fatal("TryLock should succeed after Release()")
	}
	nextHandle.ReleaseOnce()
}

func TestHandle_LifecycleAndEdgeCases(t *testing.T) {
	t.Run("normal release and double release", func(t *testing.T) {
		// Arrange
		var mu ctxlock.Mutex
		_, handle, err := mu.Lock(context.Background())
		if err != nil {
			t.Fatalf("Lock failed: %v", err)
		}

		// Assert
		if handle.Released() {
			t.Fatal("fresh handle must not be released")
		}

		// Act
		err1 := handle.Release()
		err2 := handle.Release()

		// Assert
		if err1 != nil {
			t.Fatalf("first Release err = %v, want nil", err1)
		}
		if !errors.Is(err2, ctxlock.ErrLockReleased) {
			t.Fatalf("second Release err = %v, want ErrLockReleased", err2)
		}
		if !handle.Released() {
			t.Fatal("released handle must report Released() == true")
		}
	})

	t.Run("concurrent double release allows only one success", func(t *testing.T) {
		// Arrange
		var mu ctxlock.Mutex
		_, handle, err := mu.Lock(context.Background())
		if err != nil {
			t.Fatalf("Lock failed: %v", err)
		}
		const callers = 16
		var okCount atomic.Int64
		var releasedCount atomic.Int64
		start := make(chan struct{})
		var wg sync.WaitGroup

		// Act
		for range callers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				switch rErr := handle.Release(); {
				case rErr == nil:
					okCount.Add(1)
				case errors.Is(rErr, ctxlock.ErrLockReleased):
					releasedCount.Add(1)
				default:
					t.Errorf("unexpected Release error: %v", rErr)
				}
			}()
		}
		close(start)
		wg.Wait()

		// Assert
		if got := okCount.Load(); got != 1 {
			t.Fatalf("okCount = %d, want 1", got)
		}
		if got := releasedCount.Load(); got != callers-1 {
			t.Fatalf("releasedCount = %d, want %d", got, callers-1)
		}
	})

	t.Run("nil handle", func(t *testing.T) {
		// Arrange
		var h *ctxlock.Handle

		// Act & Assert
		if !h.Released() {
			t.Fatal("nil Handle should report Released() == true")
		}
		if err := h.Release(); !errors.Is(err, ctxlock.ErrLockReleased) {
			t.Fatalf("nil Handle Release() err = %v, want ErrLockReleased", err)
		}
		h.ReleaseOnce()
	})

	t.Run("zero-value handle", func(t *testing.T) {
		// Arrange
		var h ctxlock.Handle

		// Act & Assert
		if !h.Released() {
			t.Fatal("zero-value Handle should report Released() == true")
		}
		if err := h.Release(); !errors.Is(err, ctxlock.ErrLockReleased) {
			t.Fatalf("zero-value Handle Release() err = %v, want ErrLockReleased", err)
		}
		h.ReleaseOnce()
	})

	t.Run("ReleaseOnce is idempotent", func(t *testing.T) {
		// Arrange
		var mu ctxlock.Mutex
		_, handle, err := mu.Lock(context.Background())
		if err != nil {
			t.Fatalf("Lock failed: %v", err)
		}

		// Act
		handle.ReleaseOnce()
		handle.ReleaseOnce()
		handle.ReleaseOnce()

		// Assert
		if !handle.Released() {
			t.Fatal("handle should be released after ReleaseOnce")
		}
		if err := handle.Release(); !errors.Is(err, ctxlock.ErrLockReleased) {
			t.Fatalf("Release after ReleaseOnce err = %v, want ErrLockReleased", err)
		}
	})
}

func TestMutex_TryLock(t *testing.T) {
	t.Run("acquires when free and fails when held", func(t *testing.T) {
		// Arrange
		var mu ctxlock.Mutex

		// Act
		lockCtx, handle, ok := mu.TryLock(context.Background())

		// Assert
		if !ok || lockCtx == nil || handle == nil {
			t.Fatalf("TryLock when free = (%v, %v, %v), want non-nil and true", lockCtx, handle, ok)
		}

		// Act
		_, h2, ok2 := mu.TryLock(context.Background())

		// Assert
		if ok2 || h2 != nil {
			t.Fatalf("TryLock when held = (%v, %v), want (nil, false)", h2, ok2)
		}

		handle.ReleaseOnce()
	})

	t.Run("fails when context is pre-canceled", func(t *testing.T) {
		// Arrange
		var mu ctxlock.Mutex
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		// Act
		lockCtx, handle, ok := mu.TryLock(ctx)

		// Assert
		if ok || lockCtx != nil || handle != nil {
			t.Fatalf("TryLock with canceled ctx = (%v, %v, %v), want (nil, nil, false)", lockCtx, handle, ok)
		}
	})

	t.Run("fails on reentrant context", func(t *testing.T) {
		// Arrange
		var mu ctxlock.Mutex
		lockCtx, handle, err := mu.Lock(context.Background())
		if err != nil {
			t.Fatalf("Lock failed: %v", err)
		}
		defer handle.ReleaseOnce()

		// Act
		_, h2, ok := mu.TryLock(lockCtx)

		// Assert
		if ok || h2 != nil {
			t.Fatalf("TryLock with held lockCtx = (%v, %v), want (nil, false)", h2, ok)
		}
	})
}

func TestMutex_Reentrancy(t *testing.T) {
	t.Run("reentrant Lock returns ErrReentrantLock without deadlock", func(t *testing.T) {
		// Arrange
		var mu ctxlock.Mutex
		lockCtx, handle, err := mu.Lock(context.Background())
		if err != nil {
			t.Fatalf("Lock failed: %v", err)
		}
		defer handle.ReleaseOnce()

		// Act
		_, h2, reErr := mu.Lock(lockCtx)

		// Assert
		if !errors.Is(reErr, ctxlock.ErrReentrantLock) {
			t.Fatalf("reentrant Lock err = %v, want ErrReentrantLock", reErr)
		}
		if h2 != nil {
			t.Fatalf("expected nil handle on reentrant Lock, got %v", h2)
		}
	})

	t.Run("released lockCtx can be reused to reacquire", func(t *testing.T) {
		// Arrange
		var mu ctxlock.Mutex
		lockCtx, handle, err := mu.Lock(context.Background())
		if err != nil {
			t.Fatalf("initial Lock failed: %v", err)
		}
		if err := handle.Release(); err != nil {
			t.Fatalf("Release failed: %v", err)
		}

		// Act
		_, handle2, err2 := mu.Lock(lockCtx)

		// Assert
		if err2 != nil {
			t.Fatalf("reacquire with released lockCtx failed: %v", err2)
		}
		handle2.ReleaseOnce()
	})

	t.Run("different mutex instances allow nesting", func(t *testing.T) {
		// Arrange
		var mu1, mu2 ctxlock.Mutex
		ctx1, h1, err := mu1.Lock(context.Background())
		if err != nil {
			t.Fatalf("mu1.Lock failed: %v", err)
		}
		defer h1.ReleaseOnce()

		// Act
		ctx2, h2, err := mu2.Lock(ctx1)
		if err != nil {
			t.Fatalf("mu2.Lock nested failed: %v", err)
		}
		defer h2.ReleaseOnce()

		// Assert
		if _, _, reErr := mu1.Lock(ctx2); !errors.Is(reErr, ctxlock.ErrReentrantLock) {
			t.Fatalf("mu1.Lock via ctx2 err = %v, want ErrReentrantLock", reErr)
		}
	})
}

func TestMutex_WithLock(t *testing.T) {
	t.Run("normal execution releases lock", func(t *testing.T) {
		// Arrange
		var mu ctxlock.Mutex

		// Act
		err := mu.WithLock(context.Background(), func(lockCtx context.Context) error {
			if _, _, reErr := mu.Lock(lockCtx); !errors.Is(reErr, ctxlock.ErrReentrantLock) {
				return fmt.Errorf("expected ErrReentrantLock inside WithLock, got %w", reErr)
			}
			return nil
		})

		// Assert
		if err != nil {
			t.Fatalf("WithLock failed: %v", err)
		}
		_, h, ok := mu.TryLock(context.Background())
		if !ok {
			t.Fatal("lock should be released after WithLock returns")
		}
		h.ReleaseOnce()
	})

	t.Run("error returned and lock released", func(t *testing.T) {
		// Arrange
		var mu ctxlock.Mutex
		sentinel := errors.New("boom")

		// Act
		err := mu.WithLock(context.Background(), func(context.Context) error {
			return sentinel
		})

		// Assert
		if !errors.Is(err, sentinel) {
			t.Fatalf("WithLock err = %v, want %v", err, sentinel)
		}
		_, h, ok := mu.TryLock(context.Background())
		if !ok {
			t.Fatal("lock should be released after WithLock error")
		}
		h.ReleaseOnce()
	})

	t.Run("panic re-panics and releases lock for next waiter", func(t *testing.T) {
		// Arrange
		var mu ctxlock.Mutex
		entered := make(chan struct{})
		releasePanic := make(chan struct{})
		nextDone := make(chan struct{})
		panicValCh := make(chan any, 1)

		go func() {
			defer func() {
				panicValCh <- recover()
			}()
			_ = mu.WithLock(context.Background(), func(context.Context) error {
				close(entered)
				<-releasePanic
				panic("withlock panic")
			})
		}()
		<-entered

		go func() {
			defer close(nextDone)
			err := mu.WithLock(context.Background(), func(context.Context) error {
				return nil
			})
			if err != nil {
				t.Errorf("next waiter WithLock failed: %v", err)
			}
		}()
		time.Sleep(5 * time.Millisecond)

		// Act
		close(releasePanic)

		// Assert
		if got := <-panicValCh; got != "withlock panic" {
			t.Fatalf("recovered panic = %v, want %q", got, "withlock panic")
		}
		select {
		case <-nextDone:
		case <-time.After(2 * time.Second):
			t.Fatal("next waiter was blocked after panic in WithLock")
		}
	})
}
