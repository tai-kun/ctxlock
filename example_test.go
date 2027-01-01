package ctxlock_test

import (
	"context"
	"errors"
	"fmt"

	"github.com/tai-kun/ctxlock"
)

func ExampleMutex() {
	var mu ctxlock.Mutex
	lockCtx, handle, err := mu.Lock(context.Background())
	if err != nil {
		fmt.Println("lock error:", err)
		return
	}
	defer handle.ReleaseOnce()

	_, _, reErr := mu.Lock(lockCtx)
	fmt.Println("reentrant:", errors.Is(reErr, ctxlock.ErrReentrantLock))
	fmt.Println("released before:", handle.Released())
	_ = handle.Release()
	fmt.Println("released after:", handle.Released())
	// Output:
	// reentrant: true
	// released before: false
	// released after: true
}

func ExampleMutex_TryLock() {
	var mu ctxlock.Mutex
	_, handle, ok := mu.TryLock(context.Background())
	fmt.Println("first try:", ok)
	_, _, ok2 := mu.TryLock(context.Background())
	fmt.Println("second try:", ok2)
	handle.ReleaseOnce()
	_, handle3, ok3 := mu.TryLock(context.Background())
	fmt.Println("third try:", ok3)
	handle3.ReleaseOnce()
	// Output:
	// first try: true
	// second try: false
	// third try: true
}

func ExampleMutex_WithLock() {
	var mu ctxlock.Mutex
	value := 0
	err := mu.WithLock(context.Background(), func(context.Context) error {
		value = 42
		return nil
	})
	fmt.Println(err, value)
	// Output:
	// <nil> 42
}

func ExampleKeyed() {
	var k ctxlock.Keyed[string]
	ctxA, hA, err := k.Lock(context.Background(), "user:1")
	if err != nil {
		fmt.Println("lock error:", err)
		return
	}
	defer hA.ReleaseOnce()

	_, hB, err := k.Lock(ctxA, "user:2")
	if err != nil {
		fmt.Println("nested lock error:", err)
		return
	}
	defer hB.ReleaseOnce()

	_, _, reErr := k.RLock(ctxA, "user:1")
	fmt.Println("same-key downgrade rejected:", errors.Is(reErr, ctxlock.ErrReentrantLock))
	// Output:
	// same-key downgrade rejected: true
}

func ExampleKeyed_LockAll() {
	var k ctxlock.Keyed[string]
	ctxAll, hAll, err := k.LockAll(context.Background())
	if err != nil {
		fmt.Println("lockAll error:", err)
		return
	}
	defer hAll.ReleaseOnce()

	_, _, reErr := k.RLock(ctxAll, "user:1")
	fmt.Println("local lock under LockAll rejected:", errors.Is(reErr, ctxlock.ErrReentrantLock))
	// Output:
	// local lock under LockAll rejected: true
}
