---
title: ctxlock
description: Context-aware, FIFO-fair synchronization primitives with handle-based release and reentrancy detection for Go
---

`ctxlock` is a zero-dependency Go package built solely on the standard library. It provides `context.Context`-aware waiting and reentrancy detection, FIFO-fair wakeup ordering, explicit and idempotent `*Handle` release, and combined per-key + global read/write locking.

## Installation

```bash
go get github.com/tai-kun/ctxlock
```

Requires Go 1.27.5 or later. No external runtime dependencies.

## Key Features

- **Zero-value ready**: Both `Mutex` and `Keyed[K]` work without initialization and embed `noCopy` so `go vet` catches accidental copies.
- **FIFO fairness**: Waiters are served in arrival order to avoid starvation.
- **Cancellation safe**: Canceled waiters are cleanly removed from the queue with no lost wakeups. Canceling `ctx` after acquisition does not affect a held lock.
- **Handle-based release**: `Release()` detects double release via `ErrLockReleased`, and `ReleaseOnce()` provides idempotent `defer` cleanup.
- **Reentrancy detection**: Conflicting reentrant acquisitions carrying an active lock context fail immediately with `ErrReentrantLock`.
- **Panic safe**: `WithLock` and `WithRLock` always release the lock before propagating a panic from the callback.

## Quickstart

```go
package main

import (
	"context"
	"fmt"
	"time"

	"github.com/tai-kun/ctxlock"
)

func main() {
	var mu ctxlock.Mutex

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	err := mu.WithLock(ctx, func(lockCtx context.Context) error {
		// Passing lockCtx triggers reentrancy detection
		_, _, err := mu.Lock(lockCtx)
		fmt.Println("reentrant:", err) // ErrReentrantLock
		return nil
	})
	if err != nil {
		panic(err)
	}
}
```
