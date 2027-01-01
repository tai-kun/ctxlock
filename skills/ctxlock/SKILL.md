---
name: ctxlock
description: "Use when implementing context-aware, FIFO-fair mutual exclusion and keyed Reader-Writer locks in Go with github.com/tai-kun/ctxlock. Covers Mutex, Keyed[K], Handle release lifecycle, context cancellation semantics, reentrancy detection, sentinel errors, and deadlock-prevention best practices."
---

# ctxlock

## Overview

`ctxlock` provides context-aware, FIFO-fair synchronization primitives for Go with handle-based release and context-propagated reentrancy detection. It has zero external runtime dependencies and requires Go `1.27.5` or later.

It provides two zero-value-ready primitives:

- `Mutex`: Exclusive FIFO-fair mutual exclusion lock with `Lock`, `TryLock`, and `WithLock`.
- `Keyed[K comparable]`: Combined per-key (`Lock`, `RLock`, `WithLock`, `WithRLock`) and global (`LockAll`, `RLockAll`) Reader-Writer lock with automatic map cleanup when a key's active holder count drops to zero.

Both return a derived `context.Context` (carrying an immutable lock token chain for reentrancy detection) and a `*Handle` lease for explicit or idempotent release.

## Installation

```sh
go get github.com/tai-kun/ctxlock
```

Requires Go `1.27.5` or later (`module github.com/tai-kun/ctxlock`).

## Import

```go
import "github.com/tai-kun/ctxlock"
```

Exported symbols:

- Sentinel errors: `ErrReentrantLock`, `ErrLockReleased`
- Types: `Handle`, `Mutex`, `Keyed[K comparable]`

## Basic Usage

### `Mutex`

Use `WithLock` for callback-scoped critical sections (always releases via `defer handle.ReleaseOnce()`, including on panic):

```go
package main

import (
	"context"
	"fmt"

	"github.com/tai-kun/ctxlock"
)

func main() {
	var mu ctxlock.Mutex
	value := 0

	err := mu.WithLock(context.Background(), func(lockCtx context.Context) error {
		value = 42
		_ = lockCtx
		return nil
	})
	fmt.Println(err, value)
}
```

Use `Lock` and `TryLock` when managing the `*Handle` manually:

```go
lockCtx, handle, err := mu.Lock(ctx)
if err != nil {
	return err
}
defer handle.ReleaseOnce()

// Pass lockCtx downstream so conflicting reentrancy is detected
_ = lockCtx
```

```go
lockCtx, handle, ok := mu.TryLock(ctx)
if !ok {
	return
}
defer handle.ReleaseOnce()
_ = lockCtx
```

### `Keyed[K]`

Use `Lock`/`RLock` (or `WithLock`/`WithRLock`) for independent keys, and `LockAll`/`RLockAll` for global coordination:

```go
var locks ctxlock.Keyed[string]

ctxA, hA, err := locks.Lock(context.Background(), "user:1")
if err != nil {
	return err
}
defer hA.ReleaseOnce()

// Acquiring a different key using ctxA is allowed
_, hB, err := locks.Lock(ctxA, "user:2")
if err != nil {
	return err
}
defer hB.ReleaseOnce()
```

## API Specification

### `Mutex`

Zero value is ready to use. Embeds `noCopy` and must not be copied after first use.

- `func (m *Mutex) Lock(ctx context.Context) (context.Context, *Handle, error)`
  - Acquires the mutex in FIFO order, blocking until granted or `ctx` is canceled.
  - A `nil` `ctx` is treated as `context.Background()`.
  - If `ctx.Err() != nil`, returns `(nil, nil, ctx.Err())` immediately without acquiring.
  - If `ctx` carries an active (unreleased) token for this `*Mutex`, returns `(nil, nil, ErrReentrantLock)`.
  - If `ctx` is canceled while waiting, the waiter is removed from the queue (or releases immediately and wakes the next waiter if the grant raced with cancellation) and returns `(nil, nil, ctx.Err())`.
  - Canceling `ctx` after `Lock` succeeds does not affect the held lock.
- `func (m *Mutex) TryLock(ctx context.Context) (context.Context, *Handle, bool)`
  - Attempts non-blocking acquisition.
  - A `nil` `ctx` is treated as `context.Background()`.
  - Returns `(nil, nil, false)` if the mutex is locked, if any waiter is queued ahead (preserving FIFO fairness), if `ctx.Err() != nil`, or if `ctx` carries an active token for this `*Mutex`.
- `func (m *Mutex) WithLock(ctx context.Context, fn func(ctx context.Context) error) error`
  - Calls `Lock(ctx)`, registers `defer handle.ReleaseOnce()`, and executes `fn(lockCtx)`.
  - Guarantees lock release even if `fn` panics; the panic propagates unchanged.

### `Keyed[K comparable]`

Zero value is ready to use. Embeds `noCopy` and must not be copied after first use.

- `func (k *Keyed[K]) Lock(ctx context.Context, key K) (context.Context, *Handle, error)` — acquires an exclusive write lock for `key`.
- `func (k *Keyed[K]) RLock(ctx context.Context, key K) (context.Context, *Handle, error)` — acquires a shared read lock for `key`.
- `func (k *Keyed[K]) LockAll(ctx context.Context) (context.Context, *Handle, error)` — acquires a global exclusive write lock conflicting with all global and per-key locks.
- `func (k *Keyed[K]) RLockAll(ctx context.Context) (context.Context, *Handle, error)` — acquires a global shared read lock conflicting with global and per-key write locks.
- `func (k *Keyed[K]) WithLock(ctx context.Context, key K, fn func(ctx context.Context) error) error` — acquires `Lock(ctx, key)`, runs `fn(lockCtx)`, and releases via `defer handle.ReleaseOnce()` even if `fn` panics.
- `func (k *Keyed[K]) WithRLock(ctx context.Context, key K, fn func(ctx context.Context) error) error` — acquires `RLock(ctx, key)`, runs `fn(lockCtx)`, and releases via `defer handle.ReleaseOnce()` even if `fn` panics.

#### Conflict Matrix

| Held / Requested | Global W (`LockAll`) | Global R (`RLockAll`) | Key W (same key) | Key R (same key) | Key W/R (other key) |
| --- | --- | --- | --- | --- | --- |
| Global W (`LockAll`) | Conflict | Conflict | Conflict | Conflict | Conflict |
| Global R (`RLockAll`) | Conflict | Shared | Conflict | Shared | Shared |
| Key W (k1) | Conflict | Conflict | Conflict | Conflict | Concurrent |
| Key R (k1) | Conflict | Shared | Conflict | Shared | Concurrent |

#### Fairness, Overtaking, and Cleanup

- **Global write barrier**: While a `LockAll` waiter is blocked in the queue, no subsequent waiter (global or per-key, read or write) may overtake it.
- **Per-key overtaking**: While a local write (`Lock`) waits on a conflicting holder, non-conflicting requests for other keys may overtake it.
- **Cancellation safety**: If `ctx` is canceled while waiting, the waiter is removed and queued waiters are re-evaluated (`dispatchLocked`). If a grant raced with cancellation, the lock is released immediately so queued waiters are never stranded.
- **Zero map leaks**: When a key's writer flag is false and its reader count drops to `0`, its entry is deleted from the internal map immediately.
- **Context normalization**: A `nil` `ctx` is treated as `context.Background()`. Already-canceled contexts return `(nil, nil, ctx.Err())` immediately. Cancellation after acquisition does not affect the held lock.

### `Handle`

Represents a single acquired lock lease.

- `func (h *Handle) Release() error`: Releases the held lock. Returns `ErrLockReleased` if `h` is `nil`, zero-valued (`Handle{}`), or already released.
- `func (h *Handle) ReleaseOnce()`: Idempotent release helper safe to call multiple times or on a `nil` or zero-valued `Handle`.
- `func (h *Handle) Released() bool`: Reports whether the handle has been released. Returns `true` for `nil` or zero-valued handles.

### Sentinel Errors

Check errors with `errors.Is`:

- `ErrReentrantLock` (`"ctxlock: reentrant lock acquisition"`): Returned when the supplied `ctx` carries an active lock token that conflicts with the requested acquisition (`Mutex` double `Lock`; `Keyed` same-key W→W, W→R, R→W, or conflicting global↔local / global↔global locks). Re-acquisition is allowed once the previous handle is released.
- `ErrLockReleased` (`"ctxlock: lock handle already released"`): Returned when `Release()` is called on a `nil`, zero-valued, or already-released `*Handle`.

## Best Practices & Common Pitfalls

### 1. Always release handles with `defer handle.ReleaseOnce()` or `WithLock` / `WithRLock`

If an early return or panic skips release, all subsequent waiters on that lock or key block indefinitely. Prefer `WithLock` / `WithRLock`, or immediately pair manual acquisition with `defer handle.ReleaseOnce()`.

### 2. Propagate the returned `lockCtx` into downstream calls

Reentrancy detection relies on the immutable token chain attached to the returned `lockCtx` via `context.WithValue`. Passing the original parent `ctx` instead of `lockCtx` bypasses token tracking and will self-deadlock on conflicting reentrancy.

### 3. Avoid calling `Release()` on the same handle twice unless you want `ErrLockReleased`

Use `handle.Release()` when you want explicit detection of double release; use `handle.ReleaseOnce()` in `defer` statements after any manual `Release()` calls.

### 4. Prefer keyed locks over `LockAll` for independent resources

`LockAll` conflicts with every global and per-key lock and acts as a queue barrier once waiting. Use `Lock(ctx, key)` / `RLock(ctx, key)` for independent entities (such as user IDs or record keys), and reserve `LockAll` for operations that genuinely require exclusive access across all keys.

### 5. Never copy `Mutex` or `Keyed[K]` after first use

Both types embed `noCopy` and hold internal synchronization state. Always pass `*Mutex` or `*Keyed[K]` by pointer. Run `go vet ./...` to catch accidental value copies.

### 6. Keep in mind which nested `Keyed[K]` acquisitions are allowed

- Allowed: distinct keys (any R/W combination), same-key R→R, `RLockAll` with `RLock` or `RLockAll`.
- Rejected with `ErrReentrantLock`: same-key W→W, W→R (downgrade), R→W (upgrade), `LockAll` with any other lock on the same `Keyed`, and `RLockAll` with any write lock on the same `Keyed`.
