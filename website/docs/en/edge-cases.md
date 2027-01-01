---
title: Edge Cases & Design
description: Handle lifecycle, reentrancy detection, cancellation races, and panic safety
---

## Handle Lifecycle

`*Handle` represents a single acquired lock lease.

- `Release() error`: Releases the lock. Returns `ErrLockReleased` if called on a `nil`, zero-valued, or already-released handle.
- `ReleaseOnce()`: Idempotent release helper safe for `defer h.ReleaseOnce()`.
- `Released() bool`: Reports whether the handle has been released (`true` for `nil` or zero-valued handles).

## Reentrancy Detection (`ErrReentrantLock`)

`ctxlock` propagates an immutable token chain via `context.WithValue`.

- Conflicting reentrancy (`Mutex` double `Lock`, `Keyed` W→W, W→R, R→W, and conflicting global↔local acquisitions) returns `ErrReentrantLock`.
- Non-conflicting nesting (distinct keys or R→R) is permitted.
- Once a handle is released, passing the same `lockCtx` no longer triggers reentrancy detection.

## `nil` Context Handling

Passing a `nil` `context.Context` safely defaults to `context.Background()`.

## Cancellation vs. Grant Race

When lock transfer (`Release`) races with `ctx.Done()`, both `Mutex` and `Keyed[K]` inspect the waiter's `isGranted` flag under the internal mutex. If the lock had already been granted to the canceled waiter, it is immediately returned and the next eligible waiter is dispatched—preventing lost wakeups and leaked locks.
