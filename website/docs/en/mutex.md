---
title: Mutex
description: API and usage for the context-aware, FIFO-fair Mutex
---

`Mutex` is a zero-value-ready exclusive lock with context cancellation support, FIFO fairness, handle-based release, and reentrancy detection.

## API

### `Lock(ctx context.Context) (context.Context, *Handle, error)`

Acquires the mutex in FIFO order.

- A `nil` `ctx` is treated as `context.Background()`.
- If `ctx.Err() != nil`, returns immediately without acquiring.
- If `ctx` carries an active handle for this `Mutex`, returns `ErrReentrantLock`.
- Canceling `ctx` while waiting removes the waiter from the queue and returns `ctx.Err()`.
- Canceling `ctx` after `Lock` succeeds does not affect the held lock.

```go
lockCtx, h, err := mu.Lock(ctx)
if err != nil {
	return err
}
defer h.ReleaseOnce()

_ = lockCtx
```

### `TryLock(ctx context.Context) (context.Context, *Handle, bool)`

Attempts immediate non-blocking acquisition. Returns `false` if held, if waiters are queued ahead, if `ctx.Err() != nil`, or if acquisition would be reentrant.

```go
lockCtx, h, ok := mu.TryLock(ctx)
if !ok {
	return
}
defer h.ReleaseOnce()
_ = lockCtx
```

### `WithLock(ctx context.Context, fn func(ctx context.Context) error) error`

Acquires the mutex, invokes `fn(lockCtx)`, and releases via `defer h.ReleaseOnce()`. If `fn` panics, the lock is released and the panic propagates unchanged.

```go
err := mu.WithLock(ctx, func(lockCtx context.Context) error {
	return process(lockCtx)
})
```
