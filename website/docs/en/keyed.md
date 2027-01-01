---
title: Keyed
description: API and invariants for Keyed[K] per-key and global RW locks
---

`Keyed[K comparable]` combines per-key read/write locking (`Lock` / `RLock`) with global read/write locking (`LockAll` / `RLockAll`). The zero value is ready to use.

## API

- `Lock(ctx context.Context, key K) (context.Context, *Handle, error)` — acquires an exclusive lock for `key`.
- `RLock(ctx context.Context, key K) (context.Context, *Handle, error)` — acquires a shared read lock for `key`.
- `LockAll(ctx context.Context) (context.Context, *Handle, error)` — acquires a global exclusive lock.
- `RLockAll(ctx context.Context) (context.Context, *Handle, error)` — acquires a global shared read lock.
- `WithLock(ctx context.Context, key K, fn func(ctx context.Context) error) error` — runs `fn` under an exclusive lock for `key`, releasing even on panic.
- `WithRLock(ctx context.Context, key K, fn func(ctx context.Context) error) error` — runs `fn` under a shared read lock for `key`, releasing even on panic.

## Conflict and Overtaking Invariants

| Existing / Waiting | Global W | Global R | Key W (same) | Key R (same) | Key W/R (other) |
| --- | --- | --- | --- | --- | --- |
| Global W | Conflict | Conflict | Conflict | Conflict | Conflict |
| Global R | Conflict | Shared | Conflict | Shared | Shared |
| Key W (k1) | Conflict | Conflict | Conflict | Conflict | Concurrent |
| Key R (k1) | Conflict | Shared | Conflict | Shared | Concurrent |

- **No overtaking global writes**: While a `LockAll` waiter is queued, no subsequent R/W request (including other keys) may overtake it.
- **Per-key overtaking**: While a local write waits on a conflicting holder, non-conflicting requests for other keys may overtake it.
- **Zero map leaks**: When a key's active holder count reaches zero, its entry is deleted from the internal map immediately.

## Example

```go
var locks ctxlock.Keyed[string]

err := locks.WithLock(ctx, "order:100", func(lockCtx context.Context) error {
	_, h, err := locks.RLock(lockCtx, "order:200")
	if err != nil {
		return err
	}
	defer h.ReleaseOnce()
	return nil
})
```
