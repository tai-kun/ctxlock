---
title: Mutex
description: context 対応・FIFO 公平な排他ロック Mutex の API と使い方
---

`Mutex` は、ゼロ値で利用可能な排他ロックです。待機中の `context.Context` キャンセル、FIFO 公平な順序付け、ハンドル解放、および再入検知を備えています。

## API

### `Lock(ctx context.Context) (context.Context, *Handle, error)`

FIFO 順で排他ロックを取得します。

- `ctx` が `nil` の場合は `context.Background()` として扱います。
- すでに `ctx.Err() != nil` の場合はロックを取得せず即座に `ctx.Err()` を返します。
- 渡された `ctx` が同一 `Mutex` の未解放ハンドル由来である場合、`ErrReentrantLock` を返します。
- 待機中に `ctx` がキャンセルされた場合、待ち行列から自身を除去して `ctx.Err()` を返します。
- ロック取得後の `ctx` キャンセルは、保持中のロックには影響しません。

```go
lockCtx, h, err := mu.Lock(ctx)
if err != nil {
	return err
}
defer h.ReleaseOnce()

// lockCtx を下流の処理に渡すことで同一ロックの再入を検知できる
_ = lockCtx
```

### `TryLock(ctx context.Context) (context.Context, *Handle, bool)`

ブロックせずに即時取得を試みます。ロックが保持中、先行待機者がキューに存在する場合、`ctx.Err() != nil`、または再入となる場合は `false` を返します。

```go
lockCtx, h, ok := mu.TryLock(ctx)
if !ok {
	return
}
defer h.ReleaseOnce()
_ = lockCtx
```

### `WithLock(ctx context.Context, fn func(ctx context.Context) error) error`

`Lock` を取得したうえで `fn(lockCtx)` を実行し、`defer h.ReleaseOnce()` によって確実に解放します。`fn` が panic した場合もロックは解放され、panic はそのまま再送出されます。

```go
err := mu.WithLock(ctx, func(lockCtx context.Context) error {
	return process(lockCtx)
})
```
