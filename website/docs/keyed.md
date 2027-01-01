---
title: Keyed
description: キー別 RW ロックとグローバル RW ロックを統合した Keyed[K] の API と不変条件
---

`Keyed[K comparable]` は、キー単位の読み書きロック（`Lock` / `RLock`）と、全キー横断のグローバル読み書きロック（`LockAll` / `RLockAll`）を統合した同期プリミティブです。ゼロ値で利用できます。

## API

- `Lock(ctx context.Context, key K) (context.Context, *Handle, error)` — 指定キーの排他ロックを取得します。
- `RLock(ctx context.Context, key K) (context.Context, *Handle, error)` — 指定キーの共有ロックを取得します。
- `LockAll(ctx context.Context) (context.Context, *Handle, error)` — グローバル排他ロックを取得します。
- `RLockAll(ctx context.Context) (context.Context, *Handle, error)` — グローバル共有ロックを取得します。
- `WithLock(ctx context.Context, key K, fn func(ctx context.Context) error) error` — キー排他ロック下で `fn` を実行し、panic 時も必ず解放します。
- `WithRLock(ctx context.Context, key K, fn func(ctx context.Context) error) error` — キー共有ロック下で `fn` を実行し、panic 時も必ず解放します。

## 競合と追い越し不変条件

| 先行 / 待機 | グローバル W | グローバル R | キー W (同キー) | キー R (同キー) | キー W/R (別キー) |
| --- | --- | --- | --- | --- | --- |
| グローバル W | 競合 | 競合 | 競合 | 競合 | 競合 |
| グローバル R | 競合 | 共有可 | 競合 | 共有可 | 共有可 |
| キー W (k1) | 競合 | 競合 | 競合 | 競合 | 並行可 |
| キー R (k1) | 競合 | 共有可 | 競合 | 共有可 | 並行可 |

- **グローバル W の追い越し禁止**: `LockAll` がキュー内で待機している間は、後続のあらゆる R/W リクエスト（別キーを含む）は追い越せません。
- **別キーの追い越し許可**: ローカル W が同キー保持者やグローバル R によって待機していても、競合しない別キーのリクエストは追い越して取得できます。
- **メモリリークゼロ**: 各キーの保持者カウントが 0 になった時点で内部マップから即座にエントリを削除します。

## 使用例

```go
var locks ctxlock.Keyed[string]

err := locks.WithLock(ctx, "order:100", func(lockCtx context.Context) error {
	// 別キーの共有ロックは並行取得できる
	_, h, err := locks.RLock(lockCtx, "order:200")
	if err != nil {
		return err
	}
	defer h.ReleaseOnce()
	return nil
})
```
