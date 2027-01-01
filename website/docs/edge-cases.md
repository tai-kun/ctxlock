---
title: エッジケースと設計
description: Handle ライフサイクル、再入検知、キャンセル競合、panic 時の安全性
---

## Handle ライフサイクル

`*Handle` は取得した 1 回分のロックリースを表します。

- `Release() error`: ロックを解放します。すでに解放済みの場合や `nil` / ゼロ値 `Handle{}` に対して呼んだ場合は `ErrLockReleased` を返します。
- `ReleaseOnce()`: 冪等な解放メソッドです。既に解放済みや `nil` の場合は何もしません（`defer h.ReleaseOnce()` 推奨）。
- `Released() bool`: 解放済みかどうかを返します。`nil` / ゼロ値は `true` を返します。

## 再入検知（`ErrReentrantLock`）

`ctxlock` は `context.WithValue` を通じて不変のトークン連鎖を伝搬します。

- 競合する再入（`Mutex` の二重 `Lock`、`Keyed` の W→W、W→R、R→W、グローバル↔ローカル競合）を検知すると `ErrReentrantLock` を返します。
- 非競合のネスト（別キー同士や R→R）は許可されます。
- ハンドルを解放した後は、同じ `lockCtx` を渡しても再入とはみなされず再取得できます。

## `nil` context の扱い

`ctx == nil` が渡された場合でもパニックせず、`context.Background()` として扱います。

## 待機中キャンセルと起床の競合

ロックの付与（`Release` 側）と `ctx.Done()` が同時に発生した場合でも、`Mutex` および `Keyed[K]` は内部ロック下で `isGranted` フラグを判定します。既に付与済みだった場合は即座にロックを返却して次の待機者を起床させるため、lost wakeup やロックの永久リークは発生しません。
