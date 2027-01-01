---
title: ctxlock
description: Go 向けの context 対応・FIFO 公平・ハンドル解放・再入検知付き同期プリミティブ
---

`ctxlock` は、Go 標準ライブラリのみで構成されたゼロ依存の同期プリミティブパッケージです。`context.Context` によるキャンセル待機と再入検知、FIFO 公平な起床制御、`*Handle` ベースの明示的・冪等な解放、およびキー別 + グローバル RW ロックを提供します。

## インストール

```bash
go get github.com/tai-kun/ctxlock
```

必要環境: Go 1.27.5 以上。外部ランタイム依存はありません。

## 主な特徴

- **ゼロ値で利用可能**: `Mutex` と `Keyed[K]` は初期化不要で使えます。コピー禁止（`noCopy`）により `go vet` で誤コピーを検知できます。
- **FIFO 公平性**: 待機ゴルーチンを先着順に処理し、スターベーションを防ぎます。
- **context キャンセル安全**: 待機中のキャンセル時に待ち行列から確実に除去し、lost wakeup を起こしません。ロック取得後の `ctx` キャンセルは保持中のロックに影響しません。
- **ハンドル解放**: `*Handle` により二重解放を `ErrLockReleased` で検知できるほか、`ReleaseOnce()` で冪等な `defer` 解放ができます。
- **再入検知**: 保持中ロックの `context.Context` による競合する再入取得を `ErrReentrantLock` で検知します。
- **panic 安全**: `WithLock` / `WithRLock` はコールバックが panic しても必ずロックを解放してから再 panic します。

## クイックスタート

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
		// lockCtx を渡すと再入が検知される
		_, _, err := mu.Lock(lockCtx)
		fmt.Println("reentrant:", err) // ErrReentrantLock
		return nil
	})
	if err != nil {
		panic(err)
	}
}
```
