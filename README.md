# ctxlock

`ctxlock` は、Go 向けの **context 対応・FIFO 公平・ハンドル解放・再入検知付き** 同期プリミティブを提供するゼロ依存パッケージです。

## インストール

```bash
go get github.com/tai-kun/ctxlock
```

必要環境: Go 1.27.5 以上（外部ランタイム依存なし）

## 主な機能

- **ゼロ値で利用可能**: `Mutex` および `Keyed[K]` は初期化不要で使えます。
- **FIFO 公平性**: 待機ゴルーチンを先着順に起床させ、スターベーションを防ぎます。
- **context キャンセル安全**: 待機中に `ctx` がキャンセルされた場合でも待ち行列から確実に除去し、lost wakeup を起こしません。取得後の `ctx` キャンセルは保持中のロックに影響しません。
- **ハンドル解放 (`*Handle`)**: `Release()`（二重解放・nil/ゼロ値では `ErrLockReleased`）、冪等な `ReleaseOnce()`、`Released()` を提供します。
- **再入検知 (`ErrReentrantLock`)**: 保持中ロックに紐づく `context.Context` による競合する再入取得を検知してエラーを返します。
- **panic 安全**: `WithLock` / `WithRLock` はコールバックが panic しても必ずロックを解放してから再 panic します。
- **キー別 + グローバル RW ロック (`Keyed[K]`)**: グローバル排他ロック (`LockAll`) の追い越し禁止、非競合キー同士の並行実行と追い越し、参照カウント 0 のキーの即時削除によるメモリリークゼロを実現します。

## クイックスタート

### `Mutex`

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
		// lockCtx を渡すことで再入取得が検知される
		_, _, err := mu.Lock(lockCtx)
		fmt.Println("reentrant error:", err) // ErrReentrantLock
		return nil
	})
	if err != nil {
		panic(err)
	}
}
```

### `Keyed[K]`

```go
var locks ctxlock.Keyed[string]

err := locks.WithLock(ctx, "user:42", func(lockCtx context.Context) error {
	// 別キーのロック取得は可能
	otherCtx, h, err := locks.RLock(lockCtx, "user:99")
	if err != nil {
		return err
	}
	defer h.ReleaseOnce()
	_ = otherCtx
	return nil
})
```

### 手動ハンドル解放と `TryLock`

```go
lockCtx, h, ok := mu.TryLock(ctx)
if ok {
	defer h.ReleaseOnce()
	_ = lockCtx
}
```

## 開発コマンド

```bash
go test -race ./...
go vet ./...
golangci-lint run
nilaway ./...
declscope ./...
govulncheck ./...
actionlint
gitleaks dir .
```

または `mise` タスクでまとめて実行できます。

```bash
mise run check
mise run website:check
```

## ライセンス

[MIT](./LICENSE)
