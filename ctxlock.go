// Package ctxlock provides context-aware, FIFO-fair synchronization primitives
// with handle-based release and reentrancy detection.
package ctxlock

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
)

var (
	// ErrReentrantLock is returned when a caller attempts to acquire a lock
	// that conflicts with an active lock carried by the supplied context.
	ErrReentrantLock = errors.New("ctxlock: reentrant lock acquisition")

	// ErrLockReleased is returned when Release is called on a nil, zero-valued,
	// or already-released Handle.
	ErrLockReleased = errors.New("ctxlock: lock handle already released")
)

type noCopy struct{}

func (*noCopy) Lock()   {}
func (*noCopy) Unlock() {}

type ctxKey struct{}

type lockToken struct {
	owner    any
	released atomic.Bool
	all      bool
	write    bool
	key      any
	prev     *lockToken
}

// Handle represents a single acquired lock lease.
type Handle struct {
	mu       sync.Mutex
	released bool
	release  func()
}

func newHandle(release func()) *Handle {
	return &Handle{release: release}
}

// Release releases the held lock. It returns ErrLockReleased if the handle is
// nil, zero-valued, or has already been released.
func (h *Handle) Release() error {
	if h == nil {
		return ErrLockReleased
	}
	h.mu.Lock()
	if h.released || h.release == nil {
		h.mu.Unlock()
		return ErrLockReleased
	}
	h.released = true
	fn := h.release
	h.release = nil
	h.mu.Unlock()

	fn()
	return nil
}

// ReleaseOnce releases the held lock if it has not already been released.
// It is safe to call multiple times or on a nil or zero-valued Handle.
func (h *Handle) ReleaseOnce() {
	_ = h.Release()
}

// Released reports whether the lock handle has been released.
// A nil or zero-valued Handle is considered released.
func (h *Handle) Released() bool {
	if h == nil {
		return true
	}
	h.mu.Lock()
	released := h.released || h.release == nil
	h.mu.Unlock()
	return released
}

func normalizeContext(ctx context.Context) context.Context {
	if ctx == nil {
		return context.Background()
	}
	return ctx
}

func tokenFromContext(ctx context.Context) *lockToken {
	if v, ok := ctx.Value(ctxKey{}).(*lockToken); ok {
		return v
	}
	return nil
}

func withToken(ctx context.Context, token *lockToken) context.Context {
	return context.WithValue(ctx, ctxKey{}, token)
}

func newMutexToken(ctx context.Context, owner *Mutex) *lockToken {
	return &lockToken{
		owner: owner,
		all:   true,
		write: true,
		prev:  tokenFromContext(ctx),
	}
}

func hasActiveMutex(ctx context.Context, owner *Mutex) bool {
	for tok := tokenFromContext(ctx); tok != nil; tok = tok.prev {
		if tok.owner == owner && !tok.released.Load() {
			return true
		}
	}
	return false
}

type mutexWaiter struct {
	granted   chan struct{}
	isGranted bool
	prev      *mutexWaiter
	next      *mutexWaiter
}

// Mutex is a context-aware, FIFO-fair mutual exclusion lock with handle-based
// release and reentrancy detection. The zero value is ready to use.
// A Mutex must not be copied after first use.
type Mutex struct {
	noCopy noCopy

	mu     sync.Mutex
	locked bool
	head   *mutexWaiter
	tail   *mutexWaiter
}

// Lock acquires the mutex in FIFO order, blocking until the lock is granted or
// ctx is canceled. If ctx is nil, context.Background() is used.
//
// If ctx carries an active Handle for this Mutex, Lock returns
// ErrReentrantLock. Cancellation of ctx after Lock succeeds does not affect
// the held lock.
func (m *Mutex) Lock(ctx context.Context) (context.Context, *Handle, error) {
	ctx = normalizeContext(ctx)
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	if hasActiveMutex(ctx, m) {
		return nil, nil, ErrReentrantLock
	}

	m.mu.Lock()
	if !m.locked && m.head == nil {
		m.locked = true
		m.mu.Unlock()
		token := newMutexToken(ctx, m)
		return withToken(ctx, token), m.makeHandle(token), nil
	}

	w := &mutexWaiter{granted: make(chan struct{})}
	m.enqueueWaiterLocked(w)
	m.mu.Unlock()

	select {
	case <-w.granted:
		token := newMutexToken(ctx, m)
		return withToken(ctx, token), m.makeHandle(token), nil
	case <-ctx.Done():
		m.mu.Lock()
		if w.isGranted {
			// Lock was already transferred to this waiter concurrently with cancellation.
			m.mu.Unlock()
			m.unlock()
			return nil, nil, ctx.Err()
		}
		m.removeWaiterLocked(w)
		if !m.locked {
			m.grantNextLocked()
		}
		m.mu.Unlock()
		return nil, nil, ctx.Err()
	}
}

// TryLock attempts to acquire the mutex immediately without blocking.
// It returns false if the lock is currently held, waiters are queued ahead,
// ctx is canceled, or ctx carries an active Handle for this Mutex.
func (m *Mutex) TryLock(ctx context.Context) (context.Context, *Handle, bool) {
	ctx = normalizeContext(ctx)
	if ctx.Err() != nil || hasActiveMutex(ctx, m) {
		return nil, nil, false
	}

	m.mu.Lock()
	if m.locked || m.head != nil {
		m.mu.Unlock()
		return nil, nil, false
	}
	m.locked = true
	m.mu.Unlock()

	token := newMutexToken(ctx, m)
	return withToken(ctx, token), m.makeHandle(token), true
}

// WithLock acquires the mutex, executes fn with the lock-carrying context, and
// guarantees release even if fn panics.
func (m *Mutex) WithLock(ctx context.Context, fn func(ctx context.Context) error) error {
	lockCtx, handle, err := m.Lock(ctx)
	if err != nil {
		return err
	}
	defer handle.ReleaseOnce()
	return fn(lockCtx)
}

func (m *Mutex) makeHandle(token *lockToken) *Handle {
	return newHandle(func() {
		if token != nil {
			token.released.Store(true)
		}
		m.unlock()
	})
}

func (m *Mutex) unlock() {
	m.mu.Lock()
	if !m.grantNextLocked() {
		m.locked = false
	}
	m.mu.Unlock()
}

func (m *Mutex) grantNextLocked() bool {
	if m.head == nil {
		return false
	}
	w := m.head
	m.removeWaiterLocked(w)
	w.isGranted = true
	m.locked = true
	close(w.granted)
	return true
}

func (m *Mutex) enqueueWaiterLocked(w *mutexWaiter) {
	if m.tail == nil {
		m.head = w
		m.tail = w
		return
	}
	w.prev = m.tail
	m.tail.next = w
	m.tail = w
}

func (m *Mutex) removeWaiterLocked(w *mutexWaiter) {
	if w.prev != nil {
		w.prev.next = w.next
	} else if m.head == w {
		m.head = w.next
	}
	if w.next != nil {
		w.next.prev = w.prev
	} else if m.tail == w {
		m.tail = w.prev
	}
	w.prev = nil
	w.next = nil
}

type keyState struct {
	write   bool
	readers int
}

type keyedWaiter[K comparable] struct {
	all       bool
	write     bool
	key       K
	granted   chan struct{}
	isGranted bool
	prev      *keyedWaiter[K]
	next      *keyedWaiter[K]
}

// Keyed provides per-key read/write locking alongside global read/write
// locking, with FIFO fairness, context-based reentrancy detection, and
// automatic map cleanup when a key's holder count drops to zero.
//
// The zero value is ready to use. A Keyed must not be copied after first use.
type Keyed[K comparable] struct {
	noCopy noCopy

	mu              sync.Mutex
	globalWrite     bool
	globalRead      int
	totalKeyWriters int
	keys            map[K]*keyState
	head            *keyedWaiter[K]
	tail            *keyedWaiter[K]
}

// Lock acquires an exclusive lock for key.
func (k *Keyed[K]) Lock(ctx context.Context, key K) (context.Context, *Handle, error) {
	return k.acquire(ctx, false, true, key)
}

// RLock acquires a shared read lock for key.
func (k *Keyed[K]) RLock(ctx context.Context, key K) (context.Context, *Handle, error) {
	return k.acquire(ctx, false, false, key)
}

// LockAll acquires a global exclusive lock that conflicts with all other
// global and per-key locks.
func (k *Keyed[K]) LockAll(ctx context.Context) (context.Context, *Handle, error) {
	var zero K
	return k.acquire(ctx, true, true, zero)
}

// RLockAll acquires a global shared read lock that conflicts with global and
// per-key write locks.
func (k *Keyed[K]) RLockAll(ctx context.Context) (context.Context, *Handle, error) {
	var zero K
	return k.acquire(ctx, true, false, zero)
}

// WithLock acquires an exclusive lock for key, executes fn with the
// lock-carrying context, and guarantees release even if fn panics.
func (k *Keyed[K]) WithLock(ctx context.Context, key K, fn func(ctx context.Context) error) error {
	lockCtx, handle, err := k.Lock(ctx, key)
	if err != nil {
		return err
	}
	defer handle.ReleaseOnce()
	return fn(lockCtx)
}

// WithRLock acquires a shared read lock for key, executes fn with the
// lock-carrying context, and guarantees release even if fn panics.
func (k *Keyed[K]) WithRLock(ctx context.Context, key K, fn func(ctx context.Context) error) error {
	lockCtx, handle, err := k.RLock(ctx, key)
	if err != nil {
		return err
	}
	defer handle.ReleaseOnce()
	return fn(lockCtx)
}

func (k *Keyed[K]) acquire(ctx context.Context, all, write bool, key K) (context.Context, *Handle, error) {
	ctx = normalizeContext(ctx)
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	if k.hasConflictingToken(ctx, all, write, key) {
		return nil, nil, ErrReentrantLock
	}

	k.mu.Lock()
	if k.canAcquireLocked(all, write, key) && !k.blockedByEarlierLocked(all, write, key, nil) {
		k.acquireLocked(all, write, key)
		k.mu.Unlock()
		lockCtx, handle := k.newLease(ctx, all, write, key)
		return lockCtx, handle, nil
	}

	w := &keyedWaiter[K]{
		all:     all,
		write:   write,
		key:     key,
		granted: make(chan struct{}),
	}
	k.enqueueWaiterLocked(w)
	k.mu.Unlock()

	select {
	case <-w.granted:
		lockCtx, handle := k.newLease(ctx, all, write, key)
		return lockCtx, handle, nil
	case <-ctx.Done():
		k.mu.Lock()
		if w.isGranted {
			// Lock was already transferred to this waiter concurrently with cancellation.
			k.releaseLocked(all, write, key)
			k.mu.Unlock()
			return nil, nil, ctx.Err()
		}
		k.removeWaiterLocked(w)
		k.dispatchLocked()
		k.mu.Unlock()
		return nil, nil, ctx.Err()
	}
}

func (k *Keyed[K]) newLease(ctx context.Context, all, write bool, key K) (context.Context, *Handle) {
	token := &lockToken{
		owner: k,
		all:   all,
		write: write,
		key:   key,
		prev:  tokenFromContext(ctx),
	}
	handle := newHandle(func() {
		token.released.Store(true)
		k.mu.Lock()
		k.releaseLocked(all, write, key)
		k.mu.Unlock()
	})
	return withToken(ctx, token), handle
}

func (k *Keyed[K]) hasConflictingToken(ctx context.Context, all, write bool, key K) bool {
	for tok := tokenFromContext(ctx); tok != nil; tok = tok.prev {
		if tok.owner != k || tok.released.Load() {
			continue
		}
		if tok.all || all {
			if tok.write || write {
				return true
			}
			continue
		}
		// tok.owner == k guarantees tok.key holds a value of type K.
		if tokKey, ok := tok.key.(K); ok && tokKey == key && (tok.write || write) {
			return true
		}
	}
	return false
}

func (k *Keyed[K]) canAcquireLocked(all, write bool, key K) bool {
	if all {
		if write {
			return !k.globalWrite && k.globalRead == 0 && len(k.keys) == 0
		}
		return !k.globalWrite && k.totalKeyWriters == 0
	}
	if write {
		return !k.globalWrite && k.globalRead == 0 && k.keys[key] == nil
	}
	if k.globalWrite {
		return false
	}
	ks := k.keys[key]
	return ks == nil || !ks.write
}

func (k *Keyed[K]) acquireLocked(all, write bool, key K) {
	if all {
		if write {
			k.globalWrite = true
		} else {
			k.globalRead++
		}
		return
	}
	if k.keys == nil {
		k.keys = make(map[K]*keyState)
	}
	ks := k.keys[key]
	if ks == nil {
		ks = &keyState{}
		k.keys[key] = ks
	}
	if write {
		ks.write = true
		k.totalKeyWriters++
	} else {
		ks.readers++
	}
}

func (k *Keyed[K]) releaseLocked(all, write bool, key K) {
	if all {
		if write {
			k.globalWrite = false
		} else if k.globalRead > 0 {
			k.globalRead--
		}
	} else if ks := k.keys[key]; ks != nil {
		if write {
			if ks.write {
				ks.write = false
				k.totalKeyWriters--
			}
		} else if ks.readers > 0 {
			ks.readers--
		}
		if !ks.write && ks.readers == 0 {
			delete(k.keys, key)
		}
	}
	k.dispatchLocked()
}

func (k *Keyed[K]) dispatchLocked() {
	for w := k.head; w != nil; {
		next := w.next
		if k.canAcquireLocked(w.all, w.write, w.key) && !k.blockedByEarlierLocked(w.all, w.write, w.key, w) {
			k.removeWaiterLocked(w)
			k.acquireLocked(w.all, w.write, w.key)
			w.isGranted = true
			close(w.granted)
			w = next
			continue
		}
		if w.all && w.write {
			// A blocked global writer prohibits subsequent waiters from overtaking.
			break
		}
		w = next
	}
}

func (k *Keyed[K]) blockedByEarlierLocked(all, write bool, key K, target *keyedWaiter[K]) bool {
	for cur := k.head; cur != nil && cur != target; cur = cur.next {
		if (cur.all && cur.write) || (all && write) {
			return true
		}
		if keyedConflicts(cur.all, cur.write, cur.key, all, write, key) {
			return true
		}
	}
	return false
}

func keyedConflicts[K comparable](aAll, aWrite bool, aKey K, bAll, bWrite bool, bKey K) bool {
	if aAll || bAll {
		return aWrite || bWrite
	}
	if aKey != bKey {
		return false
	}
	return aWrite || bWrite
}

func (k *Keyed[K]) enqueueWaiterLocked(w *keyedWaiter[K]) {
	if k.tail == nil {
		k.head = w
		k.tail = w
		return
	}
	w.prev = k.tail
	k.tail.next = w
	k.tail = w
}

func (k *Keyed[K]) removeWaiterLocked(w *keyedWaiter[K]) {
	if w.prev != nil {
		w.prev.next = w.next
	} else if k.head == w {
		k.head = w.next
	}
	if w.next != nil {
		w.next.prev = w.prev
	} else if k.tail == w {
		k.tail = w.prev
	}
	w.prev = nil
	w.next = nil
}
