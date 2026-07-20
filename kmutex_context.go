package mutex

import (
	"context"
	"sync"
)

type CtxKMutex[T comparable] struct {
	l sync.Mutex
	s map[T]*ctxKlock
}

type ctxKlock struct {
	ref     uint64
	waiters []chan struct{}
}

func NewCtxKMutex[T comparable]() *CtxKMutex[T] {
	return &CtxKMutex[T]{
		s: make(map[T]*ctxKlock),
	}
}

func (km *CtxKMutex[T]) Lock(key T) {
	wait, acquired := km.enqueue(key)
	if acquired {
		return
	}
	<-wait
}

func (km *CtxKMutex[T]) LockContext(ctx context.Context, key T) error {
	wait, acquired := km.enqueue(key)
	if acquired {
		return nil
	}
	select {
	case <-wait:
		return nil
	case <-ctx.Done():
		if km.cancelWait(key, wait) {
			return ctx.Err()
		}
		return nil
	}
}

func (km *CtxKMutex[T]) Unlock(key T) {
	km.l.Lock()
	defer km.l.Unlock()
	kl, ok := km.s[key]
	if !ok || kl.ref == 0 {
		panic("unlock of unlocked kmutex")
	}
	kl.ref--
	if kl.ref == 0 {
		delete(km.s, key)
		return
	}
	next := kl.waiters[0]
	kl.waiters = kl.waiters[1:]
	close(next)
}

func (km *CtxKMutex[T]) enqueue(key T) (wait chan struct{}, acquired bool) {
	km.l.Lock()
	defer km.l.Unlock()
	kl, ok := km.s[key]
	if !ok {
		km.s[key] = &ctxKlock{ref: 1}
		return nil, true
	}
	kl.ref++
	wait = make(chan struct{})
	kl.waiters = append(kl.waiters, wait)
	return wait, false
}

func (km *CtxKMutex[T]) cancelWait(key T, wait chan struct{}) (cancelled bool) {
	km.l.Lock()
	defer km.l.Unlock()
	select {
	case <-wait:
		return false
	default:
	}
	kl := km.s[key]
	for i, w := range kl.waiters {
		if w == wait {
			kl.waiters = append(kl.waiters[:i], kl.waiters[i+1:]...)
			break
		}
	}
	kl.ref--
	if kl.ref == 0 {
		delete(km.s, key)
	}
	return true
}
