package queue

import "sync"

type Waker struct {
	mu sync.Mutex
	ch chan struct{}
}

func NewWaker() *Waker {
	return &Waker{ch: make(chan struct{})}
}

func (w *Waker) C() <-chan struct{} {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.ch
}

func (w *Waker) Wake() {
	w.mu.Lock()
	defer w.mu.Unlock()
	close(w.ch)
	w.ch = make(chan struct{})
}
