package delivery

import "sync"

type Bulkheads struct {
	mu    sync.Mutex
	limit int
	items map[string]chan struct{}
}

func NewBulkheads(limit int) *Bulkheads {
	if limit < 1 {
		limit = 1
	}
	return &Bulkheads{limit: limit, items: make(map[string]chan struct{})}
}

func (b *Bulkheads) TryAcquire(endpointID string) bool {
	semaphore := b.semaphore(endpointID)
	select {
	case semaphore <- struct{}{}:
		return true
	default:
		return false
	}
}

func (b *Bulkheads) Release(endpointID string) {
	semaphore := b.semaphore(endpointID)
	select {
	case <-semaphore:
	default:
	}
}

func (b *Bulkheads) semaphore(endpointID string) chan struct{} {
	b.mu.Lock()
	defer b.mu.Unlock()
	semaphore, ok := b.items[endpointID]
	if !ok {
		semaphore = make(chan struct{}, b.limit)
		b.items[endpointID] = semaphore
	}
	return semaphore
}
