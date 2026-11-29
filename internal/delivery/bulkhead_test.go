package delivery

import "testing"

func TestBulkheadLimitsPerEndpoint(t *testing.T) {
	t.Parallel()
	bulkheads := NewBulkheads(1)
	if !bulkheads.TryAcquire("endpoint-a") {
		t.Fatal("first acquire must succeed")
	}
	if bulkheads.TryAcquire("endpoint-a") {
		t.Fatal("second acquire for saturated endpoint must fail")
	}
	if !bulkheads.TryAcquire("endpoint-b") {
		t.Fatal("other endpoint must have an independent slot")
	}
	bulkheads.Release("endpoint-a")
	if !bulkheads.TryAcquire("endpoint-a") {
		t.Fatal("released slot must be reusable")
	}
	bulkheads.Release("endpoint-a")
	bulkheads.Release("endpoint-b")
}

func TestBulkheadCapacity(t *testing.T) {
	t.Parallel()
	bulkheads := NewBulkheads(2)
	if !bulkheads.TryAcquire("endpoint") {
		t.Fatal("first acquire must succeed")
	}
	if !bulkheads.TryAcquire("endpoint") {
		t.Fatal("second acquire must succeed")
	}
	if bulkheads.TryAcquire("endpoint") {
		t.Fatal("third acquire must fail")
	}
	bulkheads.Release("endpoint")
	if !bulkheads.TryAcquire("endpoint") {
		t.Fatal("released slot must be reusable")
	}
}
