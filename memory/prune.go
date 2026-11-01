package memory

import (
	"context"
	"slices"
	"time"

	"go.ralvarez.dev/notifier"
)

// Repository is also the retention pruner.
var _ notifier.Pruner = (*Repository)(nil)

// PruneDeliveries removes up to limit finished deliveries created before before,
// oldest first, with their jobs and idempotency keys.
func (r *Repository) PruneDeliveries(_ context.Context, before time.Time, limit int) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	old := make([]notifier.Delivery, 0)
	for _, delivery := range r.byID {
		if delivery.CreatedAt.Before(before) && delivery.Status != notifier.StatusQueued {
			old = append(old, delivery)
		}
	}
	slices.SortFunc(old, func(a, b notifier.Delivery) int { return a.CreatedAt.Compare(b.CreatedAt) })
	if len(old) > limit {
		old = old[:limit]
	}

	for _, delivery := range old {
		delete(r.byID, delivery.ID)
		delete(r.byKey, keyID(delivery.Application, delivery.IdempotencyKey))
		delete(r.jobs, delivery.ID)
		delete(r.attempts, delivery.ID)
	}

	return len(old), nil
}
