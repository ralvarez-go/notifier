package notifier

import (
	"context"
	"fmt"
	"slices"
	"strings"
)

// DeadLetters lists the failed deliveries not yet discarded, newest first, under
// the filter's application, channel, reason and search.
func (c *Console) DeadLetters(ctx context.Context, filter AdminFilter, page Page) (PageResult, error) {
	filter.DeadLetter = true
	filter.Status = StatusFailed

	return c.cfg.Inspector.ListAll(ctx, filter, clampPage(page))
}

// DeadLetterReasons counts the dead letters per failure reason under the
// filter's application, channel and search.
func (c *Console) DeadLetterReasons(ctx context.Context, filter AdminFilter) ([]ReasonCount, error) {
	return c.cfg.Store.DeadLetterReasons(ctx, filter)
}

// RetryDeadLetters puts the named dead letters back in the queue. At most
// MaxBulk ids; ids that are not dead letters are skipped, so a repeat is a no-op.
func (c *Console) RetryDeadLetters(ctx context.Context, operator string, ids []string) (BulkResult, error) {
	ids, err := c.bulkIDs(operator, ids)
	if err != nil {
		return BulkResult{}, err
	}

	result, err := c.cfg.Store.RetryDeadLetters(ctx, operator, ids, c.cfg.Now())
	if err != nil {
		return BulkResult{}, err
	}
	c.audit(ctx, "dead_letter_retry", operator, "requested", len(ids), "applied", result.Applied)

	return result, nil
}

// DiscardDeadLetters dismisses the named dead letters; the records stay in the
// deliveries list. At most MaxBulk ids; ids that are not dead letters are skipped.
func (c *Console) DiscardDeadLetters(ctx context.Context, operator string, ids []string) (BulkResult, error) {
	ids, err := c.bulkIDs(operator, ids)
	if err != nil {
		return BulkResult{}, err
	}

	result, err := c.cfg.Store.DiscardDeadLetters(ctx, ids, c.cfg.Now())
	if err != nil {
		return BulkResult{}, err
	}
	c.audit(ctx, "dead_letter_discard", operator, "requested", len(ids), "applied", result.Applied)

	return result, nil
}

// bulkIDs validates a bulk action: an operator, 1 to MaxBulk ids, duplicates
// removed.
func (c *Console) bulkIDs(operator string, ids []string) ([]string, error) {
	if strings.TrimSpace(operator) == "" {
		return nil, invalid("operator is required")
	}
	if len(ids) == 0 {
		return nil, invalid("at least one delivery id is required")
	}
	if len(ids) > MaxBulk {
		return nil, invalid(fmt.Sprintf("at most %d deliveries per action", MaxBulk))
	}

	unique := make([]string, 0, len(ids))
	for _, id := range ids {
		if !slices.Contains(unique, id) {
			unique = append(unique, id)
		}
	}

	return unique, nil
}
