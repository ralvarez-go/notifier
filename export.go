package notifier

import (
	"context"
	"encoding/csv"
	"io"
	"strings"
	"time"
)

// exportPageSize is how many deliveries one export page reads.
const exportPageSize = 200

// exportHeader is the CSV header row of a deliveries export.
var exportHeader = []string{
	"id", "created_at", "application", "channel", "recipient", "status",
	"failure_reason", "idempotency_key", "discarded_at",
}

// ExportResult reports how many rows an export wrote and whether the filter
// matched more than MaxExportRows (the rest were left out).
type ExportResult struct {
	Rows      int
	Truncated bool
}

// ExportDeliveriesCSV writes the deliveries matching the filter, newest first, as
// CSV: at most MaxExportRows rows. The message body is never part of it. Cells
// that a spreadsheet would read as a formula are neutralised.
func (c *Console) ExportDeliveriesCSV(
	ctx context.Context, w io.Writer, filter AdminFilter, maxRows int,
) (ExportResult, error) {
	limit := maxRows
	if limit <= 0 || limit > MaxExportRows {
		limit = MaxExportRows
	}
	writer := csv.NewWriter(w)
	if err := writer.Write(exportHeader); err != nil {
		return ExportResult{}, err //nolint:wrapcheck // a write error is the caller's
	}

	var result ExportResult
	page := Page{Size: exportPageSize}
	for {
		batch, err := c.cfg.Inspector.ListAll(ctx, filter, page)
		if err != nil {
			return result, err
		}

		for _, delivery := range batch.Deliveries {
			if result.Rows == limit {
				result.Truncated = true
				writer.Flush()

				return result, writer.Error() //nolint:wrapcheck // a write error is the caller's
			}
			if err := writer.Write(exportRow(delivery)); err != nil {
				return result, err //nolint:wrapcheck // a write error is the caller's
			}
			result.Rows++
		}

		if batch.NextCursor == "" {
			break
		}
		page.Cursor = batch.NextCursor
	}
	writer.Flush()

	return result, writer.Error() //nolint:wrapcheck // a write error is the caller's
}

// exportRow is one delivery as CSV cells.
func exportRow(delivery Delivery) []string {
	return []string{
		delivery.ID,
		delivery.CreatedAt.UTC().Format(time.RFC3339),
		safeCell(delivery.Application),
		string(delivery.Channel),
		safeCell(delivery.Recipient),
		string(delivery.Status),
		safeCell(delivery.FailureReason),
		safeCell(delivery.IdempotencyKey),
		optionalTime(delivery.DiscardedAt),
	}
}

// optionalTime formats a time as RFC 3339, or "" for the zero time.
func optionalTime(t time.Time) string {
	if t.IsZero() {
		return ""
	}

	return t.UTC().Format(time.RFC3339)
}

// safeCell prefixes a cell a spreadsheet would evaluate as a formula (it starts
// with =, +, - or @, or a tab or carriage return) with an apostrophe.
func safeCell(value string) string {
	if value != "" && strings.ContainsRune("=+-@\t\r", rune(value[0])) {
		return "'" + value
	}

	return value
}
