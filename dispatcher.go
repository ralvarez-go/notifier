package notifier

import "context"

// Dispatcher gets due jobs to a JobHandler and calls it, with bounded
// concurrency, until ctx ends. It owns how jobs are found and handed over (a
// polling loop, a broker); the handler owns what a send means. Postgres stays the
// authority for delivery state: a dispatcher only distributes work, so switching
// dispatchers changes no stored state.
type Dispatcher interface {
	// Run dispatches jobs to handle until ctx is canceled, then lets in-flight
	// handlers finish. It returns nil on a clean stop.
	Run(ctx context.Context, handle JobHandler) error
}

// JobHandler processes one claimed job and settles it in the outbox. The Worker's
// Handle method is the production handler. An error means the job could not be
// settled (a persistence failure); its lease then expires and the job is claimed
// again.
type JobHandler func(ctx context.Context, job Job) error
