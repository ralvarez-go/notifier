package notifier

import "time"

// AttemptOutcome is how one attempt ended.
type AttemptOutcome string

const (
	// OutcomeSent means the channel accepted the message.
	OutcomeSent AttemptOutcome = "sent"
	// OutcomeFailed means the attempt ended the delivery as failed.
	OutcomeFailed AttemptOutcome = "failed"
	// OutcomeRescheduled means the attempt failed transiently and the job was
	// scheduled again, or an operator retried the delivery (reason
	// ReasonOperatorRetry, attempt number 0).
	OutcomeRescheduled AttemptOutcome = "rescheduled"
)

// ReasonOperatorRetry is the reason of the timeline marker a dead-letter retry
// leaves behind.
const ReasonOperatorRetry = "operator_retry"

// Attempt is what the worker reports about one send when it settles the job.
type Attempt struct {
	// StartedAt is when the send began.
	StartedAt time.Time
	// Reason is the short, payload-free classification of a failure; empty for a
	// sent attempt.
	Reason string
	// Took is how long the send took.
	Took time.Duration
}

// AttemptRecord is one row of a delivery's attempt timeline.
type AttemptRecord struct {
	StartedAt time.Time
	// NextAttemptAt is when the next attempt was scheduled; zero when none was.
	NextAttemptAt time.Time
	ID            string
	Reason        string
	Outcome       AttemptOutcome
	Took          time.Duration
	// No is the 1-based attempt number; 0 for an operator-retry marker.
	No int
}

// PayloadMeta is everything the console may show of a delivery's payload. The
// message body is never exposed.
type PayloadMeta struct {
	// NextRetryAt is when a pending job is next due; zero once it is finished.
	NextRetryAt    time.Time
	Channel        Channel
	IdempotencyKey string
	// SizeBytes is the size of the stored payload.
	SizeBytes int
	// AttemptsUsed and MaxAttempts are the attempts spent and allowed.
	AttemptsUsed int
	MaxAttempts  int
}

// DeliveryDetail is a delivery with its attempt timeline and payload metadata.
type DeliveryDetail struct {
	Attempts []AttemptRecord
	Delivery Delivery
	Meta     PayloadMeta
}
