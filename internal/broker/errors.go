package broker

import "errors"

var (
	ErrURI             = errors.New("amqp uri required")
	ErrConfirmTimeout  = errors.New("publish confirm timeout")
	ErrNack            = errors.New("publish nack")
	ErrUnroutable      = errors.New("publish unroutable")
	ErrNoConfirm       = errors.New("confirm mode required")
	ErrInvalidEnqueue  = errors.New("invalid enqueue body")
	ErrInvalidDLQ      = errors.New("invalid dlq body")
	ErrInvalidJobID    = errors.New("invalid job id")
	ErrAckChannel      = errors.New("ack on missing delivery channel")
	ErrInvalidPrefetch = errors.New("prefetch must be positive")
	ErrUnavailable     = errors.New("amqp connection unavailable")
	ErrAlreadyStarted  = errors.New("amqp session already started")
)
