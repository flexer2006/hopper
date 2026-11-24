package broker

import "time"

const (
	QueueJobs             = "jobs"
	ExchangeDelayDLX      = "jobs.delay.dlx"
	RoutingKeyJobs        = QueueJobs
	PrefetchCount         = 1
	DefaultConfirmTimeout = 5 * time.Second
	defaultInitialBackoff = 200 * time.Millisecond
	defaultMaxBackoff     = 10 * time.Second
	backoffFactor         = 2
	returnBufferSize      = 16
	defaultConsumerTag    = "hopper-consumer"
	msPerSecond           = 1000
	prefetchSizeBytes     = 0
	publishMandatory      = true
	publishImmediate      = false
	ackMultiple           = false
	nackDrop              = false
	nackRequeue           = true
	argDLX                = "x-dead-letter-exchange"
	argDLRK               = "x-dead-letter-routing-key"
	contentTypeJSON       = "application/json"
	exchangeKindDirect    = "direct"
	reasonMissing         = "missing_document"
	reasonMalformed       = "malformed_message"
	reasonAttempts        = "attempts_exhausted"
	reasonTerminalHTTP    = "terminal_http"
	reasonNonRetryable    = "non_retryable_local"
	reasonOperatorManual  = "operator_manual"
)

func knownDLQReason(reason string) bool {
	switch reason {
	case reasonAttempts, reasonTerminalHTTP, reasonNonRetryable, reasonOperatorManual:
		return true

	default:
		return false
	}
}
