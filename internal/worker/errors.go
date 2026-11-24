package worker

import "errors"

var (
	ErrAuxiliary    = errors.New("auxiliary dlq missing")
	ErrUnconfigured = errors.New("worker dependencies missing")
)
