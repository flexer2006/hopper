package platform

import "errors"

var (
	ErrConfig   = errors.New("configuration")
	ErrAPIToken = errors.New("api token shorter than 32 bytes")
	ErrExitCode = errors.New("non-zero exit code")
)
