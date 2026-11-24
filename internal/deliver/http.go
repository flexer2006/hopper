package deliver

import "context"

type HTTPRequest struct {
	Payload        []byte
	Target, JobID  string
	Cycle, Attempt int
}

type HTTPResult struct {
	BodyErr    error
	StatusCode int
	BytesRead  int
	Truncated  bool
}

type HTTP interface {
	Post(ctx context.Context, req HTTPRequest) (HTTPResult, error)
}
