package deliver

import "context"

type HTTPRequest struct {
	Target  string
	JobID   string
	Payload []byte
	Cycle   int
	Attempt int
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
