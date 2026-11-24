package deliver_test

import (
	"errors"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"

	"go.uber.org/goleak"

	"github.com/flexer2006/hopper/internal/deliver"
	"github.com/flexer2006/hopper/internal/domain"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func TestClassifyPostSuccessAndTerminal(t *testing.T) {
	t.Parallel()

	kind, class, detail := deliver.ClassifyPost(deliver.HTTPResult{StatusCode: http.StatusOK}, nil)
	if kind != domain.OutcomeSuccess || class != "" || detail == "" {
		t.Fatalf("2xx = %s %s %q", kind, class, detail)
	}

	kind, class, _ = deliver.ClassifyPost(deliver.HTTPResult{StatusCode: http.StatusMovedPermanently}, nil)
	if kind != domain.OutcomeFailure || class != domain.ClassTerminalHTTP {
		t.Fatalf("301 = %s %s", kind, class)
	}

	_, class, _ = deliver.ClassifyPost(deliver.HTTPResult{StatusCode: http.StatusNotFound}, nil)
	if class != domain.ClassTerminalHTTP {
		t.Fatalf("404 class = %s", class)
	}

	_, class, _ = deliver.ClassifyPost(deliver.HTTPResult{StatusCode: http.StatusServiceUnavailable}, nil)
	if class != domain.ClassRetryable {
		t.Fatalf("503 class = %s", class)
	}

	_, class, _ = deliver.ClassifyPost(deliver.HTTPResult{StatusCode: http.StatusRequestTimeout}, nil)
	if class != domain.ClassRetryable {
		t.Fatalf("408 class = %s", class)
	}

	_, class, _ = deliver.ClassifyPost(deliver.HTTPResult{StatusCode: http.StatusTooManyRequests}, nil)
	if class != domain.ClassRetryable {
		t.Fatalf("429 class = %s", class)
	}

	kind, class, detail = deliver.ClassifyPost(deliver.HTTPResult{StatusCode: 0}, nil)
	if kind != domain.OutcomeFailure || class != domain.ClassRetryable || detail == "" {
		t.Fatalf("invalid status = %s %s %q", kind, class, detail)
	}

	kind, class, detail = deliver.ClassifyPost(
		deliver.HTTPResult{
			StatusCode: http.StatusOK,
			BytesRead:  1 << 20,
			Truncated:  true,
			BodyErr:    deliver.ErrBodyLimit,
		},
		nil,
	)
	if kind != domain.OutcomeSuccess || class != "" || !strings.Contains(detail, "200") {
		t.Fatalf("200 + ErrBodyLimit = %s %s %q", kind, class, detail)
	}

	kind, class, detail = deliver.ClassifyPost(
		deliver.HTTPResult{StatusCode: http.StatusCreated, BodyErr: io.ErrUnexpectedEOF},
		nil,
	)
	if kind != domain.OutcomeSuccess || class != "" || !strings.Contains(detail, "201") {
		t.Fatalf("201 + EOF = %s %s %q", kind, class, detail)
	}

	kind, class, detail = deliver.ClassifyPost(
		deliver.HTTPResult{
			StatusCode: http.StatusNotFound,
			BytesRead:  1 << 20,
			Truncated:  true,
			BodyErr:    deliver.ErrBodyLimit,
		},
		nil,
	)
	if kind != domain.OutcomeFailure || class != domain.ClassTerminalHTTP ||
		!strings.Contains(detail, "404") || !strings.Contains(detail, "1 MiB") {
		t.Fatalf("404 + ErrBodyLimit = %s %s %q", kind, class, detail)
	}

	kind, class, detail = deliver.ClassifyPost(
		deliver.HTTPResult{StatusCode: http.StatusNotFound, BytesRead: 1 << 20, Truncated: true},
		nil,
	)
	if kind != domain.OutcomeFailure || class != domain.ClassTerminalHTTP ||
		!strings.Contains(detail, "404") || !strings.Contains(detail, "1 MiB") {
		t.Fatalf("404 + Truncated = %s %s %q", kind, class, detail)
	}

	kind, class, detail = deliver.ClassifyPost(
		deliver.HTTPResult{StatusCode: http.StatusServiceUnavailable, BodyErr: io.ErrUnexpectedEOF},
		nil,
	)
	if kind != domain.OutcomeFailure || class != domain.ClassRetryable ||
		!strings.Contains(detail, "503") || !strings.Contains(detail, io.ErrUnexpectedEOF.Error()) {
		t.Fatalf("503 + EOF = %s %s %q", kind, class, detail)
	}

	kind, class, detail = deliver.ClassifyPost(
		deliver.HTTPResult{BodyErr: deliver.ErrBodyLimit},
		nil,
	)
	if kind != domain.OutcomeFailure || class != domain.ClassRetryable || detail == "" {
		t.Fatalf("zero status + BodyErr = %s %s %q", kind, class, detail)
	}
}

func TestClassifyLocalSentinels(t *testing.T) {
	t.Parallel()

	cases := [...]struct {
		err   error
		class domain.FailureClass
	}{
		{err: deliver.ErrBlocked, class: domain.ClassNonRetryableLocal},
		{err: deliver.ErrEmptyDNS, class: domain.ClassNonRetryableLocal},
		{err: deliver.ErrInvalidHTTP, class: domain.ClassNonRetryableLocal},
		{err: domain.ErrInvalidTarget, class: domain.ClassNonRetryableLocal},
		{err: domain.ErrHTTPForbidden, class: domain.ClassNonRetryableLocal},
		{err: deliver.ErrMalformedPayload, class: domain.ClassNonRetryableLocal},
		{err: deliver.ErrBodyLimit, class: domain.ClassRetryable},
		{err: errors.New("dial tcp"), class: domain.ClassRetryable},
		{err: &net.DNSError{IsNotFound: true, Err: "no such host"}, class: domain.ClassNonRetryableLocal},
		{err: &net.DNSError{IsTimeout: true, Err: "timeout"}, class: domain.ClassRetryable},
		{err: &net.DNSError{Err: "servfail"}, class: domain.ClassRetryable},
	}

	for i, tc := range cases {
		t.Run(string(tc.class)+string(rune('a'+i)), func(t *testing.T) {
			t.Parallel()

			got := deliver.ClassifyLocal(tc.err)
			if got != tc.class {
				t.Fatalf("ClassifyLocal(%v) = %s, want %s", tc.err, got, tc.class)
			}

			kind, class, detail := deliver.ClassifyPost(deliver.HTTPResult{}, tc.err)
			if kind != domain.OutcomeFailure || class != tc.class || detail == "" {
				t.Fatalf("ClassifyPost err = %s %s %q", kind, class, detail)
			}
		})
	}
}

func TestClassifyLocalNil(t *testing.T) {
	t.Parallel()

	if deliver.ClassifyLocal(nil) != "" {
		t.Fatal("nil local class")
	}
}
