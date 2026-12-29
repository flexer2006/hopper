package domain_test

import (
	"errors"
	"net/http"
	"testing"

	"github.com/flexer2006/hopper/internal/domain"
)

func TestClassifyHTTP(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		wantErr error
		outcome domain.Outcome
		class   domain.FailureClass
		code    int
	}{
		{code: 99, wantErr: domain.ErrInvalidHTTPStatus},
		{code: http.StatusContinue, outcome: domain.OutcomeFailure, class: domain.ClassTerminalHTTP},
		{code: 199, outcome: domain.OutcomeFailure, class: domain.ClassTerminalHTTP},
		{code: http.StatusOK, outcome: domain.OutcomeSuccess},
		{code: 299, outcome: domain.OutcomeSuccess},
		{code: http.StatusMultipleChoices, outcome: domain.OutcomeFailure, class: domain.ClassTerminalHTTP},
		{code: http.StatusMovedPermanently, outcome: domain.OutcomeFailure, class: domain.ClassTerminalHTTP},
		{code: http.StatusNotFound, outcome: domain.OutcomeFailure, class: domain.ClassTerminalHTTP},
		{code: http.StatusRequestTimeout, outcome: domain.OutcomeFailure, class: domain.ClassRetryable},
		{code: http.StatusTooManyRequests, outcome: domain.OutcomeFailure, class: domain.ClassRetryable},
		{code: http.StatusInternalServerError, outcome: domain.OutcomeFailure, class: domain.ClassRetryable},
		{code: 599, outcome: domain.OutcomeFailure, class: domain.ClassRetryable},
		{code: 600, wantErr: domain.ErrInvalidHTTPStatus},
	}

	for _, tc := range tests {
		outcome, class, err := domain.ClassifyHTTP(tc.code)
		if tc.wantErr != nil {
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("ClassifyHTTP(%d) err = %v, want %v", tc.code, err, tc.wantErr)
			}

			continue
		}

		if err != nil {
			t.Fatalf("ClassifyHTTP(%d) unexpected err = %v", tc.code, err)
		}

		if outcome != tc.outcome || class != tc.class {
			t.Fatalf("ClassifyHTTP(%d) = (%s, %s), want (%s, %s)", tc.code, outcome, class, tc.outcome, tc.class)
		}
	}
}

func TestClassifyLocal(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		wantErr error
		class   domain.FailureClass
		kind    domain.LocalKind
	}{
		{kind: domain.LocalTransport, class: domain.ClassRetryable},
		{kind: domain.LocalDNSTimeout, class: domain.ClassRetryable},
		{kind: domain.LocalSERVFAIL, class: domain.ClassRetryable},
		{kind: domain.LocalNXDOMAIN, class: domain.ClassNonRetryableLocal},
		{kind: domain.LocalSSRF, class: domain.ClassNonRetryableLocal},
		{kind: domain.LocalInvalidURL, class: domain.ClassNonRetryableLocal},
		{kind: domain.LocalMalformedBody, class: domain.ClassNonRetryableLocal},
		{kind: domain.LocalUnspecified, wantErr: domain.ErrInvalidLocalKind},
		{kind: domain.LocalKind(255), wantErr: domain.ErrInvalidLocalKind},
	}

	for _, tc := range tests {
		class, err := domain.ClassifyLocal(tc.kind)
		if tc.wantErr != nil {
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("ClassifyLocal(%d) err = %v, want %v", tc.kind, err, tc.wantErr)
			}

			continue
		}

		if err != nil {
			t.Fatalf("ClassifyLocal(%d) unexpected err = %v", tc.kind, err)
		}

		if class != tc.class {
			t.Fatalf("ClassifyLocal(%d) = %s, want %s", tc.kind, class, tc.class)
		}
	}
}

func TestBackoffAndDelayQueue(t *testing.T) {
	t.Parallel()

	t.Run("seconds", func(t *testing.T) {
		t.Parallel()

		for attempts, want := range [...]int{1, 2, 4, 8, 16, 32, 60, 60} {
			got, err := domain.BackoffSeconds(attempts)
			if err != nil {
				t.Fatalf("BackoffSeconds(%d) err = %v", attempts, err)
			}

			if got != want {
				t.Fatalf("BackoffSeconds(%d) = %d, want %d", attempts, got, want)
			}
		}

		if _, err := domain.BackoffSeconds(-1); !errors.Is(err, domain.ErrInvalidBackoff) {
			t.Fatalf("BackoffSeconds(-1) err = %v, want ErrInvalidBackoff", err)
		}
	})

	t.Run("queues", func(t *testing.T) {
		t.Parallel()

		wantBuckets := [...]int{1, 2, 4, 8, 16, 32, 60}
		wantQueues := [...]string{
			"jobs.delay.1s",
			"jobs.delay.2s",
			"jobs.delay.4s",
			"jobs.delay.8s",
			"jobs.delay.16s",
			"jobs.delay.32s",
			"jobs.delay.60s",
		}

		if got := domain.DelayBuckets(); got != wantBuckets {
			t.Fatalf("DelayBuckets() = %v, want %v", got, wantBuckets)
		}

		if got := domain.DelayQueues(); got != wantQueues {
			t.Fatalf("DelayQueues() = %v, want %v", got, wantQueues)
		}

		for idx, seconds := range wantBuckets {
			got, err := domain.DelayQueue(seconds)
			if err != nil {
				t.Fatalf("DelayQueue(%d) err = %v", seconds, err)
			}

			if got != wantQueues[idx] {
				t.Fatalf("DelayQueue(%d) = %s, want %s", seconds, got, wantQueues[idx])
			}
		}

		for _, seconds := range [...]int{0, 3, 64} {
			if _, err := domain.DelayQueue(seconds); !errors.Is(err, domain.ErrInvalidBackoff) {
				t.Fatalf("DelayQueue(%d) err = %v, want ErrInvalidBackoff", seconds, err)
			}
		}
	})
}
