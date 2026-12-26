package domain_test

import (
	"errors"
	"net/http"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/flexer2006/hopper/internal/domain"
)

func TestParseTarget(t *testing.T) {
	t.Parallel()

	const base = "https://example.com/"

	oversize := base + strings.Repeat("x", domain.MaxTargetRunes)
	exactUTF8 := base + strings.Repeat("é", domain.MaxTargetRunes-len(base))

	tests := [...]struct {
		raw     string
		wantErr bool
	}{
		{raw: "https://example.com/hook"},
		{raw: "http://example.com/hook"},
		{raw: "HTTPS://example.com/hook"},
		{raw: "https://example.com:8443/hook"},
		{raw: "https://example.com:65535/hook"},
		{raw: "https://[2001:4860:4860::8888]/hook"},
		{raw: "https://[2001:4860:4860::8888]:8443/hook"},
		{raw: exactUTF8},
		{raw: "", wantErr: true},
		{raw: "/hook", wantErr: true},
		{raw: "ftp://example.com/", wantErr: true},
		{raw: "https://user@" + "example.com/", wantErr: true},
		{raw: "http:opaque", wantErr: true},
		{raw: "https://", wantErr: true},
		{raw: "https://:8080/hook", wantErr: true},
		{raw: "https://example.com:/hook", wantErr: true},
		{raw: "http://[]/hook", wantErr: true},
		{raw: "http://[2001:4860:4860::8888]:/hook", wantErr: true},
		{raw: "https://example.com:0/hook", wantErr: true},
		{raw: "https://example.com:65536/hook", wantErr: true},
		{raw: "http://[fe80::1%25eth0]/hook", wantErr: true},
		{raw: "http://[2001:4860:4860::8888%25eth0]/hook", wantErr: true},
		{raw: "http://[2001:4860:4860::8888%25]/hook", wantErr: true},
		{raw: "http://example%25.com/hook", wantErr: true},
		{raw: "http://[", wantErr: true},
		{raw: oversize, wantErr: true},
	}

	for _, tc := range tests {
		parsed, err := domain.ParseTarget(tc.raw)
		if tc.wantErr {
			if !errors.Is(err, domain.ErrInvalidTarget) {
				t.Fatalf("ParseTarget(%q) err = %v, want ErrInvalidTarget", tc.raw, err)
			}

			if parsed != nil {
				t.Fatalf("ParseTarget(%q) url != nil on error", tc.raw)
			}

			if valErr := domain.ValidateTarget(tc.raw); !errors.Is(valErr, domain.ErrInvalidTarget) {
				t.Fatalf("ValidateTarget(%q) err = %v, want ErrInvalidTarget", tc.raw, valErr)
			}

			continue
		}

		if err != nil {
			t.Fatalf("ParseTarget(%q) unexpected err = %v", tc.raw, err)
		}

		if parsed == nil || parsed.Host == "" {
			t.Fatalf("ParseTarget(%q) missing host", tc.raw)
		}

		if valErr := domain.ValidateTarget(tc.raw); valErr != nil {
			t.Fatalf("ValidateTarget(%q) unexpected err = %v", tc.raw, valErr)
		}
	}
}

func TestIdempotencyKey(t *testing.T) {
	t.Parallel()

	if got, want := domain.IdempotencyKey("abc", 2, 3), "hopper/abc/2/3"; got != want {
		t.Fatalf("IdempotencyKey() = %q, want %q", got, want)
	}

	job := mustRunning(t, 2)
	if key := domain.IdempotencyKey(job.ID, job.Cycle, job.NextAttempt()); key != "hopper/job-1/0/1" {
		t.Fatalf("claim key = %q", key)
	}

	_, err := job.RecordFailure(new(domain.Attempt{
		Error:      "delivery failed",
		StatusCode: http.StatusBadGateway,
	}))
	if err != nil {
		t.Fatalf("RecordFailure() err = %v", err)
	}

	job.Status = domain.StatusRunning
	job.DeliveryStarts++

	if next := domain.IdempotencyKey(job.ID, job.Cycle, job.NextAttempt()); next != "hopper/job-1/0/2" {
		t.Fatalf("retry key = %q, want hopper/job-1/0/2", next)
	}
}

func TestAttemptValidate(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		row     domain.Attempt
		wantErr bool
	}{
		{row: domain.Attempt{Outcome: domain.OutcomeSuccess, StatusCode: http.StatusOK}},
		{row: domain.Attempt{Error: failureText, Outcome: domain.OutcomeFailure, FailureClass: domain.ClassRetryable}},
		{
			row:     domain.Attempt{Outcome: domain.OutcomeSuccess, StatusCode: http.StatusOK, DurationMS: -1},
			wantErr: true,
		},
		{
			row: domain.Attempt{
				Outcome:      domain.OutcomeSuccess,
				StatusCode:   http.StatusOK,
				FailureClass: domain.ClassRetryable,
			},
			wantErr: true,
		},
		{row: domain.Attempt{Outcome: domain.OutcomeSuccess}, wantErr: true},
		{row: domain.Attempt{Error: failureText, Outcome: domain.OutcomeFailure}, wantErr: true},
		{row: domain.Attempt{Outcome: domain.OutcomeFailure, FailureClass: domain.ClassRetryable}, wantErr: true},
		{row: domain.Attempt{Outcome: "maybe"}, wantErr: true},
	}

	for _, tc := range tests {
		err := tc.row.Validate()
		if tc.wantErr {
			if !errors.Is(err, domain.ErrInvalidAttempt) {
				t.Fatalf("Validate(%+v) err = %v, want ErrInvalidAttempt", tc.row, err)
			}

			continue
		}

		if err != nil {
			t.Fatalf("Validate(%+v) unexpected err = %v", tc.row, err)
		}
	}

	var nilRow *domain.Attempt
	if err := nilRow.Validate(); !errors.Is(err, domain.ErrInvalidAttempt) {
		t.Fatalf("Validate(nil) err = %v, want ErrInvalidAttempt", err)
	}
}

func FuzzParseTarget(f *testing.F) {
	f.Add("https://example.com/hook")
	f.Add("http://example.com/")
	f.Add("https://user@example.com/")
	f.Add("ftp://example.com/")
	f.Add("http:opaque")
	f.Add("")
	f.Add("http://example.com/%zz")
	f.Add("https://")
	f.Add("/relative")
	f.Add("https://[2001:4860:4860::8888]:8443/hook")
	f.Add("https://example.com:0/hook")
	f.Add("https://example.com:/hook")

	f.Fuzz(func(t *testing.T, raw string) {
		parsed, err := domain.ParseTarget(raw)
		if err != nil {
			if parsed != nil {
				t.Fatalf("ParseTarget(%q) err with non-nil URL", raw)
			}

			return
		}

		if parsed == nil {
			t.Fatalf("ParseTarget(%q) nil URL without error", raw)
		}

		if !parsed.IsAbs() {
			t.Fatalf("accepted non-absolute %q", raw)
		}

		if parsed.Scheme != "http" && parsed.Scheme != "https" {
			t.Fatalf("accepted scheme %q in %q", parsed.Scheme, raw)
		}

		if parsed.User != nil {
			t.Fatalf("accepted userinfo in %q", raw)
		}

		if parsed.Opaque != "" {
			t.Fatalf("accepted opaque %q", raw)
		}

		if parsed.Host == "" {
			t.Fatalf("accepted empty host %q", raw)
		}

		hostname := parsed.Hostname()
		if hostname == "" || strings.IndexByte(hostname, '%') >= 0 {
			t.Fatalf("accepted invalid hostname %q in %q", hostname, raw)
		}

		if utf8.RuneCountInString(raw) > domain.MaxTargetRunes {
			t.Fatalf("accepted oversized %q", raw)
		}
	})
}
