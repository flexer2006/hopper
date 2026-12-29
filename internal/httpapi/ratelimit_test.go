package httpapi_test

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/flexer2006/hopper/internal/httpapi"
	"github.com/flexer2006/hopper/internal/testutil"
)

func TestLimiterEvictsAtCap(t *testing.T) {
	t.Parallel()

	clk := testutil.NewFrozenClock(time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC))
	if httpapi.LimiterCapAllows(clk.Now) != 2 {
		t.Fatal("cap did not stay bounded")
	}
}

func TestLimiterIdleTTL(t *testing.T) {
	t.Parallel()

	clk := testutil.NewFrozenClock(time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC))
	n := httpapi.LimiterIdleEvicts(clk.Now, clk.Add)
	if n != 1 {
		t.Fatalf("idle evict size = %d", n)
	}
}

func TestLimiterLRUEvictionOrder(t *testing.T) {
	t.Parallel()

	clk := testutil.NewFrozenClock(time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC))
	got := httpapi.LimiterLRUEvicts(clk.Now)
	if !got.HasA || got.HasB || !got.HasC {
		t.Fatalf("LRU eviction order wrong: %+v, want A=true B=false C=true", got)
	}
}

func TestJSONTooDeep(t *testing.T) {
	t.Parallel()

	shallow := []byte(`{"a":{"b":1}}`)
	if httpapi.JSONTooDeep(shallow, 8) {
		t.Fatal("shallow rejected")
	}

	if httpapi.JSONTooDeep([]byte(`{"a":{"b":1}}`), 2) {
		t.Fatal("exact maxDepth rejected")
	}

	if !httpapi.JSONTooDeep([]byte(`{"a":{"b":1}}`), 1) {
		t.Fatal("maxDepth+1 accepted")
	}

	if httpapi.JSONTooDeep([]byte(`[[1]]`), 2) {
		t.Fatal("array at exact maxDepth rejected")
	}

	if !httpapi.JSONTooDeep([]byte(`[[1]]`), 1) {
		t.Fatal("array at maxDepth+1 accepted")
	}

	if !httpapi.JSONTooDeep([]byte(`}`), 8) {
		t.Fatal("unmatched closing brace accepted")
	}

	if !httpapi.JSONTooDeep([]byte(`{"a":"x\`), 8) {
		t.Fatal("trailing backslash in string accepted")
	}

	if httpapi.JSONTooDeep([]byte(`{"a":"\"{{{"}`), 2) {
		t.Fatal("escaped quote broke string skipping")
	}

	deep := []byte(`{"a":{"b":{"c":{"d":1}}}}`)
	if !httpapi.JSONTooDeep(deep, 3) {
		t.Fatal("deep accepted")
	}

	if !httpapi.JSONTooDeep([]byte(`{`), 8) {
		t.Fatal("truncated accepted")
	}

	quoted := []byte(`{"a":"{b{c{d{e"}`)
	if httpapi.JSONTooDeep(quoted, 2) {
		t.Fatal("braces inside strings counted as depth")
	}
}

func TestXFFHopFromRight(t *testing.T) {
	t.Parallel()

	got := httpapi.XFFHop("1.1.1.1, 2.2.2.2, 3.3.3.3", 1)
	if got != "3.3.3.3" {
		t.Fatalf("hops=1 got %q", got)
	}

	got = httpapi.XFFHop("1.1.1.1, 2.2.2.2, 3.3.3.3", 2)
	if got != "2.2.2.2" {
		t.Fatalf("hops=2 got %q", got)
	}

	got = httpapi.XFFHop(" , 198.51.100.7, , 10.0.0.1 , ", 2)
	if got != "198.51.100.7" {
		t.Fatalf("empty segments hops=2 got %q, want 198.51.100.7", got)
	}

	got = httpapi.XFFHop("2001:DB8:0:0::1", 1)
	if got != "2001:db8::/64" {
		t.Fatalf("ipv6 canonical hop got %q, want 2001:db8::/64", got)
	}

	if httpapi.XFFHop("2001:0db8::0001", 1) != got {
		t.Fatal("ipv6 variants did not canonicalize to identical /64 key")
	}

	if httpapi.XFFHop("2001:db8:0:0:ffff::99", 1) != got {
		t.Fatal("same /64 ipv6 host did not share /64 key")
	}

	if httpapi.XFFHop("2001:db8:0:1::1", 1) == got {
		t.Fatal("different /64 ipv6 prefix collided")
	}

	if httpapi.XFFHop("::ffff:198.51.100.7", 1) != "198.51.100.7" {
		t.Fatal("ipv4-mapped ipv6 hop did not unmap to ipv4")
	}

	if httpapi.XFFHop("198.51.100.7, not-an-ip", 1) != "" || httpapi.XFFHop("2001:db8::1%eth0", 1) != "" {
		t.Fatal("malformed or zoned hop should fall back to empty string")
	}

	if httpapi.XFFHop("1.1.1.1", 3) != "" {
		t.Fatal("over-long hops should fall back")
	}

	if httpapi.XFFHop("", 1) != "" {
		t.Fatal("empty header")
	}
}

func TestClientIPNormalization(t *testing.T) {
	t.Parallel()

	cases := [...]struct {
		name       string
		remoteAddr string
		xff        string

		want string
		hops int
	}{
		{name: "ipv4 host port", remoteAddr: "198.51.100.7:1234", want: "198.51.100.7"},
		{name: "ipv4-mapped ipv6 unmapped", remoteAddr: "[::ffff:198.51.100.7]:5555", want: "198.51.100.7"},
		{name: "ipv6 normalized to /64", remoteAddr: "[2001:db8:0:0:1234::5678]:443", want: "2001:db8::/64"},
		{name: "ipv6 sibling in same /64", remoteAddr: "[2001:db8:0:0:abcd::1]:444", want: "2001:db8::/64"},
		{name: "ipv6 zoned remote addr stripped", remoteAddr: "[fe80::1%eth0]:443", want: "fe80::/64"},
		{
			name:       "xff ipv6 /64",
			remoteAddr: "10.0.0.1:1234",
			xff:        "2001:db8:0:2::99",
			hops:       1,
			want:       "2001:db8:0:2::/64",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v1/jobs", http.NoBody)
			req.RemoteAddr = tc.remoteAddr
			if tc.xff != "" {
				req.Header.Set("X-Forwarded-For", tc.xff)
			}

			got := httpapi.ClientIPForTest(req, tc.hops)
			if got != tc.want {
				t.Fatalf("clientIP = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestXFFHeader(t *testing.T) {
	t.Parallel()

	if got := httpapi.XFFHeader(http.Header{}); got != "" {
		t.Fatalf("empty header map got %q", got)
	}

	singleBlank := http.Header{}
	singleBlank.Add("X-Forwarded-For", "   ")
	if got := httpapi.XFFHeader(singleBlank); got != "" {
		t.Fatalf("single whitespace line got %q", got)
	}

	multi := http.Header{}
	multi.Add("X-Forwarded-For", "")
	multi.Add("X-Forwarded-For", " 203.0.113.10 ")
	multi.Add("X-Forwarded-For", "  \t ")
	multi.Add("X-Forwarded-For", "198.51.100.42")
	if got := httpapi.XFFHeader(multi); got != "203.0.113.10, 198.51.100.42" {
		t.Fatalf("multi header coalescing got %q", got)
	}

	allBlank := http.Header{}
	allBlank.Add("X-Forwarded-For", "")
	allBlank.Add("X-Forwarded-For", "   ")
	if got := httpapi.XFFHeader(allBlank); got != "" {
		t.Fatalf("all-blank multi header got %q", got)
	}
}

func TestRecoverer(t *testing.T) {
	t.Parallel()

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/panic", http.NoBody)
	rec := httptest.NewRecorder()
	httpapi.RecovererForTest().ServeHTTP(rec, req)

	res := rec.Result()
	got := decodeErr(t, res)
	if res.StatusCode != http.StatusInternalServerError || got.Code != "internal_error" {
		t.Fatalf("panic status=%d body=%+v", res.StatusCode, got)
	}
}

func TestRecovererRePanicsAbortHandler(t *testing.T) {
	t.Parallel()

	defer func() {
		rec := recover()
		err, ok := rec.(error)
		if !ok || !errors.Is(err, http.ErrAbortHandler) {
			t.Fatalf("recover() = %v, want http.ErrAbortHandler", rec)
		}
	}()

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/abort", http.NoBody)
	rec := httptest.NewRecorder()
	httpapi.RecovererWithPanic(nil, http.ErrAbortHandler).ServeHTTP(rec, req)
}
