package domain_test

import (
	"errors"
	"net/netip"
	"testing"

	"github.com/flexer2006/hopper/internal/domain"
)

func TestAddrDenied(t *testing.T) {
	t.Parallel()

	blocked := [...]string{
		"127.0.0.1",
		"169.254.169.254",
		"100.64.0.1",
		"192.88.99.1",
		"::1",
		"::ffff:127.0.0.1",
		"::7f00:1",
		"::a00:1",
		"2002:7f00:1::1",
		"2002:a9fe:a9fe::1",
		"2001:0:4136:e378:8000:63bf:3fff:fdd2",
		"2001:10::1",
		"100::1",
		"fec0::1",
		"8.8.8.8",
		"2001:4860:4860::8888",
		"2606:4700:4700::1111",
	}
	want := [...]bool{
		true, true, true, true,
		true, true, true, true,
		true, true, true, true,
		true, true,
		false, false, false,
	}

	for i, s := range blocked {
		if domain.AddrDenied(netip.MustParseAddr(s)) != want[i] {
			t.Fatalf("AddrDenied(%s) = %v, want %v", s, !want[i], want[i])
		}
	}

	if !domain.AddrDenied(netip.Addr{}) {
		t.Fatal("zero Addr allowed")
	}
}

func TestAdmitTarget(t *testing.T) {
	t.Parallel()

	_, err := domain.AdmitTarget("https://example.com/hook")
	if err != nil {
		t.Fatal(err)
	}

	_, err = domain.AdmitTarget("https://123.example.com/hook")
	if err != nil {
		t.Fatalf("digit-prefixed hostname AdmitTarget() err = %v", err)
	}

	got, err := domain.AdmitTarget("http://8.8.8.8/hook")
	if err != nil {
		t.Fatalf("public IP AdmitTarget() err = %v", err)
	}

	if got == nil || got.Hostname() != "8.8.8.8" {
		t.Fatalf("public IP host = %v", got)
	}

	mapped, err := domain.AdmitTarget("http://[::ffff:8.8.8.8]/hook")
	if err != nil {
		t.Fatalf("mapped public IP AdmitTarget() err = %v", err)
	}

	if mapped == nil || mapped.Hostname() == "" {
		t.Fatal("mapped public IP rejected")
	}

	_, err = domain.AdmitTarget("http://127.0.0.1/")
	if !errors.Is(err, domain.ErrInvalidTarget) {
		t.Fatalf("loopback err = %v", err)
	}

	_, err = domain.AdmitTarget("http://[::ffff:127.0.0.1]/")
	if !errors.Is(err, domain.ErrInvalidTarget) {
		t.Fatalf("mapped loopback err = %v", err)
	}

	for _, raw := range [...]string{
		"http://[::7f00:1]/",
		"http://[2002:a9fe:a9fe::1]/",
		"http://192.88.99.1/",
	} {
		_, err = domain.AdmitTarget(raw)
		if !errors.Is(err, domain.ErrInvalidTarget) {
			t.Fatalf("transition %s err = %v", raw, err)
		}
	}

	_, err = domain.AdmitTarget("http://[2001:4860:4860::8888]/hook")
	if err != nil {
		t.Fatalf("public IPv6 AdmitTarget() err = %v", err)
	}

	_, err = domain.AdmitTarget("ftp://example.com/")
	if !errors.Is(err, domain.ErrInvalidTarget) {
		t.Fatalf("ftp err = %v", err)
	}
}
