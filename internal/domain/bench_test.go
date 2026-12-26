package domain_test

import (
	"testing"

	"github.com/flexer2006/hopper/internal/domain"
)

func BenchmarkAdmitTargetHostname(b *testing.B) {
	const raw = "https://example.invalid/webhook"
	b.ReportAllocs()
	for b.Loop() {
		_, err := domain.AdmitTarget(raw)
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkClassifyHTTP200(b *testing.B) {
	b.ReportAllocs()
	for b.Loop() {
		_, _, err := domain.ClassifyHTTP(200)
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkValidJobID(b *testing.B) {
	const id = "5f8a2c91e04b7d36a19e4f20"
	b.ReportAllocs()
	for b.Loop() {
		if !domain.ValidJobID(id) {
			b.Fatal("expected valid job id")
		}
	}
}

func BenchmarkValidHexSHA256(b *testing.B) {
	const hash = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
	b.ReportAllocs()
	for b.Loop() {
		if !domain.ValidHex(hash, domain.HashHexLen) {
			b.Fatal("expected valid sha256 hex")
		}
	}
}

func BenchmarkParseTarget(b *testing.B) {
	for _, tc := range [...]struct {
		name string
		raw  string
	}{
		{name: "hostname", raw: "https://example.invalid/webhook"},
		{name: "host_port", raw: "https://example.invalid:8443/webhook"},
		{name: "ipv6_port", raw: "https://[2001:4860:4860::8888]:8443/webhook"},
		{name: "uppercase_scheme", raw: "HTTPS://example.invalid/webhook"},
	} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				_, err := domain.ParseTarget(tc.raw)
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
