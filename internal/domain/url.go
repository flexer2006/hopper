package domain

import (
	"fmt"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"unicode/utf8"
)

const (
	MaxTargetRunes = 2048

	schemeHTTP  = "http"
	schemeHTTPS = "https"
	portBits    = 16
)

func ParseTarget(raw string) (*url.URL, error) {
	if raw == "" {
		return nil, fmt.Errorf("%w: empty", ErrInvalidTarget)
	}

	if len(raw) > MaxTargetRunes && utf8.RuneCountInString(raw) > MaxTargetRunes {
		return nil, fmt.Errorf("%w: length", ErrInvalidTarget)
	}

	parsed, err := url.Parse(raw)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidTarget, err)
	}

	if !parsed.IsAbs() {
		return nil, fmt.Errorf("%w: not absolute", ErrInvalidTarget)
	}

	scheme := strings.ToLower(parsed.Scheme)
	if scheme != schemeHTTP && scheme != schemeHTTPS {
		return nil, fmt.Errorf("%w: scheme", ErrInvalidTarget)
	}

	if parsed.User != nil {
		return nil, fmt.Errorf("%w: userinfo", ErrInvalidTarget)
	}

	if parsed.Opaque != "" {
		return nil, fmt.Errorf("%w: opaque", ErrInvalidTarget)
	}

	if parsed.Host == "" || strings.HasSuffix(parsed.Host, ":") {
		return nil, fmt.Errorf("%w: host", ErrInvalidTarget)
	}

	hostErr := validateHostPort(parsed)
	if hostErr != nil {
		return nil, hostErr
	}

	return parsed, nil
}

func validateHostPort(parsed *url.URL) error {
	hostname := parsed.Hostname()
	if hostname == "" {
		return fmt.Errorf("%w: host", ErrInvalidTarget)
	}

	ip, ipErr := netip.ParseAddr(hostname)
	if ipErr == nil && ip.Zone() != "" {
		return fmt.Errorf("%w: zone", ErrInvalidTarget)
	}

	if strings.Contains(hostname, "%") {
		return fmt.Errorf("%w: zone", ErrInvalidTarget)
	}

	if port := parsed.Port(); port != "" {
		num, portErr := strconv.ParseUint(port, 10, portBits)
		if portErr != nil {
			return fmt.Errorf("%w: port", ErrInvalidTarget)
		}
		if num == 0 {
			return fmt.Errorf("%w: port", ErrInvalidTarget)
		}
	}

	return nil
}

func ValidateTarget(raw string) error {
	_, err := ParseTarget(raw)

	return err
}
