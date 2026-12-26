package domain

import (
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"unicode/utf8"
)

type addr struct {
	host string
	port string
}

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

	if parsed.Scheme != schemeHTTP && parsed.Scheme != schemeHTTPS {
		return nil, fmt.Errorf("%w: scheme", ErrInvalidTarget)
	}

	if parsed.User != nil {
		return nil, fmt.Errorf("%w: userinfo", ErrInvalidTarget)
	}

	if parsed.Opaque != "" {
		return nil, fmt.Errorf("%w: opaque", ErrInvalidTarget)
	}

	err = checkHost(parsed.Host)
	if err != nil {
		return nil, err
	}

	return parsed, nil
}

func checkHost(host string) error {
	if host == "" {
		return fmt.Errorf("%w: host", ErrInvalidTarget)
	}

	target, ok := splitHostPort(host)
	if !ok || target.host == "" {
		return fmt.Errorf("%w: host", ErrInvalidTarget)
	}

	if strings.IndexByte(target.host, '%') >= 0 {
		return fmt.Errorf("%w: zone", ErrInvalidTarget)
	}

	if target.port != "" {
		num, err := strconv.ParseUint(target.port, 10, portBits)
		if err != nil || num == 0 {
			return fmt.Errorf("%w: port", ErrInvalidTarget)
		}
	}

	return nil
}

func splitHostPort(host string) (addr, bool) {
	if host[0] == '[' {
		end := strings.IndexByte(host, ']')
		if end < 0 {
			return addr{}, false
		}

		rest := host[end+1:]
		if rest == "" {
			return addr{host: host[1:end]}, true
		}

		if rest[0] != ':' || len(rest) == 1 {
			return addr{}, false
		}

		return addr{host: host[1:end], port: rest[1:]}, true
	}

	colon := strings.LastIndexByte(host, ':')
	if colon < 0 {
		return addr{host: host}, true
	}

	if colon == len(host)-1 {
		return addr{}, false
	}

	return addr{host: host[:colon], port: host[colon+1:]}, true
}

func ValidateTarget(raw string) error {
	_, err := ParseTarget(raw)

	return err
}
