package httpapi

import (
	"bytes"
	"encoding/json/jsontext"
	"errors"
)

var (
	errJSONDepth       = errors.New("json nesting too deep")
	errJSONSyntax      = errors.New("invalid json")
	errPayloadTooLarge = errors.New("payload too large")
)

func boundPayload(raw jsontext.Value, limit int, validated bool) ([]byte, error) {
	trim := bytes.TrimSpace(raw)
	if len(trim) == 0 || trim[0] != '{' {
		return nil, errJSONSyntax
	}

	if len(trim) > limit {
		return nil, errPayloadTooLarge
	}

	if !validated && !jsontext.Value(trim).IsValid() {
		return nil, errJSONSyntax
	}

	return trim, nil
}
