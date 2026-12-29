package httpapi

import (
	jsonv2 "encoding/json/v2"
	"net/http"

	"github.com/flexer2006/hopper/internal/domain"
)

type errorBody struct {
	Error string `json:"error"`
	Code  string `json:"code"`
	ID    string `json:"id,omitzero"`
}

const (
	codeValidation         = "validation_failed"
	codeUnauthorized       = "unauthorized"
	codeNotFound           = "not_found"
	codeConflict           = "conflict"
	codePayloadTooLarge    = "payload_too_large"
	codeServiceUnavailable = "service_unavailable"
	codeRateLimited        = "rate_limited"
	codeIdempotency        = "idempotency_conflict"
	codeInternal           = "internal_error"
	contentTypeJSON        = "application/json"
)

func writeErr(w http.ResponseWriter, status int, msg, code string) {
	writeErrID(w, status, msg, code, "")
}

func writeErrID(w http.ResponseWriter, status int, msg, code, id string) {
	writeJSON(w, status, errorBody{Error: msg, Code: code, ID: id})
}

func writeIDJSON(w http.ResponseWriter, status int, id string) {
	const (
		prefix   = `{"id":"`
		suffix   = `"}`
		idHexLen = 24
	)

	if !domain.ValidJobID(id) {
		writeJSON(w, status, idBody{ID: id})

		return
	}

	var buf [len(prefix) + idHexLen + len(suffix)]byte

	n := copy(buf[:], prefix)
	n += copy(buf[n:], id)
	copy(buf[n:], suffix)

	w.Header().Set("Content-Type", contentTypeJSON)
	w.WriteHeader(status)
	_, _ = w.Write(buf[:])
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", contentTypeJSON)
	w.WriteHeader(status)

	encErr := jsonv2.MarshalWrite(w, body)
	if encErr != nil {
		return
	}
}
