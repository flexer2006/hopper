package httpapi

import (
	"crypto/sha256"
	"crypto/subtle"
	"net/http"
	"strings"
)

const bearerScheme = "bearer"

func (h *Handler) bearer(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		vals := r.Header.Values("Authorization")
		if len(vals) != 1 {
			writeErr(w, http.StatusUnauthorized, "unauthorized", codeUnauthorized)

			return
		}

		got, ok := parseBearer(vals[0])
		if !ok || !h.tokenMatches(got) {
			writeErr(w, http.StatusUnauthorized, "unauthorized", codeUnauthorized)

			return
		}

		next.ServeHTTP(w, r)
	})
}

func parseBearer(header string) (string, bool) {
	scheme, token, ok := strings.Cut(header, " ")
	if !ok || !strings.EqualFold(scheme, bearerScheme) || token == "" {
		return "", false
	}

	return token, true
}

func (h *Handler) tokenMatches(got string) bool {
	if !h.hasToken || got == "" {
		return false
	}

	sumGot := sha256.Sum256([]byte(got))

	var eq bool

	subtle.WithDataIndependentTiming(func() {
		eq = subtle.ConstantTimeCompare(h.tokenHash[:], sumGot[:]) == 1
	})

	return eq
}
