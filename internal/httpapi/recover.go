package httpapi

import (
	"errors"
	"fmt"
	"net/http"
	"path/filepath"
	"runtime"
	"strings"

	"go.uber.org/zap"
)

const (
	panicSkipFrames = 2
	maxPanicFrames  = 16
)

func (h *Handler) recoverer(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			rec := recover()
			if rec == nil {
				return
			}

			err, ok := rec.(error)
			if ok && errors.Is(err, http.ErrAbortHandler) {
				panic(rec)
			}

			h.log.Error(
				"http panic",
				zap.String("panic_type", fmt.Sprintf("%T", rec)),
				zap.String("panic_site", panicSite()),
			)
			writeErr(w, http.StatusInternalServerError, "internal error", codeInternal)
		}()

		next.ServeHTTP(w, r)
	})
}

func panicSite() string {
	var pcs [maxPanicFrames]uintptr

	count := runtime.Callers(panicSkipFrames, pcs[:])
	frames := runtime.CallersFrames(pcs[:count])

	for {
		frame, more := frames.Next()
		if !strings.HasPrefix(frame.Function, "runtime.") &&
			!strings.Contains(frame.Function, "httpapi.panicSite") &&
			!strings.Contains(frame.Function, "(*Handler).recoverer") {
			return fmt.Sprintf("%s:%d", filepath.Base(frame.File), frame.Line)
		}

		if !more {
			break
		}
	}

	return "unknown"
}

func zapJobID(id string) zap.Field { return zap.String("job_id", id) }
