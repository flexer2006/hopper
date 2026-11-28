package platform_test

import (
	"bytes"
	"errors"
	"strings"
	"testing"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"golang.org/x/sys/unix"

	"github.com/flexer2006/hopper/internal/platform"
)

type failingSyncer struct {
	syncErr error
	buf     bytes.Buffer
}

func (f *failingSyncer) Write(p []byte) (int, error) { return f.buf.Write(p) }

func (f *failingSyncer) Sync() error { return f.syncErr }

func TestLoggerRedactsSensitiveFields(t *testing.T) {
	t.Parallel()

	var buf bytes.Buffer
	log, err := platform.NewLoggerWithWriter(&platform.Config{
		LogLevel:       "info",
		LogStackTraces: true,
	}, zapcore.AddSync(&buf))
	if err != nil {
		t.Fatalf("NewLoggerWithWriter() err = %v", err)
	}

	withSecrets := log.With(
		zap.String("Authorization", "Bearer top-secret-token"),
		zap.String("job_id", "job-42"),
	)
	withSecrets.Info("enqueued",
		zap.String("payload", `{"secret":"value"}`),
		zap.String("mongo_uri", "mongodb://user:pass@mongo:27017"),
		zap.Namespace("credentials"),
		zap.String("nested", "raw-value"),
	)

	logged := buf.String()
	for _, leaked := range [...]string{"top-secret-token", "raw-value", "mongodb://user:pass"} {
		if strings.Contains(logged, leaked) {
			t.Fatalf("logger leaked sensitive value %q: %s", leaked, logged)
		}
	}

	for _, want := range [...]string{"job-42", "[REDACTED]"} {
		if !strings.Contains(logged, want) {
			t.Fatalf("logged output missing %q: %s", want, logged)
		}
	}

	if _, badErr := platform.NewLogger(&platform.Config{LogLevel: "bogus"}); badErr == nil {
		t.Fatal("expected error for invalid log_level")
	}
}

func TestSyncLogger(t *testing.T) {
	t.Parallel()

	platform.SyncLogger(nil)

	for _, syncErr := range [...]error{nil, unix.EINVAL, unix.ENOTTY, unix.EBADF, errors.New("sync io failure")} {
		ws := &failingSyncer{syncErr: syncErr}
		log, err := platform.NewLoggerWithWriter(&platform.Config{}, ws)
		if err != nil {
			t.Fatalf("NewLoggerWithWriter() err = %v", err)
		}

		platform.SyncLogger(log)
	}
}
