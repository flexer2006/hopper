package platform

import (
	"errors"
	"fmt"
	"os"
	"slices"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"golang.org/x/sys/unix"
)

type redactingCore struct {
	inner       zapcore.Core
	sensitiveNS bool
}

const redactedLogValue = "[REDACTED]"

func NewLogger(cfg *Config) (*zap.Logger, error) {
	return NewLoggerWithWriter(cfg, nil)
}

func NewLoggerWithWriter(cfg *Config, ws zapcore.WriteSyncer) (*zap.Logger, error) {
	level := zapcore.InfoLevel

	if cfg != nil && cfg.LogLevel != "" {
		parsed, err := zapcore.ParseLevel(cfg.LogLevel)
		if err != nil {
			return nil, fmt.Errorf("parse log_level: %w", err)
		}

		level = parsed
	}

	encCfg := zap.NewProductionEncoderConfig()
	if cfg != nil && cfg.LogStackTraces {
		zcfg := zap.NewProductionConfig()
		encCfg = zcfg.EncoderConfig
	}

	if ws != nil {
		core := &redactingCore{
			inner: zapcore.NewCore(zapcore.NewJSONEncoder(encCfg), zapcore.Lock(ws), level),
		}
		stackLevel := zapcore.InvalidLevel
		if cfg != nil && cfg.LogStackTraces {
			stackLevel = zapcore.ErrorLevel
		}

		return zap.New(core, zap.AddCaller(), zap.AddStacktrace(stackLevel)), nil
	}

	zcfg := zap.NewProductionConfig()
	zcfg.Level = zap.NewAtomicLevelAt(level)
	zcfg.Encoding = "json"
	zcfg.DisableStacktrace = cfg == nil || !cfg.LogStackTraces
	zcfg.Sampling = nil
	zcfg.OutputPaths = []string{"stdout"}
	zcfg.ErrorOutputPaths = []string{"stderr"}

	log, err := zcfg.Build(zap.WrapCore(func(core zapcore.Core) zapcore.Core {
		return &redactingCore{inner: core}
	}))
	if err != nil {
		return nil, fmt.Errorf("build logger: %w", err)
	}

	return log, nil
}

func SyncLogger(log *zap.Logger) {
	if log == nil {
		return
	}

	err := log.Sync()
	if err != nil &&
		!errors.Is(err, unix.EINVAL) &&
		!errors.Is(err, unix.ENOTTY) &&
		!errors.Is(err, unix.EBADF) {
		_, _ = os.Stderr.WriteString("hopper: logger sync: " + err.Error() + "\n")
	}
}

func (c *redactingCore) Level() zapcore.Level {
	return zapcore.LevelOf(c.inner)
}

func (c *redactingCore) Enabled(level zapcore.Level) bool {
	return c.inner.Enabled(level)
}

func (c *redactingCore) With(fields []zapcore.Field) zapcore.Core {
	sanitized, nextSensitive := c.sanitizeFields(fields)

	return &redactingCore{
		inner:       c.inner.With(sanitized),
		sensitiveNS: nextSensitive,
	}
}

func (c *redactingCore) Check(entry zapcore.Entry, checked *zapcore.CheckedEntry) *zapcore.CheckedEntry {
	if c.Enabled(entry.Level) {
		return checked.AddCore(entry, c)
	}

	return checked
}

func (c *redactingCore) Write(entry zapcore.Entry, fields []zapcore.Field) error {
	sanitized, _ := c.sanitizeFields(fields)

	err := c.inner.Write(entry, sanitized)
	if err != nil {
		return fmt.Errorf("write log entry: %w", err)
	}

	return nil
}

func (c *redactingCore) Sync() error {
	err := c.inner.Sync()
	if err != nil {
		return fmt.Errorf("sync log core: %w", err)
	}

	return nil
}

func (c *redactingCore) sanitizeFields(fields []zapcore.Field) ([]zapcore.Field, bool) {
	if len(fields) == 0 {
		return nil, c.sensitiveNS
	}

	if !c.sensitiveNS && !slices.ContainsFunc(fields, fieldNeedsSanitize) {
		return fields, false
	}

	sensitive := c.sensitiveNS
	out := make([]zapcore.Field, 0, len(fields))

	for _, field := range fields {
		if field.Type == zapcore.NamespaceType {
			if isSensitiveLogKey(field.Key) {
				sensitive = true
			}

			out = append(out, field)

			continue
		}

		if sensitive || isSensitiveLogKey(field.Key) {
			out = append(out, zap.String(field.Key, redactedLogValue))

			continue
		}

		out = append(out, field)
	}

	return out, sensitive
}

func fieldNeedsSanitize(field zapcore.Field) bool {
	return field.Type == zapcore.NamespaceType || isSensitiveLogKey(field.Key)
}

func isSensitiveLogKey(key string) bool {
	sensitiveSubstrings := [...]string{
		"token",
		"secret",
		"password",
		"authorization",
		"api_key",
		"apikey",
		"credential",
		"cookie",
		"payload",
		"body",
		"uri",
		"dsn",
	}

	for _, sub := range sensitiveSubstrings {
		if containsASCIIFold(key, sub) {
			return true
		}
	}

	return false
}

func containsASCIIFold(text, substr string) bool {
	subLen := len(substr)
	if subLen == 0 {
		return true
	}

	if len(text) < subLen {
		return false
	}

	for i := 0; i <= len(text)-subLen; i++ {
		if equalASCIIFoldAt(text, substr, i) {
			return true
		}
	}

	return false
}

func equalASCIIFoldAt(text, substr string, offset int) bool {
	for j := range len(substr) {
		ch := text[offset+j]
		if ch >= 'A' && ch <= 'Z' {
			ch += 'a' - 'A'
		}

		if ch != substr[j] {
			return false
		}
	}

	return true
}
