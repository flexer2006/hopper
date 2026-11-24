package fboot_test

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"go.uber.org/fx"
	"go.uber.org/goleak"

	"github.com/flexer2006/hopper/internal/fxx/fboot"
	"github.com/flexer2006/hopper/internal/platform"
	"github.com/flexer2006/hopper/internal/testutil"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

func TestNewAppUsesPickedStopTimeoutOnValidConfig(t *testing.T) {
	path := filepath.Join(t.TempDir(), "hopper.yaml")
	body := testutil.MinimalYAML(testutil.ValidToken()) + "api_shutdown_timeout: 6s\n"
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}

	t.Setenv(platform.ConfigFileEnv, path)

	var got *platform.Config

	app := fboot.NewApp(
		10*time.Second,
		platform.APIStopTimeout,
		fx.Options(),
		fx.NopLogger,
		fx.Populate(&got),
	)
	if err := app.Err(); err != nil {
		t.Fatalf("app.Err() = %v", err)
	}

	if app.StopTimeout() != 6*time.Second {
		t.Fatalf("StopTimeout() = %s, want 6s", app.StopTimeout())
	}

	if got == nil || got.APIShutdownTimeout != 6*time.Second {
		t.Fatalf("populated config = %+v", got)
	}
}

func TestNewAppFallsBackStopTimeoutAndSurfacesLoadError(t *testing.T) {
	t.Setenv(platform.ConfigFileEnv, "")

	app := fboot.NewApp(
		12*time.Second,
		platform.APIStopTimeout,
		fx.Options(),
		fx.NopLogger,
		fx.Invoke(func(_ *platform.Config) {}),
	)

	if app.StopTimeout() != 12*time.Second {
		t.Fatalf("StopTimeout() = %s, want fallback 12s", app.StopTimeout())
	}

	if !errors.Is(app.Err(), platform.ErrConfig) {
		t.Fatalf("app.Err() = %v, want ErrConfig", app.Err())
	}
}

func TestNewProcessPropagatesExitCode(t *testing.T) {
	t.Parallel()

	app := fx.New(
		fx.StartTimeout(time.Second),
		fx.StopTimeout(time.Second),
		fx.NopLogger,
		fx.Invoke(func(s fx.Shutdowner) {
			go func() {
				if shutErr := s.Shutdown(fx.ExitCode(1)); shutErr != nil {
					t.Error(shutErr)
				}
			}()
		}),
	)

	err := platform.RunProcessWithContext(t.Context(), "test", fboot.NewProcess(app))
	if !errors.Is(err, platform.ErrExitCode) {
		t.Fatalf("RunProcessWithContext() = %v, want ErrExitCode", err)
	}
}
