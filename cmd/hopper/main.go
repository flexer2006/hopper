package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/flexer2006/hopper/internal/fxx/fapi"
	"github.com/flexer2006/hopper/internal/fxx/fworker"
)

const (
	modeAPI       = "api"
	modeWorker    = "worker"
	modeHealth    = "health"
	healthTimeout = 5 * time.Second
	exitFailure   = 1
	usageText     = "Usage: hopper <api|worker|health <api|worker>>\n"
)

var errInvalidMode = errors.New("invalid process mode")

func main() {
	err := run(os.Args[1:])
	if err != nil {
		_, _ = os.Stderr.WriteString("hopper: " + err.Error() + "\n")
		os.Exit(exitFailure)
	}
}

func run(args []string) error {
	if len(args) == 1 {
		switch args[0] {
		case "-h", "--help", "help":
			_, err := os.Stderr.WriteString(usageText)
			if err != nil {
				return fmt.Errorf("write usage: %w", err)
			}

			return nil

		case modeAPI:
			return fapi.Run()

		case modeWorker:
			return fworker.Run()
		}
	}

	if len(args) == 2 && args[0] == modeHealth {
		return runHealth(args[1])
	}

	return fmt.Errorf("%w: %v", errInvalidMode, args)
}

func runHealth(target string) error {
	ctx, cancel := context.WithTimeout(context.Background(), healthTimeout)
	defer cancel()

	switch target {
	case modeAPI:
		return fapi.CheckHealth(ctx)

	case modeWorker:
		return fworker.CheckHealth(ctx)

	default:
		return fmt.Errorf("%w: %q", errInvalidMode, target)
	}
}
