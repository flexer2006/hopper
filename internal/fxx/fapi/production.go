package fapi

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"time"

	"go.uber.org/fx"
	"go.uber.org/zap"

	"github.com/flexer2006/hopper/internal/broker"
	"github.com/flexer2006/hopper/internal/dispatch"
	"github.com/flexer2006/hopper/internal/enqueue"
	"github.com/flexer2006/hopper/internal/fxx"
	"github.com/flexer2006/hopper/internal/httpapi"
	"github.com/flexer2006/hopper/internal/persist"
	"github.com/flexer2006/hopper/internal/platform"
	"github.com/flexer2006/hopper/internal/query"
	"github.com/flexer2006/hopper/internal/replay"
)

type (
	mongoChecker struct{ store *persist.Store }
	amqpChecker  struct{ session *broker.Session }
)

const healthProbeTimeout = 5 * time.Second

var errHealthStatus = errors.New("api health check failed")

func Production() fx.Option {
	return fx.Options(
		fx.Decorate(fxx.ValidateInfrastructure),
		fx.Provide(fxx.OpenStore),
		fx.Provide(openBroker),
		bindPorts(),
	)
}

func CheckHealth(ctx context.Context) error {
	cfg, err := platform.Load()
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}

	return CheckHealthAddr(ctx, cfg.HTTPAddr)
}

func CheckHealthAddr(ctx context.Context, addr string) error {
	targetURL, err := healthURLFromAddr(addr)
	if err != nil {
		return err
	}

	probeCtx, cancel := context.WithTimeout(ctx, healthProbeTimeout)
	defer cancel()

	req, err := http.NewRequestWithContext(probeCtx, http.MethodGet, targetURL, http.NoBody)
	if err != nil {
		return fmt.Errorf("health request: %w", err)
	}

	client := &http.Client{Timeout: healthProbeTimeout}

	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("health probe: %w", err)
	}

	_, copyErr := io.Copy(io.Discard, resp.Body)
	closeErr := resp.Body.Close()

	bodyErr := errors.Join(copyErr, closeErr)
	if bodyErr != nil {
		return fmt.Errorf("read health response: %w", bodyErr)
	}

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%w: status %d", errHealthStatus, resp.StatusCode)
	}

	return nil
}

func bindPorts() fx.Option {
	return fx.Options(
		fx.Provide(func(s *persist.Store) dispatch.Jobs { return s }),
		fx.Provide(func(s *persist.Store) enqueue.Store { return s }),
		fx.Provide(func(s *persist.Store) query.Store { return s }),
		fx.Provide(func(s *persist.Store) replay.Store { return s }),
		fx.Provide(func(s *broker.Session) dispatch.Publisher { return s.Publisher() }),
		fx.Provide(fx.Annotate(mongoHealth, fx.ResultTags(`group:"health"`))),
		fx.Provide(fx.Annotate(amqpHealth, fx.ResultTags(`group:"health"`))),
	)
}

func openBroker(lc fx.Lifecycle, cfg *platform.Config, log *zap.Logger) *broker.Session {
	return fxx.OpenBrokerSession(lc, cfg, log, fxx.BrokerOptions{})
}

func healthURLFromAddr(addr string) (string, error) {
	if addr == "" {
		addr = platform.DefaultHTTPAddr
	}

	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return "", fmt.Errorf("parse http_addr %q: %w", addr, err)
	}

	switch host {
	case "", "0.0.0.0":
		host = "127.0.0.1"
	case "::":
		host = "::1"
	}

	probeURL := url.URL{
		Scheme: "http",
		Host:   net.JoinHostPort(host, port),
		Path:   "/healthz",
	}

	return probeURL.String(), nil
}

func (c *mongoChecker) Name() string { return "mongo" }

func (c *mongoChecker) Check(ctx context.Context) error {
	if c == nil {
		return persist.ErrNotOpen
	}

	return fxx.CheckMongo(ctx, c.store)
}

func (c *amqpChecker) Name() string { return "amqp" }

func (c *amqpChecker) Check(_ context.Context) error {
	if c == nil {
		return broker.ErrUnavailable
	}

	return fxx.CheckAMQP(c.session)
}

func mongoHealth(s *persist.Store) httpapi.Checker {
	return &mongoChecker{store: s}
}

func amqpHealth(s *broker.Session) httpapi.Checker {
	return &amqpChecker{session: s}
}
