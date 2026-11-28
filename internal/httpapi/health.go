package httpapi

import (
	"context"
	"maps"
	"net/http"
	"sync"
	"time"
)

type Checker interface {
	Name() string
	Check(ctx context.Context) error
}

type healthState struct {
	now      func() time.Time
	inFlight *healthFlight
	cached   healthSnapshot
	mu       sync.Mutex
}

type healthResult struct {
	body   healthBody
	status int
}

type healthFlight struct {
	done chan struct{}
	res  healthResult
}

type healthSnapshot struct {
	at    time.Time
	res   healthResult
	valid bool
}

const (
	checkMongo         = "mongo"
	checkAMQP          = "amqp"
	checkUp            = "up"
	checkDown          = "down"
	statusOK           = "ok"
	statusUnavail      = "unavailable"
	healthProbeTimeout = 2 * time.Second
	healthCacheTTL     = time.Second
)

func newHealthState(now func() time.Time) *healthState {
	return new(healthState{
		now:      now,
		mu:       sync.Mutex{},
		inFlight: nil,
		cached: healthSnapshot{
			at:    time.Time{},
			res:   healthResult{body: healthBody{Status: "", Checks: nil}, status: 0},
			valid: false,
		},
	})
}

func (h *Handler) health(w http.ResponseWriter, r *http.Request) {
	res := h.probeHealth(r.Context())
	writeJSON(w, res.status, res.body)
}

func (h *Handler) probeHealth(ctx context.Context) healthResult {
	state := h.healthCache
	state.mu.Lock()

	now := state.now()
	if state.cached.valid && now.Sub(state.cached.at) < healthCacheTTL {
		res := cloneHealthResult(state.cached.res)
		state.mu.Unlock()

		return res
	}

	if state.inFlight != nil {
		flight := state.inFlight
		state.mu.Unlock()

		select {
		case <-flight.done:
			return cloneHealthResult(flight.res)
		case <-ctx.Done():
			return healthResult{body: downHealthBody(), status: http.StatusServiceUnavailable}
		}
	}

	flight := new(healthFlight{
		done: make(chan struct{}),
		res:  healthResult{body: healthBody{Status: "", Checks: nil}, status: 0},
	})
	state.inFlight = flight
	state.mu.Unlock()

	res := runHealthChecks(ctx, h.checks)

	state.mu.Lock()
	flight.res = res
	state.inFlight = nil

	if ctx.Err() == nil {
		state.cached = healthSnapshot{
			at:    state.now(),
			res:   cloneHealthResult(res),
			valid: true,
		}
	}

	close(flight.done)
	state.mu.Unlock()

	return cloneHealthResult(res)
}

func runHealthChecks(ctx context.Context, registered []Checker) healthResult {
	names := [...]string{checkMongo, checkAMQP}
	checks := map[string]string{
		checkMongo: checkDown,
		checkAMQP:  checkDown,
	}

	byName := make(map[string]Checker, len(registered))

	for _, chck := range registered {
		if chck == nil {
			continue
		}

		byName[chck.Name()] = chck
	}

	var passed [len(names)]bool
	var wg sync.WaitGroup

	for idx, name := range names {
		item, ok := byName[name]
		if !ok {
			continue
		}

		wg.Go(func() {
			passed[idx] = checkOne(ctx, item)
		})
	}

	wg.Wait()

	allUp := true

	for idx, name := range names {
		if !passed[idx] {
			allUp = false

			continue
		}

		checks[name] = checkUp
	}

	body := healthBody{Checks: checks, Status: statusUnavail}
	status := http.StatusServiceUnavailable

	if allUp {
		body.Status = statusOK
		status = http.StatusOK
	}

	return healthResult{body: body, status: status}
}

func checkOne(ctx context.Context, item Checker) bool {
	probeCtx, cancel := context.WithTimeout(ctx, healthProbeTimeout)
	defer cancel()

	return item.Check(probeCtx) == nil
}

func downHealthBody() healthBody {
	return healthBody{
		Status: statusUnavail,
		Checks: map[string]string{
			checkMongo: checkDown,
			checkAMQP:  checkDown,
		},
	}
}

func cloneHealthResult(src healthResult) healthResult {
	return healthResult{
		body: healthBody{
			Status: src.body.Status,
			Checks: maps.Clone(src.body.Checks),
		},
		status: src.status,
	}
}
