package httpapi

import (
	"crypto/sha256"
	jsonv2 "encoding/json/v2"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	"go.uber.org/zap"

	"github.com/flexer2006/hopper/internal/enqueue"
	"github.com/flexer2006/hopper/internal/query"
	"github.com/flexer2006/hopper/internal/replay"
)

type Handler struct {
	limit               *limiter
	log                 *zap.Logger
	enqueue             *enqueue.Service
	query               *query.Service
	replay              *replay.Service
	healthCache         *healthState
	createUnmarshalOpts jsonv2.Options
	checks              []Checker
	writeBudget         time.Duration
	maxBody             int
	maxPayload          int
	maxDepth            int
	xffHops             int
	tokenHash           [sha256.Size]byte
	hasToken            bool
}

type Options struct {
	Replay          *replay.Service
	Log             *zap.Logger
	Now             func() time.Time
	Enqueue         *enqueue.Service
	Query           *query.Service
	Token           string
	Checks          []Checker
	RateLimitBurst  int
	MaxRequestBytes int
	MaxPayloadBytes int
	JSONMaxDepth    int
	RateLimitRPM    int
	WriteBudget     time.Duration
	TrustXFFHops    int
}

const (
	defaultWriteBudget = 10 * time.Second
	maxIdempotencyKey  = 256
	statusDeadQ        = "dead"
	listStatusKey      = "status"
)

func New(opts Options) http.Handler {
	log := opts.Log
	if log == nil {
		log = zap.NewNop()
	}

	now := opts.Now
	if now == nil {
		now = func() time.Time { return time.Now().UTC() }
	}

	writeBudget := opts.WriteBudget
	if writeBudget <= 0 {
		writeBudget = defaultWriteBudget
	}

	maxBody := opts.MaxRequestBytes
	if maxBody < 1 {
		maxBody = defaultMaxRequestBytes
	}

	maxPayload := opts.MaxPayloadBytes
	if maxPayload < 1 {
		maxPayload = defaultMaxPayloadBytes
	}

	maxDepth := opts.JSONMaxDepth
	if maxDepth < 1 {
		maxDepth = defaultJSONMaxDepth
	}

	rpm := opts.RateLimitRPM
	if rpm < 1 {
		rpm = defaultRateRPM
	}

	burst := opts.RateLimitBurst
	if burst < 1 {
		burst = defaultRateBurst
	}

	tokenHash, hasToken := hashToken(opts.Token)

	handler := new(Handler{
		log:         log,
		enqueue:     opts.Enqueue,
		query:       opts.Query,
		replay:      opts.Replay,
		limit:       newLimiter(rpm, burst, now),
		healthCache: newHealthState(now),
		createUnmarshalOpts: jsonv2.JoinOptions(
			jsonv2.RejectUnknownMembers(true),
			jsonv2.WithUnmarshalers(jsonv2.UnmarshalFromFunc(unmarshalStrictIntPtr)),
		),
		writeBudget: writeBudget,
		checks:      opts.Checks,
		maxBody:     maxBody,
		maxPayload:  maxPayload,
		maxDepth:    maxDepth,
		xffHops:     opts.TrustXFFHops,
		tokenHash:   tokenHash,
		hasToken:    hasToken,
	})

	return newRouter(handler)
}

func hashToken(token string) ([sha256.Size]byte, bool) {
	if token == "" {
		return [sha256.Size]byte{}, false
	}

	return sha256.Sum256([]byte(token)), true
}

func newRouter(handler *Handler) http.Handler {
	mux := chi.NewRouter()
	mux.Use(handler.recoverer)
	mux.NotFound(func(w http.ResponseWriter, _ *http.Request) {
		writeErr(w, http.StatusNotFound, "not found", codeNotFound)
	})
	mux.MethodNotAllowed(func(w http.ResponseWriter, _ *http.Request) {
		writeErr(w, http.StatusMethodNotAllowed, "method not allowed", codeValidation)
	})
	mux.Get("/healthz", handler.health)
	mux.Route("/v1", func(r chi.Router) {
		r.Use(handler.rateLimit)
		r.Use(handler.bearer)
		r.Post("/jobs", handler.createJob)
		r.Get("/jobs", handler.listJobs)
		r.Get("/jobs/{id}", handler.getJob)
		r.Post("/jobs/{id}/replay", handler.replayJob)
	})

	return mux
}
