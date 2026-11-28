package deliver

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"go.uber.org/zap"

	"github.com/flexer2006/hopper/internal/dispatch"
	"github.com/flexer2006/hopper/internal/domain"
)

type OutboxPublisher interface {
	Publish(ctx context.Context, in dispatch.Intent) error
}

type Config struct {
	Now            func() time.Time
	WorkerID       string
	OutcomeTimeout time.Duration
	ConfirmTimeout time.Duration
}

type Result struct {
	Outcome string
	Cycle   int
	Attempt int
	Skipped bool
}

type Service struct {
	jobs           Jobs
	http           HTTP
	pub            OutboxPublisher
	log            *zap.Logger
	now            func() time.Time
	workerID       string
	outcomeTimeout time.Duration
	confirmTimeout time.Duration
}

const (
	defaultWorkerID = "worker"
	outcomeSuccess  = "success"
	outcomeCap      = "delivery_cap"
	outcomeSkipHTTP = "skip_http"
)

func NewService(jobs Jobs, client HTTP, pub OutboxPublisher, log *zap.Logger, cfg Config) *Service {
	if log == nil {
		log = zap.NewNop()
	}

	now := cfg.Now
	if now == nil {
		now = func() time.Time { return time.Now().UTC() }
	}

	workerID := cfg.WorkerID
	if workerID == "" {
		workerID = defaultWorkerID
	}

	svc := new(Service{
		jobs:           jobs,
		http:           client,
		pub:            pub,
		log:            log,
		now:            now,
		workerID:       workerID,
		outcomeTimeout: cfg.OutcomeTimeout,
		confirmTimeout: cfg.ConfirmTimeout,
	})

	return svc
}

func (s *Service) Deliver(ctx context.Context, id string) (Result, error) {
	if s == nil || s.jobs == nil || s.http == nil {
		return Result{}, ErrUnconfigured
	}

	out, err := s.jobs.Claim(ctx, ClaimIn{ID: id, WorkerID: s.workerID})
	if err != nil {
		if errors.Is(err, domain.ErrDeliveryCap) {
			if out.CapIntent != nil {
				s.publishIntent(ctx, out.CapIntent)
			}

			return Result{Outcome: outcomeCap, Cycle: out.Cycle, Attempt: out.Attempt, Skipped: true}, nil
		}

		if isSkipClaimErr(err) {
			return Result{Outcome: "", Cycle: out.Cycle, Attempt: out.Attempt, Skipped: true}, nil
		}

		return Result{}, err
	}

	job := snapshot(&out)

	if out.PayloadErr != nil {
		payloadErr := out.PayloadErr
		if !errors.Is(payloadErr, ErrMalformedPayload) {
			payloadErr = fmt.Errorf("%w: %w", ErrMalformedPayload, payloadErr)
		}

		return s.deliverOutcome(
			ctx,
			&out,
			job,
			domain.OutcomeFailure,
			ClassifyLocal(payloadErr),
			payloadErr.Error(),
			0,
			0,
		)
	}

	skipErr := job.AssertHTTPAllowed()
	if errors.Is(skipErr, domain.ErrSkipHTTP) {
		return Result{Outcome: outcomeSkipHTTP, Cycle: out.Cycle, Attempt: out.Attempt, Skipped: true}, nil
	}

	if skipErr != nil {
		return Result{}, skipErr
	}

	started := s.now()
	res, postErr := s.http.Post(ctx, HTTPRequest{
		Payload: out.Payload,
		Target:  out.Target,
		JobID:   out.ID,
		Cycle:   out.Cycle,
		Attempt: out.Attempt,
	})

	duration := max(int(s.now().Sub(started).Milliseconds()), 0)
	if postErr != nil {
		return s.deliverOutcome(
			ctx,
			&out,
			job,
			domain.OutcomeFailure,
			ClassifyLocal(postErr),
			postErr.Error(),
			0,
			duration,
		)
	}

	kind, class, detail := ClassifyPost(res, nil)

	return s.deliverOutcome(ctx, &out, job, kind, class, detail, res.StatusCode, duration)
}

func (s *Service) deliverOutcome(
	ctx context.Context,
	out *ClaimOut,
	job *domain.Job,
	kind domain.Outcome,
	class domain.FailureClass,
	detail string,
	statusCode int,
	duration int,
) (Result, error) {
	var (
		outcome string
		in      OutcomeIn
	)

	if kind == domain.OutcomeSuccess {
		row := domain.Attempt{
			At:           s.now(),
			Error:        "",
			Outcome:      domain.OutcomeSuccess,
			FailureClass: "",
			Cycle:        0,
			Number:       0,
			DurationMS:   duration,
			StatusCode:   statusCode,
		}

		recErr := job.RecordSuccess(&row)
		if recErr != nil {
			return Result{}, recErr
		}

		outcome = outcomeSuccess
		in = successOutcomeIn(out, &row, job)
	} else {
		row := domain.Attempt{
			At:           s.now(),
			Error:        domain.TruncateRunes(detail, domain.MaxErrorRunes),
			Outcome:      domain.OutcomeFailure,
			FailureClass: class,
			Cycle:        0,
			Number:       0,
			DurationMS:   duration,
			StatusCode:   statusCode,
		}

		route, recErr := job.RecordFailure(&row)
		if recErr != nil {
			return Result{}, recErr
		}

		outcome = string(row.FailureClass)
		in = failOutcomeIn(out, &row, route, job)
	}

	commitErr := s.commitOutcome(ctx, &in)
	if commitErr != nil {
		return Result{}, commitErr
	}

	s.log.Info("delivery",
		zap.String("job_id", out.ID),
		zap.Int("cycle", out.Cycle),
		zap.Int("attempt", out.Attempt),
		zap.String("outcome", outcome),
	)

	return Result{
		Outcome: outcome,
		Cycle:   out.Cycle,
		Attempt: out.Attempt,
		Skipped: false,
	}, nil
}

func (s *Service) commitOutcome(ctx context.Context, in *OutcomeIn) error {
	intent, err := s.commitOnly(ctx, in)
	if err != nil {
		return err
	}

	s.publishIntent(ctx, &intent)

	return nil
}

func (s *Service) commitOnly(ctx context.Context, in *OutcomeIn) (dispatch.Intent, error) {
	if s.outcomeTimeout > 0 {
		var cancel context.CancelFunc

		ctx, cancel = context.WithTimeout(ctx, s.outcomeTimeout)
		defer cancel()
	}

	return s.jobs.CommitOutcome(ctx, *in)
}

func (s *Service) publishIntent(ctx context.Context, intent *dispatch.Intent) {
	if s.pub == nil || intent == nil || intent.ID == "" {
		return
	}

	if s.confirmTimeout > 0 {
		var cancel context.CancelFunc

		ctx, cancel = context.WithTimeout(ctx, s.confirmTimeout)
		defer cancel()
	}

	pubErr := s.pub.Publish(ctx, *intent)
	if pubErr != nil {
		s.log.Warn("outbox publish",
			zap.String("job_id", intent.ID),
			zap.Int("generation", intent.Generation),
			zap.String("kind", intent.Kind),
			zap.Error(pubErr),
		)
	}
}

func isSkipClaimErr(err error) bool {
	return errors.Is(err, ErrNotDue) ||
		errors.Is(err, ErrLeaseHeld) ||
		errors.Is(err, ErrTerminal) ||
		errors.Is(err, ErrNotRunning) ||
		errors.Is(err, ErrClaimLost)
}

func snapshot(out *ClaimOut) *domain.Job {
	return new(domain.Job{
		Attempts:       slices.Clone(out.Attempts),
		ID:             out.ID,
		Target:         out.Target,
		Type:           domain.TypeHTTPPost,
		Status:         domain.StatusRunning,
		Cycle:          out.Cycle,
		AttemptsDone:   out.Attempt - 1,
		DeliveryStarts: 0,
		MaxAttempts:    out.MaxAttempts,
		ReplayCount:    0,
	})
}

func successOutcomeIn(out *ClaimOut, row *domain.Attempt, job *domain.Job) OutcomeIn {
	return OutcomeIn{
		Attempts:     []domain.Attempt{*row},
		ID:           out.ID,
		FenceToken:   out.FenceToken,
		Queue:        "",
		Status:       domain.StatusSucceeded,
		DelaySeconds: 0,
		AttemptsDone: job.AttemptsDone,
		Cycle:        out.Cycle,
		Generation:   out.Generation,
	}
}

func failOutcomeIn(out *ClaimOut, row *domain.Attempt, route domain.Route, job *domain.Job) OutcomeIn {
	return OutcomeIn{
		Attempts:     []domain.Attempt{*row},
		ID:           out.ID,
		FenceToken:   out.FenceToken,
		Queue:        route.Queue,
		Status:       route.Status,
		DelaySeconds: route.DelaySeconds,
		AttemptsDone: job.AttemptsDone,
		Cycle:        out.Cycle,
		Generation:   out.Generation,
	}
}
