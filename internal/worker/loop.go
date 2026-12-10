package worker

import (
	"context"
	"errors"
	"time"

	"go.uber.org/zap"

	"github.com/flexer2006/hopper/internal/deliver"
	"github.com/flexer2006/hopper/internal/domain"
)

type Delivery interface {
	Body() []byte
	Ack() error
	Nack(requeue bool) error
}

type ParseFunc func(body []byte) (string, error)

type AuxiliaryDLQ interface {
	PublishGhostDLQ(ctx context.Context, jobID string) error
	PublishMalformedDLQ(ctx context.Context, raw []byte) error
}

type Worker struct {
	aux     AuxiliaryDLQ
	deliver *deliver.Service
	parse   ParseFunc
	log     *zap.Logger
	budget  time.Duration
}

type Config struct {
	Now                            func() time.Time
	ParseEnqueue                   ParseFunc
	WorkerID                       string
	AttemptBudget                  time.Duration
	OutcomeTimeout, ConfirmTimeout time.Duration
}

const defaultBudget = 25 * time.Second

func New(
	jobs deliver.Jobs,
	client deliver.HTTP,
	pub deliver.OutboxPublisher,
	aux AuxiliaryDLQ,
	log *zap.Logger,
	cfg Config,
) *Worker {
	if log == nil {
		log = zap.NewNop()
	}

	budget := cfg.AttemptBudget
	if budget <= 0 {
		budget = defaultBudget
	}

	svc := deliver.NewService(jobs, client, pub, log, deliver.Config{
		Now:            cfg.Now,
		WorkerID:       cfg.WorkerID,
		OutcomeTimeout: cfg.OutcomeTimeout,
		ConfirmTimeout: cfg.ConfirmTimeout,
	})

	return new(Worker{
		deliver: svc,
		aux:     aux,
		parse:   cfg.ParseEnqueue,
		log:     log,
		budget:  budget,
	})
}

func (w *Worker) Process(ctx context.Context, msg Delivery) error {
	if w == nil || w.deliver == nil || w.parse == nil || msg == nil {
		return ErrUnconfigured
	}

	id, parseErr := w.parse(msg.Body())
	if parseErr != nil {
		return w.publishMalformed(ctx, msg)
	}

	_, err := w.deliver.Deliver(ctx, id)
	if err != nil {
		if errors.Is(err, domain.ErrNotFound) {
			return w.publishGhost(ctx, msg, id)
		}

		return err
	}

	return msg.Ack()
}

func (w *Worker) publishMalformed(ctx context.Context, msg Delivery) error {
	if w.aux == nil {
		return ErrAuxiliary
	}

	err := w.aux.PublishMalformedDLQ(ctx, msg.Body())
	if err != nil {
		return err
	}

	return msg.Ack()
}

func (w *Worker) publishGhost(ctx context.Context, msg Delivery, id string) error {
	if w.aux == nil {
		return ErrAuxiliary
	}

	err := w.aux.PublishGhostDLQ(ctx, id)
	if err != nil {
		return err
	}

	return msg.Ack()
}
