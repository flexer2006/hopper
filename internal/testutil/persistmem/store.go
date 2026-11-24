package persistmem

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/flexer2006/hopper/internal/deliver"
	"github.com/flexer2006/hopper/internal/dispatch"
	"github.com/flexer2006/hopper/internal/domain"
	"github.com/flexer2006/hopper/internal/enqueue"
	"github.com/flexer2006/hopper/internal/persist"
	"github.com/flexer2006/hopper/internal/query"
	"github.com/flexer2006/hopper/internal/replay"
)

type Store struct {
	now      func() time.Time
	newFence func() (string, error)
	docs     map[string]jobDoc
	keys     map[string]string
	lease    time.Duration
	mu       sync.Mutex
}

const (
	defaultLease       = 30 * time.Second
	maxClaimedBy       = 128
	maxReplayBy        = 128
	fenceBytes         = 16
	dispatchHistoryCap = 50
	replayHistoryCap   = 20
	defaultScanLimit   = 64
	maxScanLimit       = 256
	dlqReasonExhausted = "attempts_exhausted"
)

var (
	_ enqueue.Store = (*Store)(nil)
	_ query.Store   = (*Store)(nil)
	_ deliver.Jobs  = (*Store)(nil)
	_ dispatch.Jobs = (*Store)(nil)
	_ replay.Store  = (*Store)(nil)
)

func New(now func() time.Time, lease time.Duration) *Store {
	if now == nil {
		now = func() time.Time { return time.Now().UTC() }
	}

	if lease <= 0 {
		lease = defaultLease
	}

	return new(Store{
		now:      now,
		newFence: randomFence,
		docs:     make(map[string]jobDoc),
		keys:     make(map[string]string),
		lease:    lease,
		mu:       sync.Mutex{},
	})
}

func (s *Store) Insert(_ context.Context, rec enqueue.Record) error {
	doc, err := insertDoc(rec, s.now().UTC())
	if err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if _, ok := s.docs[doc.ID]; ok {
		return persist.ErrDuplicateKey
	}

	if _, ok := s.keys[doc.ProducerKey]; ok {
		return persist.ErrDuplicateKey
	}

	s.docs[doc.ID] = doc
	s.keys[doc.ProducerKey] = doc.ID

	return nil
}

func (s *Store) ByProducerKey(_ context.Context, key string) (enqueue.Existing, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	id, ok := s.keys[key]
	if !ok {
		return enqueue.Existing{}, persist.ErrNotFound
	}

	doc := s.docs[id]

	return doc.existing(), nil
}

func (s *Store) Get(_ context.Context, id string) (query.Job, error) {
	s.mu.Lock()
	doc, ok := s.docs[id]
	s.mu.Unlock()

	if !ok {
		return query.Job{}, persist.ErrNotFound
	}

	return doc.queryJob()
}

func (s *Store) Claim(_ context.Context, in deliver.ClaimIn) (deliver.ClaimOut, error) {
	err := validateClaim(in)
	if err != nil {
		return deliver.ClaimOut{}, err
	}

	fence, fenceErr := s.newFence()
	if fenceErr != nil {
		return deliver.ClaimOut{}, fenceErr
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	doc, ok := s.docs[in.ID]
	if !ok {
		return deliver.ClaimOut{}, persist.ErrNotFound
	}

	now := s.now().UTC()
	if doc.Status == string(domain.StatusQueued) && isDue(&doc, now) && underStartCap(&doc) {
		applyClaim(&doc, now, s.lease, fence, in.WorkerID)
		s.docs[in.ID] = doc

		return runningClaim(&doc), nil
	}

	if doc.Status == string(domain.StatusQueued) && isDue(&doc, now) && !underStartCap(&doc) {
		applyCapDead(&doc, now)
		s.docs[in.ID] = doc
		intent := doc.intent()

		return deliver.ClaimOut{
			Payload:     nil,
			PayloadErr:  nil,
			CapIntent:   &intent,
			Attempts:    nil,
			Target:      "",
			FenceToken:  "",
			ID:          "",
			Status:      "",
			Cycle:       0,
			Attempt:     0,
			MaxAttempts: 0,
			Generation:  0,
		}, domain.ErrDeliveryCap
	}

	return deliver.ClaimOut{}, classifySkip(&doc, now)
}

func (s *Store) CommitOutcome(_ context.Context, in deliver.OutcomeIn) (dispatch.Intent, error) {
	err := validateOutcome(in)
	if err != nil {
		return dispatch.Intent{}, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	doc, ok := s.docs[in.ID]
	if !ok {
		return dispatch.Intent{}, persist.ErrStaleFence
	}

	if doc.Status != string(domain.StatusRunning) ||
		doc.FenceToken != in.FenceToken ||
		doc.Cycle != in.Cycle ||
		(in.Generation > 0 && doc.Dispatch.Generation != in.Generation) {
		return dispatch.Intent{}, persist.ErrStaleFence
	}

	applyOutcome(&doc, s.now().UTC(), in)
	s.docs[in.ID] = doc

	if in.Status == domain.StatusSucceeded {
		return dispatch.Intent{}, nil
	}

	return doc.intent(), nil
}

func (s *Store) MarkPublished(_ context.Context, id string, generation int) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	doc, ok := s.docs[id]
	if !ok {
		return dispatch.ErrNotFound
	}

	if doc.Dispatch.Generation != generation {
		return persist.ErrStaleGeneration
	}

	if doc.Dispatch.Status == dispatch.StatusPublished {
		return nil
	}

	if doc.Dispatch.Status != dispatch.StatusPending {
		return persist.ErrStaleGeneration
	}

	applyMarkPublished(&doc, s.now().UTC())
	s.docs[id] = doc

	return nil
}

func (s *Store) RecoverExpiredLease(_ context.Context, id string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	doc, ok := s.docs[id]
	if !ok {
		return false, nil
	}

	now := s.now().UTC()
	if !leaseExpired(&doc, now) {
		return false, nil
	}

	applyLeaseRecover(&doc, now)
	s.docs[id] = doc

	return true, nil
}

func (s *Store) Replay(_ context.Context, rec replay.Request) (replay.Result, error) {
	if rec.ID == "" {
		return replay.Result{}, persist.ErrInvalidID
	}

	if len(rec.By) > maxReplayBy {
		return replay.Result{}, persist.ErrWorkerID
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	doc, ok := s.docs[rec.ID]
	if !ok {
		return replay.Result{}, persist.ErrNotFound
	}

	if doc.Status != string(domain.StatusDead) {
		return replay.Result{}, persist.ErrReplayNotDead
	}

	if doc.ReplayCount >= domain.ReplayCap {
		return replay.Result{}, persist.ErrReplayCap
	}

	applyReplay(&doc, s.now().UTC(), rec.By)
	s.docs[rec.ID] = doc

	return replay.Result{
		ID:         doc.ID,
		Status:     domain.Status(doc.Status),
		Cycle:      doc.Cycle,
		Generation: doc.Dispatch.Generation,
		Accepted:   false,
	}, nil
}

func (s *Store) ListDead(_ context.Context, limit int) ([]query.Job, error) {
	if limit <= 0 {
		limit = query.DefaultListLimit
	}

	if limit > query.DefaultListLimit {
		limit = query.DefaultListLimit
	}

	s.mu.Lock()
	out := make([]jobDoc, 0)

	for i := range s.docs {
		doc := s.docs[i]
		if doc.Status == string(domain.StatusDead) {
			out = append(out, doc)
		}
	}
	s.mu.Unlock()

	slices.SortFunc(out, func(left, right jobDoc) int {
		if diff := right.UpdatedAt.Compare(left.UpdatedAt); diff != 0 {
			return diff
		}

		return cmp.Compare(right.ID, left.ID)
	})

	if len(out) > limit {
		out = out[:limit]
	}

	res := make([]query.Job, 0, len(out))
	for i := range out {
		res = append(res, out[i].querySummary())
	}

	return res, nil
}

func (s *Store) ListPending(_ context.Context, limit int) ([]dispatch.Intent, error) {
	limit = clampScan(limit)

	s.mu.Lock()
	out := make([]jobDoc, 0)

	for i := range s.docs {
		doc := s.docs[i]
		if doc.Dispatch.Status == dispatch.StatusPending &&
			(doc.Status == string(domain.StatusQueued) || doc.Status == string(domain.StatusDead)) {
			out = append(out, doc)
		}
	}
	s.mu.Unlock()

	slices.SortFunc(out, func(left, right jobDoc) int {
		if diff := left.Dispatch.CreatedAt.Compare(right.Dispatch.CreatedAt); diff != 0 {
			return diff
		}

		return cmp.Compare(left.ID, right.ID)
	})

	if len(out) > limit {
		out = out[:limit]
	}

	return mapIntents(out), nil
}

func (s *Store) ListExpiredLeases(_ context.Context, limit int) ([]string, error) {
	limit = clampScan(limit)
	now := s.now().UTC()

	s.mu.Lock()
	ids := make([]string, 0)

	for id := range s.docs {
		doc := s.docs[id]
		if leaseExpired(&doc, now) {
			ids = append(ids, id)
			if len(ids) >= limit {
				break
			}
		}
	}
	s.mu.Unlock()

	return ids, nil
}

func (s *Store) ListDueHealing(_ context.Context, age time.Duration, limit int) ([]dispatch.Intent, error) {
	limit = clampScan(limit)
	now := s.now().UTC()

	s.mu.Lock()
	docs := make([]jobDoc, 0)

	for i := range s.docs {
		doc := s.docs[i]
		if healingEligible(&doc, now, age) {
			docs = append(docs, doc)
			if len(docs) >= limit {
				break
			}
		}
	}
	s.mu.Unlock()

	return mapIntents(docs), nil
}

func (s *Store) PromoteDueRetry(_ context.Context, id string, generation int) (dispatch.Intent, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	doc, ok := s.docs[id]
	if !ok {
		return dispatch.Intent{}, dispatch.ErrNotFound
	}

	if doc.Status != string(domain.StatusQueued) ||
		doc.Dispatch.Generation != generation ||
		doc.Dispatch.Status != dispatch.StatusPending ||
		doc.Dispatch.Intent != dispatch.IntentRetry {
		return dispatch.Intent{}, dispatch.ErrNotFound
	}

	now := s.now().UTC()
	if !isDue(&doc, now) {
		return dispatch.Intent{}, dispatch.ErrRetryNotDue
	}

	applyEnqueuePending(&doc, now)
	s.docs[id] = doc

	return doc.intent(), nil
}

func (s *Store) StartHealing(_ context.Context, id string, generation int, age time.Duration) (dispatch.Intent, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	doc, ok := s.docs[id]
	if !ok {
		return dispatch.Intent{}, dispatch.ErrNotFound
	}

	now := s.now().UTC()
	if doc.Dispatch.Generation != generation || !healingEligible(&doc, now, age) {
		return dispatch.Intent{}, dispatch.ErrNotFound
	}

	applyEnqueuePending(&doc, now)
	s.docs[id] = doc

	return doc.intent(), nil
}

func (s *Store) Ping(_ context.Context) error { return persist.ErrNotOpen }

func (s *Store) Close(_ context.Context) error { return nil }

func clampScan(limit int) int {
	if limit <= 0 {
		return defaultScanLimit
	}

	if limit > maxScanLimit {
		return maxScanLimit
	}

	return limit
}

func mapIntents(docs []jobDoc) []dispatch.Intent {
	out := make([]dispatch.Intent, 0, len(docs))

	for i := range docs {
		out = append(out, docs[i].intent())
	}

	return out
}

func validateClaim(in deliver.ClaimIn) error {
	if in.ID == "" {
		return persist.ErrInvalidID
	}

	if in.WorkerID == "" || len(in.WorkerID) > maxClaimedBy {
		return persist.ErrWorkerID
	}

	return nil
}

func validateOutcome(in deliver.OutcomeIn) error {
	if in.ID == "" || in.FenceToken == "" {
		return persist.ErrStaleFence
	}

	switch in.Status {
	case domain.StatusSucceeded, domain.StatusQueued, domain.StatusDead:
		return nil
	default:
		return persist.ErrInvalidStatus
	}
}

func insertDoc(rec enqueue.Record, now time.Time) (jobDoc, error) {
	prep, err := persist.PrepareInsert(rec, now)
	if err != nil {
		return jobDoc{}, err
	}

	return jobDoc{
		JobBase:  prep.Base,
		Payload:  prep.Payload,
		Attempts: []attemptDoc{},
	}, nil
}

func (d *jobDoc) existing() enqueue.Existing {
	return enqueue.Existing{
		ID:             d.ID,
		RequestHash:    d.RequestHash,
		DispatchStatus: d.Dispatch.Status,
		Queue:          d.Dispatch.Queue,
		Kind:           d.Dispatch.Intent,
		Status:         domain.Status(d.Status),
		Generation:     d.Dispatch.Generation,
	}
}

func (d *jobDoc) intent() dispatch.Intent {
	return dispatch.Intent{
		NotBefore:  d.Dispatch.NotBefore,
		ID:         d.ID,
		Queue:      d.Dispatch.Queue,
		Kind:       d.Dispatch.Intent,
		Reason:     d.dlqReason(),
		Generation: d.Dispatch.Generation,
		Cycle:      d.Cycle,
	}
}

func (d *jobDoc) dlqReason() string {
	if d.Dispatch.Intent != dispatch.IntentDLQ {
		return ""
	}

	for _, att := range slices.Backward(d.Attempts) {
		if att.Cycle != d.Cycle {
			continue
		}

		switch domain.FailureClass(att.FailureClass) {
		case domain.ClassTerminalHTTP:
			return string(domain.ClassTerminalHTTP)
		case domain.ClassNonRetryableLocal:
			return string(domain.ClassNonRetryableLocal)
		default:
			return dlqReasonExhausted
		}
	}

	return dlqReasonExhausted
}

func (d *jobDoc) queryJob() (query.Job, error) {
	payload, err := persist.ValidatePayload(d.Payload)
	if err != nil {
		return query.Job{}, err
	}

	job := d.querySummary()
	job.Payload = payload
	job.Attempts = queryAttempts(d.Attempts)
	job.ReplayHistory = queryReplays(d.ReplayHistory)

	return job, nil
}

func (d *jobDoc) querySummary() query.Job {
	return query.Job{
		CreatedAt:     d.CreatedAt,
		UpdatedAt:     d.UpdatedAt,
		Payload:       nil,
		Attempts:      nil,
		ReplayHistory: nil,
		ID:            d.ID,
		Type:          domain.JobType(d.Type),
		Target:        d.Target,
		Status:        domain.Status(d.Status),
		Cycle:         d.Cycle,
		AttemptsDone:  d.AttemptsDone,
		MaxAttempts:   d.MaxAttempts,
		ReplayCount:   d.ReplayCount,
	}
}

func runningClaim(doc *jobDoc) deliver.ClaimOut {
	payload, err := persist.ValidatePayload(doc.Payload)
	if err != nil {
		payload = nil
	}

	return deliver.ClaimOut{
		Payload:     payload,
		PayloadErr:  err,
		CapIntent:   nil,
		Attempts:    domainAttemptRows(doc.Attempts),
		Target:      doc.Target,
		FenceToken:  doc.FenceToken,
		ID:          doc.ID,
		Status:      domain.Status(doc.Status),
		Cycle:       doc.Cycle,
		Attempt:     doc.AttemptsDone + 1,
		MaxAttempts: doc.MaxAttempts,
		Generation:  doc.Dispatch.Generation,
	}
}

func queryAttempts(rows []attemptDoc) []query.Attempt {
	out := make([]query.Attempt, 0, len(rows))

	for i := range rows {
		row := rows[i]

		out = append(out, query.Attempt{
			At:           row.At,
			Error:        row.Error,
			Outcome:      row.Outcome,
			FailureClass: row.FailureClass,
			Cycle:        row.Cycle,
			Number:       row.Number,
			DurationMS:   row.DurationMS,
			StatusCode:   row.StatusCode,
		})
	}

	return out
}

func queryReplays(rows []replayDoc) []query.ReplayEvent {
	out := make([]query.ReplayEvent, 0, len(rows))

	for i := range rows {
		row := rows[i]

		out = append(out, query.ReplayEvent{
			At:        row.At,
			By:        row.By,
			FromCycle: row.FromCycle,
			ToCycle:   row.ToCycle,
		})
	}

	return out
}

func domainAttemptRows(rows []attemptDoc) []domain.Attempt {
	out := make([]domain.Attempt, 0, len(rows))

	for i := range rows {
		row := rows[i]

		out = append(out, domain.Attempt{
			At:           row.At,
			Error:        row.Error,
			Outcome:      domain.Outcome(row.Outcome),
			FailureClass: domain.FailureClass(row.FailureClass),
			Cycle:        row.Cycle,
			Number:       row.Number,
			DurationMS:   row.DurationMS,
			StatusCode:   row.StatusCode,
		})
	}

	return out
}

func mapAttempts(rows []domain.Attempt) []attemptDoc {
	out := make([]attemptDoc, 0, len(rows))

	for i := range rows {
		row := rows[i]

		out = append(out, attemptDoc{
			At:           row.At,
			Error:        row.Error,
			Outcome:      string(row.Outcome),
			FailureClass: string(row.FailureClass),
			Cycle:        row.Cycle,
			Number:       row.Number,
			DurationMS:   row.DurationMS,
			StatusCode:   row.StatusCode,
		})
	}

	return out
}

func randomFence() (string, error) {
	var (
		buf    [fenceBytes]byte
		hexBuf [fenceBytes * 2]byte
	)

	_, err := rand.Read(buf[:])
	if err != nil {
		return "", fmt.Errorf("fence token: %w", err)
	}

	hex.Encode(hexBuf[:], buf[:])

	return string(hexBuf[:]), nil
}
