package persist

import (
	"bytes"
	"encoding/binary"
	"encoding/json/jsontext"
	"fmt"
	"math"
	"slices"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/flexer2006/hopper/internal/dispatch"
	"github.com/flexer2006/hopper/internal/domain"
	"github.com/flexer2006/hopper/internal/enqueue"
	"github.com/flexer2006/hopper/internal/query"
)

type DispatchDoc struct {
	CreatedAt   time.Time  `bson:"created_at"`
	PublishedAt *time.Time `bson:"published_at,omitempty"`
	NotBefore   *time.Time `bson:"not_before,omitempty"`
	Intent      string     `bson:"intent"`
	Queue       string     `bson:"queue"`
	Status      string     `bson:"status"`
	Generation  int        `bson:"generation"`
	Cycle       int        `bson:"cycle,omitempty"`
	Attempt     int        `bson:"attempt,omitempty"`
}

type JobBase struct {
	CreatedAt      time.Time   `bson:"created_at"`
	UpdatedAt      time.Time   `bson:"updated_at"`
	NotBefore      *time.Time  `bson:"not_before,omitempty"`
	ClaimExpiresAt *time.Time  `bson:"claim_expires_at,omitempty"`
	Type           string      `bson:"type"`
	ID             string      `bson:"_id"` //nolint:tagliatelle // Mongo document primary key
	Status         string      `bson:"status"`
	ProducerKey    string      `bson:"producer_idempotency_key"`
	RequestHash    string      `bson:"request_hash"`
	FenceToken     string      `bson:"fence_token,omitempty"`
	ClaimedBy      string      `bson:"claimed_by,omitempty"`
	Target         string      `bson:"target"`
	Dispatch       DispatchDoc `bson:"dispatch"`
	Cycle          int         `bson:"cycle"`
	AttemptsDone   int         `bson:"attempts_done"`
	DeliveryStarts int         `bson:"delivery_starts"`
	MaxAttempts    int         `bson:"max_attempts"`
	ReplayCount    int         `bson:"replay_count"`
}

type jobDoc struct {
	Payload         bson.RawValue    `bson:"payload"`
	Attempts        []attemptDoc     `bson:"attempts"`
	DispatchHistory []DispatchDoc    `bson:"dispatch_history,omitempty"`
	ReplayHistory   []replayDoc      `bson:"replay_history,omitempty"`
	JobBase         `bson:",inline"` //nolint:embeddedstructfieldcheck // fieldalignment requires optimal order
}

type attemptDoc struct {
	At           time.Time `bson:"at"`
	Error        string    `bson:"error,omitempty"`
	Outcome      string    `bson:"outcome"`
	FailureClass string    `bson:"failure_class,omitempty"`
	Cycle        int       `bson:"cycle"`
	Number       int       `bson:"attempt"`
	DurationMS   int       `bson:"duration_ms"`
	StatusCode   int       `bson:"status_code,omitempty"`
}

type dispatchDoc = DispatchDoc

type replayDoc struct {
	At        time.Time `bson:"at"`
	By        string    `bson:"by,omitempty"`
	FromCycle int       `bson:"from_cycle"`
	ToCycle   int       `bson:"to_cycle"`
}

type PreparedInsert struct {
	Payload []byte
	Base    JobBase
}

const (
	dlqReasonExhausted = "attempts_exhausted"
	bsonBinaryHeader   = 5
)

func validateJSONObjectRaw(data []byte) ([]byte, error) {
	trim := bytes.TrimSpace(data)
	if len(trim) == 0 || trim[0] != '{' || !jsontext.Value(trim).IsValid() {
		return nil, ErrPayload
	}

	return trim, nil
}

func validateJSONObject(data []byte) ([]byte, error) {
	trim, err := validateJSONObjectRaw(data)
	if err != nil {
		return nil, err
	}

	return bytes.Clone(trim), nil
}

func ValidatePayload(data []byte) ([]byte, error) {
	if len(data) == 0 {
		return []byte("{}"), nil
	}

	if len(data) > maxPayloadBytes {
		return nil, ErrTooLarge
	}

	return validateJSONObject(data)
}

func PrepareInsert(rec enqueue.Record, now time.Time) (PreparedInsert, error) {
	if !domain.ValidHex(rec.ID, domain.JobIDHexLen) {
		return PreparedInsert{}, ErrInvalidID
	}

	if !domain.ValidHex(rec.RequestHash, domain.HashHexLen) {
		return PreparedInsert{}, ErrInvalidHash
	}

	if rec.ProducerKey == "" || len(rec.ProducerKey) > maxProducerKey {
		return PreparedInsert{}, ErrInvalidKey
	}

	job, err := domain.NewJob(domain.NewParams{
		ID:          rec.ID,
		Target:      rec.Target,
		Type:        rec.Type,
		MaxAttempts: rec.MaxAttempts,
	})
	if err != nil {
		return PreparedInsert{}, err
	}

	payload, payloadErr := ValidatePayload(rec.Payload)
	if payloadErr != nil {
		return PreparedInsert{}, payloadErr
	}

	return PreparedInsert{
		Payload: payload,
		Base: JobBase{
			Dispatch: DispatchDoc{
				CreatedAt:   now,
				PublishedAt: nil,
				NotBefore:   nil,
				Intent:      dispatch.IntentEnqueue,
				Queue:       domain.QueueJobs,
				Status:      dispatch.StatusPending,
				Generation:  firstGeneration,
				Cycle:       job.Cycle,
				Attempt:     0,
			},
			CreatedAt:      now,
			UpdatedAt:      now,
			NotBefore:      nil,
			ClaimExpiresAt: nil,
			ID:             job.ID,
			Type:           string(job.Type),
			Target:         job.Target,
			Status:         string(job.Status),
			ProducerKey:    rec.ProducerKey,
			RequestHash:    rec.RequestHash,
			FenceToken:     "",
			ClaimedBy:      "",
			Cycle:          job.Cycle,
			AttemptsDone:   job.AttemptsDone,
			DeliveryStarts: job.DeliveryStarts,
			MaxAttempts:    job.MaxAttempts,
			ReplayCount:    job.ReplayCount,
		},
	}, nil
}

func marshalPayloadRaw(trimmed []byte) (bson.RawValue, error) {
	if len(trimmed) > math.MaxInt32 {
		return bson.RawValue{}, ErrPayload
	}

	buf := make([]byte, bsonBinaryHeader+len(trimmed))
	binary.LittleEndian.PutUint32(buf[:4], uint32(len(trimmed))) //nolint:gosec // bounded by MaxInt32 check above
	buf[4] = bson.TypeBinaryGeneric
	copy(buf[bsonBinaryHeader:], trimmed)

	return bson.RawValue{Type: bson.TypeBinary, Value: buf}, nil
}

func insertDoc(rec enqueue.Record, now time.Time) (jobDoc, error) {
	prep, err := PrepareInsert(rec, now)
	if err != nil {
		return jobDoc{}, err
	}

	payload, err := marshalPayloadRaw(prep.Payload)
	if err != nil {
		return jobDoc{}, err
	}

	return jobDoc{
		JobBase:  prep.Base,
		Payload:  payload,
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
		default:
			break
		case domain.ClassTerminalHTTP:
			return string(domain.ClassTerminalHTTP)
		case domain.ClassNonRetryableLocal:
			return string(domain.ClassNonRetryableLocal)
		}
	}

	return dlqReasonExhausted
}

func (d *jobDoc) queryJob() (query.Job, error) {
	payload, err := payloadJSON(d.Payload)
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

func payloadJSON(raw bson.RawValue) (jsontext.Value, error) {
	switch raw.Type {
	case bson.TypeBinary:
		_, binData, ok := raw.BinaryOK()
		if !ok {
			return nil, ErrPayload
		}

		return validateJSONObject(binData)

	case bson.TypeString:
		str, ok := raw.StringValueOK()
		if !ok {
			return nil, ErrPayload
		}

		return validateJSONObjectRaw([]byte(str))

	case bson.TypeEmbeddedDocument:
		doc, ok := raw.DocumentOK()
		if !ok {
			return nil, ErrPayload
		}

		extJSON, err := bson.MarshalExtJSON(doc, false, false)
		if err != nil {
			return nil, fmt.Errorf("%w: %w", ErrPayload, err)
		}

		return validateJSONObjectRaw(extJSON)

	default:
		return nil, ErrPayload
	}
}

func queryAttempts(rows []attemptDoc) []query.Attempt {
	out := make([]query.Attempt, len(rows))

	for i, row := range rows {
		out[i] = query.Attempt{
			At:           row.At,
			Error:        row.Error,
			Outcome:      row.Outcome,
			FailureClass: row.FailureClass,
			Cycle:        row.Cycle,
			Number:       row.Number,
			DurationMS:   row.DurationMS,
			StatusCode:   row.StatusCode,
		}
	}

	return out
}

func queryReplays(rows []replayDoc) []query.ReplayEvent {
	out := make([]query.ReplayEvent, len(rows))

	for i, row := range rows {
		out[i] = query.ReplayEvent{
			At:        row.At,
			By:        row.By,
			FromCycle: row.FromCycle,
			ToCycle:   row.ToCycle,
		}
	}

	return out
}

func domainAttemptRows(rows []attemptDoc) []domain.Attempt {
	out := make([]domain.Attempt, len(rows))

	for i, row := range rows {
		out[i] = domain.Attempt{
			At:           row.At,
			Error:        row.Error,
			Outcome:      domain.Outcome(row.Outcome),
			FailureClass: domain.FailureClass(row.FailureClass),
			Cycle:        row.Cycle,
			Number:       row.Number,
			DurationMS:   row.DurationMS,
			StatusCode:   row.StatusCode,
		}
	}

	return out
}

func mapAttempts(rows []domain.Attempt) []attemptDoc {
	out := make([]attemptDoc, len(rows))

	for i, row := range rows {
		out[i] = attemptDoc{
			At:           row.At,
			Error:        row.Error,
			Outcome:      string(row.Outcome),
			FailureClass: string(row.FailureClass),
			Cycle:        row.Cycle,
			Number:       row.Number,
			DurationMS:   row.DurationMS,
			StatusCode:   row.StatusCode,
		}
	}

	return out
}
