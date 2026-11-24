package httpapi

import (
	"context"
	"encoding/json"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"errors"
	"net/http"

	"github.com/go-chi/chi/v5"

	"github.com/flexer2006/hopper/internal/domain"
	"github.com/flexer2006/hopper/internal/enqueue"
	"github.com/flexer2006/hopper/internal/replay"
)

func (h *Handler) createJob(w http.ResponseWriter, r *http.Request) {
	keys := r.Header.Values("Idempotency-Key")
	if len(keys) == 0 || keys[0] == "" {
		writeErr(w, http.StatusBadRequest, "missing Idempotency-Key", codeValidation)

		return
	}

	key := keys[0]
	if len(keys) > 1 || len(key) > maxIdempotencyKey {
		writeErr(w, http.StatusBadRequest, "invalid Idempotency-Key", codeValidation)

		return
	}

	raw, rec, err := h.parseCreate(r)
	if err != nil {
		h.writeParseErr(w, err)

		return
	}

	if h.enqueue == nil {
		writeErr(w, http.StatusServiceUnavailable, "enqueue unavailable", codeServiceUnavailable)

		return
	}

	rec.ProducerKey = key
	rec.RequestHash = requestHash(raw)

	writeCtx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), h.writeBudget)
	defer cancel()

	out, err := h.enqueue.Enqueue(writeCtx, rec)
	if err != nil {
		h.writeEnqueueErr(w, err)

		return
	}

	if !out.Accepted {
		writeErrID(w, http.StatusServiceUnavailable, "confirm failed", codeServiceUnavailable, out.ID)

		return
	}

	h.log.Info("job accepted", zapJobID(out.ID))
	writeJSON(w, http.StatusAccepted, idBody{ID: out.ID})
}

func (h *Handler) listJobs(w http.ResponseWriter, r *http.Request) {
	if r.URL.Query().Get(listStatusKey) != statusDeadQ {
		writeErr(w, http.StatusBadRequest, "status must be dead", codeValidation)

		return
	}

	if h.query == nil {
		writeErr(w, http.StatusServiceUnavailable, "query unavailable", codeServiceUnavailable)

		return
	}

	jobs, err := h.query.ListDead(r.Context())
	if err != nil {
		writeErr(w, http.StatusServiceUnavailable, "query failed", codeServiceUnavailable)

		return
	}

	items := make([]jobSummaryDTO, 0, len(jobs))
	for i := range jobs {
		items = append(items, publicSummary(jobs[i]))
	}

	writeJSON(w, http.StatusOK, listBody{Items: items})
}

func (h *Handler) getJob(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")
	if !domain.ValidJobID(id) {
		writeErr(w, http.StatusBadRequest, "invalid job id", codeValidation)

		return
	}

	if h.query == nil {
		writeErr(w, http.StatusServiceUnavailable, "query unavailable", codeServiceUnavailable)

		return
	}

	job, err := h.query.Get(r.Context(), id)
	if err != nil {
		h.writeQueryErr(w, err)

		return
	}

	writeJSON(w, http.StatusOK, publicJob(job))
}

func (h *Handler) replayJob(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")
	if !domain.ValidJobID(id) {
		writeErr(w, http.StatusBadRequest, "invalid job id", codeValidation)

		return
	}

	if h.replay == nil {
		writeErr(w, http.StatusServiceUnavailable, "replay unavailable", codeServiceUnavailable)

		return
	}

	writeCtx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), h.writeBudget)
	defer cancel()

	out, err := h.replay.Replay(writeCtx, replay.Request{ID: id, By: ""})
	if err != nil {
		h.writeReplayErr(w, err)

		return
	}

	if !out.Accepted {
		writeErrID(w, http.StatusServiceUnavailable, "confirm failed", codeServiceUnavailable, out.ID)

		return
	}

	h.log.Info("job replayed", zapJobID(out.ID))
	writeJSON(w, http.StatusAccepted, replayBody{
		ID:     out.ID,
		Status: string(out.Status),
		Cycle:  out.Cycle,
	})
}

func (h *Handler) parseCreate(r *http.Request) ([]byte, enqueue.Record, error) {
	raw, err := readCapped(r.Body, h.maxBody)
	if err != nil {
		return nil, enqueue.Record{}, err
	}

	if jsonTooDeep(raw, h.maxDepth) {
		return nil, enqueue.Record{}, errJSONDepth
	}

	var req createRequest

	err = jsonv2.Unmarshal(
		raw,
		&req,
		json.DefaultOptionsV1(),
		jsonv2.RejectUnknownMembers(true),
		jsontext.AllowDuplicateNames(false),
		jsontext.AllowInvalidUTF8(false),
		jsonv2.WithUnmarshalers(jsonv2.UnmarshalFromFunc(unmarshalStrictIntPtr)),
	)
	if err != nil {
		return nil, enqueue.Record{}, errJSONSyntax
	}

	payload, err := boundPayload(req.Payload, h.maxPayload)
	if err != nil {
		return nil, enqueue.Record{}, err
	}

	if req.Type != string(domain.TypeHTTPPost) {
		return nil, enqueue.Record{}, errJSONSyntax
	}

	maxAttempts := domain.DefaultMaxAttempts
	if req.MaxAttempts != nil {
		maxAttempts = *req.MaxAttempts
		if maxAttempts < domain.MinMaxAttempts || maxAttempts > domain.MaxMaxAttempts {
			return nil, enqueue.Record{}, domain.ErrInvalidMaxAttempts
		}
	}

	return raw, enqueue.Record{
		Payload:     payload,
		ID:          "",
		Target:      req.Target,
		ProducerKey: "",
		RequestHash: "",
		Type:        domain.JobType(req.Type),
		MaxAttempts: maxAttempts,
	}, nil
}

func unmarshalStrictIntPtr(dec *jsontext.Decoder, dst **int) error {
	if dec.PeekKind() == 'n' {
		return errJSONSyntax
	}

	var val int

	err := jsonv2.UnmarshalDecode(dec, &val)
	if err != nil {
		return errJSONSyntax
	}

	*dst = &val

	return nil
}

func (h *Handler) writeParseErr(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, errBodyTooLarge), errors.Is(err, errPayloadTooLarge):
		writeErr(w, http.StatusRequestEntityTooLarge, "payload too large", codePayloadTooLarge)

	default:
		writeErr(w, http.StatusBadRequest, "invalid request", codeValidation)
	}
}

func (h *Handler) writeEnqueueErr(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, enqueue.ErrIdempotencyConflict):
		writeErr(w, http.StatusConflict, "idempotency conflict", codeIdempotency)

	case errors.Is(err, enqueue.ErrTooLarge):
		writeErr(w, http.StatusRequestEntityTooLarge, "payload too large", codePayloadTooLarge)

	case errors.Is(err, enqueue.ErrInvalid), errors.Is(err, domain.ErrInvalidTarget),
		errors.Is(err, domain.ErrInvalidType), errors.Is(err, domain.ErrInvalidMaxAttempts):
		writeErr(w, http.StatusBadRequest, "invalid request", codeValidation)

	default:
		writeErr(w, http.StatusServiceUnavailable, "enqueue failed", codeServiceUnavailable)
	}
}

func (h *Handler) writeQueryErr(w http.ResponseWriter, err error) {
	if errors.Is(err, domain.ErrNotFound) {
		writeErr(w, http.StatusNotFound, "not found", codeNotFound)

		return
	}

	writeErr(w, http.StatusServiceUnavailable, "query failed", codeServiceUnavailable)
}

func (h *Handler) writeReplayErr(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, domain.ErrNotFound):
		writeErr(w, http.StatusNotFound, "not found", codeNotFound)

	case errors.Is(err, domain.ErrReplayNotDead), errors.Is(err, domain.ErrReplayCap),
		errors.Is(err, replay.ErrInvalid):
		writeErr(w, http.StatusConflict, "conflict", codeConflict)

	default:
		writeErr(w, http.StatusServiceUnavailable, "replay failed", codeServiceUnavailable)
	}
}
