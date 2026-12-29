package persist //nolint:testpackage // tests unexported mongoColl, driverColl seam, Store, and document helpers

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/flexer2006/hopper/internal/deliver"
	"github.com/flexer2006/hopper/internal/dispatch"
	"github.com/flexer2006/hopper/internal/domain"
	"github.com/flexer2006/hopper/internal/enqueue"
	"github.com/flexer2006/hopper/internal/replay"
	"github.com/flexer2006/hopper/internal/testutil"
)

type findOneCall struct {
	opts   options.FindOneOptions
	filter any
}

type findAndUpdateCall struct {
	opts           options.FindOneAndUpdateOptions
	filter, update any
}

type findAllCall struct {
	opts   options.FindOptions
	filter any
}

type fakeDriverColl struct {
	insertErr          error
	findOneFn          func(filter any, opts options.FindOneOptions) (jobDoc, error)
	findAndUpdateFn    func(filter, update any, opts options.FindOneAndUpdateOptions) (jobDoc, error)
	findAllFn          func(filter any, opts options.FindOptions) ([]jobDoc, error)
	inserted           []*jobDoc
	findOneCalls       []findOneCall
	findAndUpdateCalls []findAndUpdateCall
	findAllCalls       []findAllCall
}

const testWorker = "w1"

func (f *fakeDriverColl) insertOne(_ context.Context, doc any) error {
	if f.insertErr != nil {
		return f.insertErr
	}

	if job, ok := doc.(*jobDoc); ok {
		f.inserted = append(f.inserted, job)
	}

	return nil
}

func (f *fakeDriverColl) findOne(
	_ context.Context,
	filter any,
	builder *options.FindOneOptionsBuilder,
	dst any,
) error {
	var parsed options.FindOneOptions
	if builder != nil {
		for _, fn := range builder.List() {
			if err := fn(&parsed); err != nil {
				return err
			}
		}
	}

	f.findOneCalls = append(f.findOneCalls, findOneCall{filter: filter, opts: parsed})

	if f.findOneFn == nil {
		return mongo.ErrNoDocuments
	}

	doc, err := f.findOneFn(filter, parsed)
	if err != nil {
		return err
	}

	if target, ok := dst.(*jobDoc); ok {
		*target = doc
	}

	return nil
}

func (f *fakeDriverColl) findOneAndUpdate(
	_ context.Context,
	filter, update any,
	builder *options.FindOneAndUpdateOptionsBuilder,
	dst any,
) error {
	var parsed options.FindOneAndUpdateOptions
	if builder != nil {
		for _, fn := range builder.List() {
			if err := fn(&parsed); err != nil {
				return err
			}
		}
	}

	f.findAndUpdateCalls = append(f.findAndUpdateCalls, findAndUpdateCall{
		filter: filter,
		update: update,
		opts:   parsed,
	})

	if f.findAndUpdateFn == nil {
		return mongo.ErrNoDocuments
	}

	doc, err := f.findAndUpdateFn(filter, update, parsed)
	if err != nil {
		return err
	}

	if target, ok := dst.(*jobDoc); ok {
		*target = doc
	}

	return nil
}

func (f *fakeDriverColl) findAll(
	_ context.Context,
	filter any,
	builder *options.FindOptionsBuilder,
	dst any,
) error {
	var parsed options.FindOptions
	if builder != nil {
		for _, fn := range builder.List() {
			if err := fn(&parsed); err != nil {
				return err
			}
		}
	}

	f.findAllCalls = append(f.findAllCalls, findAllCall{filter: filter, opts: parsed})

	if f.findAllFn == nil {
		return nil
	}

	docs, err := f.findAllFn(filter, parsed)
	if err != nil {
		return err
	}

	if target, ok := dst.(*[]jobDoc); ok {
		*target = docs
	}

	return nil
}

func newStoreWithDriver(drv *fakeDriverColl) *Store {
	return new(Store{
		coll:     new(mongoColl{coll: drv}),
		client:   nil,
		now:      testutil.BaseTime,
		newFence: randomFence,
		lease:    defaultLease,
	})
}

func sampleRecord(payload []byte) enqueue.Record {
	return enqueue.Record{
		Payload:     payload,
		ID:          "aaaaaaaaaaaaaaaaaaaaaaaa",
		Target:      "https://example.com/hook",
		ProducerKey: "idem-key",
		RequestHash: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
		Type:        domain.TypeHTTPPost,
		MaxAttempts: 5,
	}
}

func sampleJobDoc(t *testing.T, payload []byte) jobDoc {
	t.Helper()

	doc, err := insertDoc(sampleRecord(payload), testutil.BaseTime())
	if err != nil {
		t.Fatal(err)
	}

	return doc
}

func hasProjectionKey(proj any, key string) (any, bool) {
	doc, ok := proj.(bson.D)
	if !ok {
		return nil, false
	}

	for _, elem := range doc {
		if elem.Key == key {
			return elem.Value, true
		}
	}

	return nil, false
}

func TestMongoStorePayloadLosslessAndErrors(t *testing.T) {
	t.Parallel()

	rawPayload := `{"id":9007199254740993,"neg":-9007199254740995,"dec":123.45000000000000001,"sci":1e25}`
	doc := sampleJobDoc(t, []byte(rawPayload))

	encoded, err := bson.Marshal(doc)
	if err != nil {
		t.Fatalf("bson.Marshal() err = %v", err)
	}

	var decoded jobDoc
	if err = bson.Unmarshal(encoded, &decoded); err != nil {
		t.Fatalf("bson.Unmarshal() err = %v", err)
	}

	drv := &fakeDriverColl{
		findOneFn: func(_ any, _ options.FindOneOptions) (jobDoc, error) {
			return decoded, nil
		},
		findAndUpdateFn: func(_, _ any, _ options.FindOneAndUpdateOptions) (jobDoc, error) {
			return decoded, nil
		},
	}

	st := newStoreWithDriver(drv)

	got, err := st.Get(t.Context(), doc.ID)
	if err != nil {
		t.Fatalf("Get() err = %v", err)
	}

	if string(got.Payload) != rawPayload {
		t.Fatalf("Get() payload = %s, want %s", got.Payload, rawPayload)
	}

	claimed, err := st.Claim(t.Context(), deliver.ClaimIn{ID: doc.ID, WorkerID: testWorker})
	if err != nil {
		t.Fatalf("Claim() err = %v", err)
	}
	if claimed.PayloadErr != nil {
		t.Fatalf("unexpected error: %v", claimed.PayloadErr)
	}
	if string(claimed.Payload) != rawPayload || claimed.Generation != 1 {
		t.Fatalf("Claim() = payload=%s err=%v gen=%d", claimed.Payload, claimed.PayloadErr, claimed.Generation)
	}
}

func TestPayloadJSONLegacyAndErrorHandling(t *testing.T) {
	t.Parallel()

	legacyDoc, err := bson.Marshal(bson.D{{Key: "hello", Value: "world"}, {Key: "n", Value: int64(42)}})
	if err != nil {
		t.Fatal(err)
	}

	out, err := payloadJSON(bson.RawValue{Type: bson.TypeEmbeddedDocument, Value: legacyDoc})
	if err != nil {
		t.Fatalf("legacy EmbeddedDocument err = %v", err)
	}

	if !strings.Contains(string(out), `"hello":"world"`) {
		t.Fatalf("legacy payload = %s", out)
	}

	stType, stVal, err := bson.MarshalValue(`{"k":"v"}`)
	if err != nil {
		t.Fatal(err)
	}

	out, err = payloadJSON(bson.RawValue{Type: stType, Value: stVal})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if string(out) != `{"k":"v"}` {
		t.Fatalf("string payload = %s err=%v", out, err)
	}

	badCases := [...]bson.RawValue{
		{},
		{Type: bson.TypeInt32, Value: []byte{1, 0, 0, 0}},
		{Type: bson.TypeBinary, Value: []byte{1}},
		{Type: bson.TypeEmbeddedDocument, Value: []byte{1, 2}},
	}

	for i, bad := range badCases {
		res, pErr := payloadJSON(bad)
		if pErr == nil {
			t.Fatal("expected error, got nil")
		}
		if len(res) != 0 {
			t.Fatalf("case %d: res=%q err=%v, want explicit error", i, res, pErr)
		}
	}

	badDoc := sampleJobDoc(t, nil)
	badDoc.Payload = bson.RawValue{Type: bson.TypeInt32, Value: []byte{1, 0, 0, 0}}

	drv := &fakeDriverColl{
		findOneFn: func(_ any, _ options.FindOneOptions) (jobDoc, error) {
			return badDoc, nil
		},
		findAndUpdateFn: func(_, _ any, _ options.FindOneAndUpdateOptions) (jobDoc, error) {
			return badDoc, nil
		},
	}
	st := newStoreWithDriver(drv)

	if _, getErr := st.Get(t.Context(), badDoc.ID); !errors.Is(getErr, ErrPayload) {
		t.Fatalf("Get() corrupt payload err = %v, want ErrPayload", getErr)
	}

	claimOut, claimErr := st.Claim(t.Context(), deliver.ClaimIn{ID: badDoc.ID, WorkerID: testWorker})
	if claimErr != nil {
		t.Fatalf("Claim() err = %v", claimErr)
	}

	if !errors.Is(claimOut.PayloadErr, ErrPayload) || len(claimOut.Payload) != 0 {
		t.Fatalf("Claim() corrupt payload: Payload=%q PayloadErr=%v", claimOut.Payload, claimOut.PayloadErr)
	}
}

func TestMongoCollProjectionsAndSorts(t *testing.T) {
	t.Parallel()

	doc := sampleJobDoc(t, nil)
	doc.Cycle = 1
	doc.Dispatch = dispatchDoc{
		Intent:     dispatch.IntentDLQ,
		Queue:      domain.QueueDLQ,
		Status:     dispatch.StatusPending,
		Generation: 3,
	}
	doc.Attempts = []attemptDoc{
		{Cycle: 1, FailureClass: string(domain.ClassTerminalHTTP)},
	}

	drv := &fakeDriverColl{
		findAllFn: func(_ any, _ options.FindOptions) ([]jobDoc, error) {
			return []jobDoc{doc}, nil
		},
	}

	st := newStoreWithDriver(drv)

	ids, err := st.ListExpiredLeases(t.Context(), 10)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(ids) != 1 || ids[0] != doc.ID {
		t.Fatalf("ListExpiredLeases = %v err=%v", ids, err)
	}

	call0 := drv.findAllCalls[0]
	if val, ok := hasProjectionKey(call0.opts.Projection, "_id"); !ok || val != 1 {
		t.Fatalf("listExpiredLeases projection = %+v", call0.opts.Projection)
	}

	if _, hasPayload := hasProjectionKey(call0.opts.Projection, "payload"); hasPayload {
		t.Fatalf("listExpiredLeases projection leaked payload: %+v", call0.opts.Projection)
	}

	intents, err := st.ListPending(t.Context(), 10)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(intents) != 1 ||
		intents[0].Reason != string(domain.ClassTerminalHTTP) || intents[0].Cycle != 1 {
		t.Fatalf("ListPending = %+v err=%v", intents, err)
	}

	call1 := drv.findAllCalls[1]
	sortDoc, ok := call1.opts.Sort.(bson.D)
	if !ok || len(sortDoc) != 1 || sortDoc[0].Key != fDispatchCreatedAt || sortDoc[0].Value != 1 {
		t.Fatalf("listPending sort = %+v, want {dispatch.created_at: 1}", call1.opts.Sort)
	}

	if _, ok = hasProjectionKey(call1.opts.Projection, fAttempts); !ok {
		t.Fatalf("listPending missing attempts $slice projection: %+v", call1.opts.Projection)
	}

	if _, hasPayload := hasProjectionKey(call1.opts.Projection, fPayload); hasPayload {
		t.Fatalf("listPending inclusion projection must not include payload: %+v", call1.opts.Projection)
	}

	_, err = st.ListDueHealing(t.Context(), 30*time.Second, 10)
	if err != nil {
		t.Fatal(err)
	}

	call2 := drv.findAllCalls[2]
	if _, ok = hasProjectionKey(call2.opts.Projection, fDispatchQueue); !ok {
		t.Fatalf("listDueHealing projection = %+v", call2.opts.Projection)
	}

	dead, err := st.ListDead(t.Context(), 10)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(dead) != 1 {
		t.Fatalf("ListDead = %+v err=%v", dead, err)
	}

	call3 := drv.findAllCalls[3]
	deadSort, ok := call3.opts.Sort.(bson.D)
	if !ok || len(deadSort) != 1 || deadSort[0].Key != fUpdatedAt || deadSort[0].Value != -1 {
		t.Fatalf("listDead sort = %+v, want {updated_at: -1}", call3.opts.Sort)
	}

	for _, excluded := range [...]string{fPayload, fAttempts, fDispatchHistory, fReplayHistory} {
		if val, found := hasProjectionKey(call3.opts.Projection, excluded); !found || val != 0 {
			t.Fatalf("listDead projection missing %s:0 in %+v", excluded, call3.opts.Projection)
		}
	}
}

func TestClaimAfterMissRetriesCapDeadAndPopulatesCapIntent(t *testing.T) {
	t.Parallel()

	capDoc := sampleJobDoc(t, nil)
	capDoc.Status = string(domain.StatusDead)
	capDoc.Dispatch = dispatchDoc{
		Intent:     dispatch.IntentDLQ,
		Queue:      domain.QueueDLQ,
		Status:     dispatch.StatusPending,
		Generation: 4,
	}

	claimRetryDriver := func(missesBeforeDoc int, doc jobDoc) *fakeDriverColl {
		updateCalls := 0
		findCalls := 0

		return &fakeDriverColl{
			findAndUpdateFn: func(_, _ any, _ options.FindOneAndUpdateOptions) (jobDoc, error) {
				updateCalls++
				if updateCalls <= missesBeforeDoc {
					return jobDoc{}, mongo.ErrNoDocuments
				}

				return doc, nil
			},
			findOneFn: func(_ any, _ options.FindOneOptions) (jobDoc, error) {
				findCalls++
				if findCalls == 1 {
					return jobDoc{Status: string(domain.StatusQueued)}, nil
				}

				return jobDoc{}, mongo.ErrNoDocuments
			},
		}
	}

	t.Run("capDead succeeds after ErrClaimConflict retry", func(t *testing.T) {
		t.Parallel()

		st := newStoreWithDriver(claimRetryDriver(3, capDoc))
		out, err := st.Claim(t.Context(), deliver.ClaimIn{ID: capDoc.ID, WorkerID: testWorker})
		if !errors.Is(err, domain.ErrDeliveryCap) {
			t.Fatalf("Claim() err = %v, want ErrDeliveryCap", err)
		}

		if out.CapIntent == nil || out.CapIntent.Kind != dispatch.IntentDLQ ||
			out.CapIntent.Queue != domain.QueueDLQ || out.CapIntent.Generation != 4 ||
			out.CapIntent.Reason != dlqReasonExhausted {
			t.Fatalf("CapIntent = %+v", out.CapIntent)
		}
	})

	t.Run("initial capDead populates CapIntent", func(t *testing.T) {
		t.Parallel()

		calls := 0
		drv := &fakeDriverColl{
			findAndUpdateFn: func(_, _ any, _ options.FindOneAndUpdateOptions) (jobDoc, error) {
				calls++
				if calls == 1 {
					return jobDoc{}, mongo.ErrNoDocuments
				}

				return capDoc, nil
			},
		}

		st := newStoreWithDriver(drv)
		out, err := st.Claim(t.Context(), deliver.ClaimIn{ID: capDoc.ID, WorkerID: testWorker})
		if !errors.Is(err, domain.ErrDeliveryCap) {
			t.Fatalf("Claim() err = %v, want ErrDeliveryCap", err)
		}

		if out.CapIntent == nil || out.CapIntent.Generation != 4 {
			t.Fatalf("CapIntent = %+v", out.CapIntent)
		}
	})

	t.Run("retry claimDue succeeds", func(t *testing.T) {
		t.Parallel()

		running := sampleJobDoc(t, nil)
		running.Status = string(domain.StatusRunning)
		running.FenceToken = "f1"

		st := newStoreWithDriver(claimRetryDriver(2, running))
		out, err := st.Claim(t.Context(), deliver.ClaimIn{ID: running.ID, WorkerID: testWorker})
		if err != nil {
			t.Fatalf("Claim() err = %v", err)
		}

		if out.FenceToken != "f1" {
			t.Fatalf("FenceToken = %q, want f1", out.FenceToken)
		}
	})

	t.Run("retry falls back to skipReason", func(t *testing.T) {
		t.Parallel()

		findCalls := 0
		drv := &fakeDriverColl{
			findOneFn: func(_ any, _ options.FindOneOptions) (jobDoc, error) {
				findCalls++
				if findCalls == 1 {
					return jobDoc{Status: string(domain.StatusQueued)}, nil
				}

				if findCalls == 2 {
					return jobDoc{}, mongo.ErrNoDocuments
				}

				if findCalls == 3 {
					return jobDoc{Status: string(domain.StatusRunning)}, nil
				}

				return jobDoc{}, nil
			},
		}

		st := newStoreWithDriver(drv)
		_, err := st.Claim(t.Context(), deliver.ClaimIn{ID: capDoc.ID, WorkerID: testWorker})
		if !errors.Is(err, ErrLeaseHeld) {
			t.Fatalf("Claim() err = %v, want ErrLeaseHeld", err)
		}
	})
}

func TestMongoCollOperationsAndErrorBranches(t *testing.T) {
	t.Parallel()

	doc := sampleJobDoc(t, nil)

	t.Run("insert and byProducerKey", func(t *testing.T) {
		t.Parallel()

		drv := new(fakeDriverColl{
			findOneFn: func(_ any, _ options.FindOneOptions) (jobDoc, error) {
				return doc, nil
			},
		})
		st := newStoreWithDriver(drv)

		if err := st.Insert(t.Context(), sampleRecord([]byte(`{"x":1}`))); err != nil {
			t.Fatal(err)
		}

		existing, err := st.ByProducerKey(t.Context(), doc.ProducerKey)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if existing.ID != doc.ID {
			t.Fatalf("ByProducerKey = %+v err=%v", existing, err)
		}

		if _, ok := hasProjectionKey(drv.findOneCalls[0].opts.Projection, fPayload); ok {
			t.Fatalf("byProducerKey projected payload: %+v", drv.findOneCalls[0].opts.Projection)
		}
	})

	t.Run("outcome returns Intent and maps ErrStaleFence", func(t *testing.T) {
		t.Parallel()

		nb := testutil.BaseTime().Add(time.Minute)
		retryDoc := sampleJobDoc(t, nil)
		retryDoc.Status = string(domain.StatusQueued)
		retryDoc.Dispatch = dispatchDoc{
			Intent:     dispatch.IntentRetry,
			Queue:      "jobs.delay.1s",
			Status:     dispatch.StatusPending,
			Generation: 2,
			NotBefore:  &nb,
		}

		drv := new(fakeDriverColl{
			findAndUpdateFn: func(_, _ any, _ options.FindOneAndUpdateOptions) (jobDoc, error) {
				return retryDoc, nil
			},
		})
		st := newStoreWithDriver(drv)

		intent, err := st.CommitOutcome(t.Context(), deliver.OutcomeIn{
			ID:           retryDoc.ID,
			FenceToken:   "fence",
			Queue:        "jobs.delay.1s",
			Status:       domain.StatusQueued,
			DelaySeconds: 1,
			AttemptsDone: 1,
			Generation:   1,
		})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if intent.Kind != dispatch.IntentRetry || intent.Generation != 2 || intent.NotBefore == nil {
			t.Fatalf("CommitOutcome retry = %+v err=%v", intent, err)
		}

		intent, err = st.CommitOutcome(t.Context(), deliver.OutcomeIn{
			ID:         retryDoc.ID,
			FenceToken: "fence",
			Status:     domain.StatusSucceeded,
			Generation: 1,
		})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if intent.ID != "" {
			t.Fatalf("CommitOutcome success = %+v err=%v", intent, err)
		}

		if _, ok := hasProjectionKey(drv.findAndUpdateCalls[1].opts.Projection, fDispatch); ok {
			t.Fatalf("succeeded outcome projected dispatch: %+v", drv.findAndUpdateCalls[1].opts.Projection)
		}

		drv.findAndUpdateFn = nil
		if _, err = st.CommitOutcome(t.Context(), deliver.OutcomeIn{
			ID:         retryDoc.ID,
			FenceToken: "fence",
			Status:     domain.StatusSucceeded,
		}); !errors.Is(err, ErrStaleFence) {
			t.Fatalf("missing outcome err = %v, want ErrStaleFence", err)
		}
	})

	t.Run("promoteDueRetry ErrRetryNotDue and StartHealing", func(t *testing.T) {
		t.Parallel()

		drv := new(fakeDriverColl{
			findOneFn: func(_ any, _ options.FindOneOptions) (jobDoc, error) {
				return doc, nil
			},
		})
		st := newStoreWithDriver(drv)

		_, err := st.PromoteDueRetry(t.Context(), doc.ID, 2)
		if !errors.Is(err, dispatch.ErrRetryNotDue) {
			t.Fatalf("PromoteDueRetry future err = %v, want ErrRetryNotDue", err)
		}

		drv.findOneFn = nil
		if _, err = st.PromoteDueRetry(t.Context(), doc.ID, 2); !errors.Is(err, dispatch.ErrNotFound) {
			t.Fatalf("PromoteDueRetry missing err = %v, want ErrNotFound", err)
		}

		drv.findAndUpdateFn = func(_, _ any, _ options.FindOneAndUpdateOptions) (jobDoc, error) {
			return doc, nil
		}

		healed, err := st.StartHealing(t.Context(), doc.ID, 1, 30*time.Second)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if healed.ID != doc.ID {
			t.Fatalf("StartHealing = %+v err=%v", healed, err)
		}
	})

	t.Run("markPublished recoverLease replay skipReason", func(t *testing.T) {
		t.Parallel()

		drv := new(fakeDriverColl{})
		st := newStoreWithDriver(drv)

		drv.findOneFn = func(_ any, _ options.FindOneOptions) (jobDoc, error) {
			return jobDoc{Dispatch: dispatchDoc{Generation: 2, Status: dispatch.StatusPublished}}, nil
		}
		if err := st.MarkPublished(t.Context(), doc.ID, 2); err != nil {
			t.Fatalf("MarkPublished already published err = %v", err)
		}

		if err := st.MarkPublished(t.Context(), doc.ID, 1); !errors.Is(err, ErrStaleGeneration) {
			t.Fatalf("MarkPublished stale gen err = %v", err)
		}

		ok, err := st.RecoverExpiredLease(t.Context(), doc.ID)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if ok {
			t.Fatalf("RecoverExpiredLease miss = %v %v", ok, err)
		}

		drv.findOneFn = func(_ any, _ options.FindOneOptions) (jobDoc, error) {
			return jobDoc{Status: string(domain.StatusDead)}, nil
		}
		if _, err = st.Replay(t.Context(), replay.Request{ID: doc.ID, By: "ops"}); !errors.Is(err, ErrReplayCap) {
			t.Fatalf("Replay cap err = %v", err)
		}

		drv.findOneFn = func(_ any, _ options.FindOneOptions) (jobDoc, error) {
			return jobDoc{Status: string(domain.StatusQueued)}, nil
		}
		if _, err = st.Replay(t.Context(), replay.Request{ID: doc.ID, By: "ops"}); !errors.Is(err, ErrReplayNotDead) {
			t.Fatalf("Replay not dead err = %v", err)
		}

		if _, err = st.mapCAS(nil, nil); !errors.Is(err, dispatch.ErrNotFound) {
			t.Fatalf("mapCAS(nil, nil) err = %v, want ErrNotFound", err)
		}
	})
}

func TestMongoStoreValidationAndErrorPaths(t *testing.T) {
	t.Parallel()

	driverErr := errors.New("network timeout")
	drv := new(fakeDriverColl{
		insertErr: driverErr,
		findOneFn: func(_ any, _ options.FindOneOptions) (jobDoc, error) {
			return jobDoc{}, driverErr
		},
		findAndUpdateFn: func(_, _ any, _ options.FindOneAndUpdateOptions) (jobDoc, error) {
			return jobDoc{}, driverErr
		},
		findAllFn: func(_ any, _ options.FindOptions) ([]jobDoc, error) {
			return nil, driverErr
		},
	})
	st := newStoreWithDriver(drv)

	rec := sampleRecord([]byte(`{"ok":true}`))
	rec.ProducerKey = "idem-1"

	badID := rec
	badID.ID = "bad"
	if err := st.Insert(t.Context(), badID); !errors.Is(err, ErrInvalidID) {
		t.Fatalf("Insert bad id err = %v", err)
	}

	badHash := rec
	badHash.RequestHash = "ZZZ"
	if err := st.Insert(t.Context(), badHash); !errors.Is(err, ErrInvalidHash) {
		t.Fatalf("Insert bad hash err = %v", err)
	}

	badKey := rec
	badKey.ProducerKey = ""
	if err := st.Insert(t.Context(), badKey); !errors.Is(err, ErrInvalidKey) {
		t.Fatalf("Insert empty key err = %v", err)
	}

	badTarget := rec
	badTarget.Target = "not-a-url"
	if err := st.Insert(t.Context(), badTarget); err == nil {
		t.Fatal("Insert bad target expected error")
	}

	badPayload := rec
	badPayload.Payload = []byte(`{"a":1,"a":2}`)
	if err := st.Insert(t.Context(), badPayload); !errors.Is(err, ErrPayload) {
		t.Fatalf("Insert dup key payload err = %v", err)
	}

	oversize := rec
	oversize.Payload = make([]byte, maxPayloadBytes+1)
	if err := st.Insert(t.Context(), oversize); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("Insert oversize err = %v", err)
	}

	if err := st.Insert(t.Context(), rec); !errors.Is(err, driverErr) {
		t.Fatalf("Insert driver err = %v", err)
	}

	if _, err := st.ByProducerKey(t.Context(), "k"); !errors.Is(err, driverErr) {
		t.Fatalf("ByProducerKey err = %v", err)
	}

	if _, err := st.Get(t.Context(), rec.ID); !errors.Is(err, driverErr) {
		t.Fatalf("Get err = %v", err)
	}

	if _, err := st.Claim(t.Context(), deliver.ClaimIn{}); !errors.Is(err, ErrInvalidID) {
		t.Fatalf("Claim empty id err = %v", err)
	}

	if _, err := st.Claim(t.Context(), deliver.ClaimIn{ID: rec.ID}); !errors.Is(err, ErrWorkerID) {
		t.Fatalf("Claim empty worker err = %v", err)
	}

	if _, err := st.Claim(t.Context(), deliver.ClaimIn{ID: rec.ID, WorkerID: testWorker}); !errors.Is(err, driverErr) {
		t.Fatalf("Claim driver err = %v", err)
	}

	if _, err := st.CommitOutcome(t.Context(), deliver.OutcomeIn{}); !errors.Is(err, ErrStaleFence) {
		t.Fatalf("CommitOutcome empty fence err = %v", err)
	}

	if _, err := st.CommitOutcome(t.Context(), deliver.OutcomeIn{
		ID:         rec.ID,
		FenceToken: "f",
		Status:     domain.StatusRunning,
	}); !errors.Is(err, ErrInvalidStatus) {
		t.Fatalf("CommitOutcome running err = %v", err)
	}

	if _, err := st.CommitOutcome(t.Context(), deliver.OutcomeIn{
		ID:         rec.ID,
		FenceToken: "f",
		Status:     domain.StatusQueued,
	}); !errors.Is(err, driverErr) {
		t.Fatalf("CommitOutcome driver err = %v", err)
	}

	if err := st.MarkPublished(t.Context(), rec.ID, 1); !errors.Is(err, driverErr) {
		t.Fatalf("MarkPublished driver err = %v", err)
	}

	if _, err := st.RecoverExpiredLease(t.Context(), rec.ID); !errors.Is(err, driverErr) {
		t.Fatalf("RecoverExpiredLease driver err = %v", err)
	}

	if _, err := st.Replay(t.Context(), replay.Request{}); !errors.Is(err, ErrInvalidID) {
		t.Fatalf("Replay empty id err = %v", err)
	}

	if _, err := st.Replay(t.Context(), replay.Request{
		ID: rec.ID,
		By: strings.Repeat("b", maxReplayBy+1),
	}); !errors.Is(err, ErrWorkerID) {
		t.Fatalf("Replay long by err = %v", err)
	}

	if _, err := st.Replay(t.Context(), replay.Request{ID: rec.ID, By: "ops"}); !errors.Is(err, driverErr) {
		t.Fatalf("Replay driver err = %v", err)
	}

	if _, err := st.ListDead(t.Context(), 0); !errors.Is(err, driverErr) {
		t.Fatalf("ListDead(0) driver err = %v", err)
	}

	if _, err := st.ListDead(t.Context(), 500); !errors.Is(err, driverErr) {
		t.Fatalf("ListDead(500) driver err = %v", err)
	}

	if _, err := st.ListPending(t.Context(), 0); !errors.Is(err, driverErr) {
		t.Fatalf("ListPending(0) driver err = %v", err)
	}

	if _, err := st.ListPending(t.Context(), 500); !errors.Is(err, driverErr) {
		t.Fatalf("ListPending(500) driver err = %v", err)
	}

	if _, err := st.ListExpiredLeases(t.Context(), 0); !errors.Is(err, driverErr) {
		t.Fatalf("ListExpiredLeases driver err = %v", err)
	}

	if _, err := st.ListDueHealing(t.Context(), time.Second, 0); !errors.Is(err, driverErr) {
		t.Fatalf("ListDueHealing driver err = %v", err)
	}

	if _, err := st.PromoteDueRetry(t.Context(), rec.ID, 1); !errors.Is(err, driverErr) {
		t.Fatalf("PromoteDueRetry driver err = %v", err)
	}

	if _, err := st.StartHealing(t.Context(), rec.ID, 1, time.Second); !errors.Is(err, driverErr) {
		t.Fatalf("StartHealing driver err = %v", err)
	}
}

func TestDocumentAttemptsAndDLQReason(t *testing.T) {
	t.Parallel()

	now := testutil.BaseTime()
	doc := sampleJobDoc(t, nil)
	doc.Cycle = 2
	doc.Dispatch = dispatchDoc{Intent: dispatch.IntentDLQ, Queue: domain.QueueDLQ, Cycle: 2}
	doc.Attempts = mapAttempts([]domain.Attempt{
		{
			At:           now,
			Error:        "old cycle",
			Outcome:      domain.OutcomeFailure,
			FailureClass: domain.ClassTerminalHTTP,
			Cycle:        1,
			Number:       1,
			DurationMS:   5,
			StatusCode:   404,
		},
		{
			At:           now,
			Error:        "blocked",
			Outcome:      domain.OutcomeFailure,
			FailureClass: domain.ClassNonRetryableLocal,
			Cycle:        2,
			Number:       1,
			DurationMS:   2,
		},
	})
	doc.ReplayHistory = []replayDoc{{At: now, By: "ops", FromCycle: 1, ToCycle: 2}}

	q, err := doc.queryJob()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(q.Attempts) != 2 || len(q.ReplayHistory) != 1 {
		t.Fatalf("queryJob = %+v err=%v", q, err)
	}

	if got := doc.intent().Reason; got != string(domain.ClassNonRetryableLocal) {
		t.Fatalf("dlqReason = %q, want non_retryable_local", got)
	}

	doc.Attempts[1].FailureClass = string(domain.ClassRetryable)
	if got := doc.intent().Reason; got != dlqReasonExhausted {
		t.Fatalf("dlqReason retryable = %q, want attempts_exhausted", got)
	}

	if rows := domainAttemptRows(doc.Attempts); len(rows) != 2 || rows[0].StatusCode != http.StatusNotFound {
		t.Fatalf("domainAttemptRows = %+v", rows)
	}
}

func TestMarshalPayloadRawMatchesBSONDriver(t *testing.T) {
	t.Parallel()

	for _, sample := range [...][]byte{
		[]byte(`{}`),
		[]byte(`{"k":"v","n":9007199254740993}`),
		[]byte(`{"pad":"` + strings.Repeat("a", 503) + `"}`),
	} {
		got, err := marshalPayloadRaw(sample)
		if err != nil {
			t.Fatalf("marshalPayloadRaw() err = %v", err)
		}

		wantType, wantBytes, err := bson.MarshalValue(bson.Binary{
			Subtype: bson.TypeBinaryGeneric,
			Data:    sample,
		})
		if err != nil {
			t.Fatalf("bson.MarshalValue() err = %v", err)
		}

		if got.Type != wantType || !bytes.Equal(got.Value, wantBytes) {
			t.Fatalf(
				"marshalPayloadRaw(%q) = (%v, %x), want (%v, %x)",
				sample,
				got.Type,
				got.Value,
				wantType,
				wantBytes,
			)
		}
	}
}
