package persist_test

import (
	"errors"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readconcern"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"

	"github.com/flexer2006/hopper/internal/deliver"
	"github.com/flexer2006/hopper/internal/dispatch"
	"github.com/flexer2006/hopper/internal/domain"
	"github.com/flexer2006/hopper/internal/persist"
)

func bsonLookup(t *testing.T, doc bson.D, key string) (any, bool) {
	t.Helper()

	for _, elem := range doc {
		if elem.Key == key {
			return elem.Value, true
		}
	}

	return nil, false
}

func mustLookup[T any](t *testing.T, doc bson.D, key string) T {
	t.Helper()

	val, ok := bsonLookup(t, doc, key)
	if !ok {
		t.Fatalf("missing key %q in %+v", key, doc)
	}

	typed, ok := val.(T)
	if !ok {
		var zero T
		t.Fatalf("key %q = %T, want %T", key, val, zero)
	}

	return typed
}

func mustLookupDoc(t *testing.T, doc bson.D, key string) bson.D {
	t.Helper()

	return mustLookup[bson.D](t, doc, key)
}

func mustLookupArray(t *testing.T, doc bson.D, key string) bson.A {
	t.Helper()

	return mustLookup[bson.A](t, doc, key)
}

func countKeys(doc bson.D, key string) int {
	n := 0

	for _, elem := range doc {
		if elem.Key == key {
			n++
		}
	}

	return n
}

func findSetStage(pipeline mongo.Pipeline) (bson.D, bool) {
	for _, stage := range pipeline {
		for _, elem := range stage {
			if elem.Key == "$set" {
				sub, ok := elem.Value.(bson.D)

				return sub, ok
			}
		}
	}

	return nil, false
}

func TestClientOptionsPinsPrimaryMajorityAndTimeouts(t *testing.T) {
	t.Parallel()

	wc := persist.DurableWriteConcern()
	if wc == nil || wc.Journal == nil || !*wc.Journal {
		t.Fatal("Journal must be true")
	}

	w, ok := wc.W.(string)
	if !ok || w != writeconcern.WCMajority {
		t.Fatalf("W = %#v, want majority", wc.W)
	}

	const uri = "mongodb://localhost:27017/?replicaSet=rs0" +
		"&readPreference=secondaryPreferred&readConcernLevel=local"

	opts := persist.ClientOptions(uri)
	if opts == nil {
		t.Fatal("ClientOptions() nil")
	}

	if opts.ReadPreference == nil || opts.ReadPreference.Mode() != readpref.PrimaryMode {
		t.Fatalf("ReadPreference = %v, want Primary", opts.ReadPreference)
	}

	if opts.ReadConcern == nil || opts.ReadConcern.Level != readconcern.Majority().Level {
		t.Fatalf("ReadConcern = %+v, want majority", opts.ReadConcern)
	}

	if opts.WriteConcern == nil || opts.WriteConcern.W != writeconcern.WCMajority {
		t.Fatalf("WriteConcern = %+v, want majority", opts.WriteConcern)
	}

	if opts.ServerSelectionTimeout == nil ||
		*opts.ServerSelectionTimeout <= 0 ||
		*opts.ServerSelectionTimeout > 10*time.Second {
		t.Fatalf("ServerSelectionTimeout = %v, want bounded (0,10s]", opts.ServerSelectionTimeout)
	}

	if opts.ConnectTimeout == nil || *opts.ConnectTimeout <= 0 || *opts.ConnectTimeout > 10*time.Second {
		t.Fatalf("ConnectTimeout = %v, want bounded (0,10s]", opts.ConnectTimeout)
	}
}

func TestURIHasReplicaSetAndHello(t *testing.T) {
	t.Parallel()

	if persist.URIHasReplicaSet("%") {
		t.Fatal("unparseable URI must fail closed")
	}

	if persist.MapDriverError("op", nil) != nil {
		t.Fatal("nil driver error")
	}

	if !errors.Is(persist.MapDriverError("op", mongo.ErrNoDocuments), persist.ErrNotFound) {
		t.Fatal("ErrNoDocuments map")
	}

	dup := mongo.WriteException{WriteErrors: mongo.WriteErrors{{Code: 11000, Message: "E11000 duplicate"}}}
	if !errors.Is(persist.MapDriverError("op", dup), persist.ErrDuplicateKey) {
		t.Fatal("duplicate key map")
	}

	wrapped := persist.MapDriverError("ping", errors.New("network"))
	if wrapped == nil || !strings.Contains(wrapped.Error(), "ping") {
		t.Fatalf("wrap = %v", wrapped)
	}

	if persist.URIHasReplicaSet("mongodb://localhost:27017") {
		t.Fatal("URI without replicaSet")
	}

	if !persist.URIHasReplicaSet("mongodb://localhost:27017/?replicaSet=rs0") {
		t.Fatal("URI with replicaSet")
	}

	_, err := persist.SetNameFromHello(bson.M{})
	if !errors.Is(err, persist.ErrStandalone) {
		t.Fatalf("empty hello err = %v", err)
	}

	name, err := persist.SetNameFromHello(bson.M{"setName": "rs0"})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if name != "rs0" {
		t.Fatalf("setName = %q err = %v", name, err)
	}
}

func TestOpenRejectsStandaloneURI(t *testing.T) {
	t.Parallel()

	_, err := persist.Open(t.Context(), persist.Options{URI: "mongodb://localhost:27017"})
	if !errors.Is(err, persist.ErrStandalone) {
		t.Fatalf("Open() err = %v, want ErrStandalone", err)
	}
}

func TestCheckLeaseBudget(t *testing.T) {
	t.Parallel()

	httpTimeout := 10 * time.Second
	outcome := 5 * time.Second
	confirm := 5 * time.Second

	err := persist.CheckLeaseBudget(24*time.Second, httpTimeout, outcome, confirm)
	if !errors.Is(err, persist.ErrLeaseBudget) {
		t.Fatalf("short lease err = %v", err)
	}

	err = persist.CheckLeaseBudget(25*time.Second, httpTimeout, outcome, confirm)
	if err != nil {
		t.Fatalf("min lease err = %v", err)
	}

	err = persist.CheckLeaseBudget(30*time.Second, httpTimeout, outcome, confirm)
	if err != nil {
		t.Fatalf("default lease err = %v", err)
	}
}

func TestClaimDuePipelineAndFilterStructure(t *testing.T) {
	t.Parallel()

	pipe := persist.ClaimDuePipeline("fence", "worker", 30000)

	setStage, ok := findSetStage(pipe)
	if !ok {
		t.Fatalf("ClaimDuePipeline missing $set: %+v", pipe)
	}

	if val, _ := bsonLookup(t, setStage, "status"); val != string(domain.StatusRunning) {
		t.Fatalf("status = %v, want running", val)
	}

	exp := mustLookupDoc(t, setStage, "claim_expires_at")
	addArgs := mustLookupArray(t, exp, "$add")
	if len(addArgs) != 2 || addArgs[0] != "$$NOW" || addArgs[1] != int64(30000) {
		t.Fatalf("claim_expires_at $add = %+v", addArgs)
	}

	filter := persist.ClaimDueFilter(testJobID)
	if val, _ := bsonLookup(t, filter, "_id"); val != testJobID {
		t.Fatalf("_id = %v", val)
	}

	if val, _ := bsonLookup(t, filter, "status"); val != string(domain.StatusQueued) {
		t.Fatalf("status = %v", val)
	}

	andClause := mustLookupArray(t, filter, "$and")
	if len(andClause) != 2 {
		t.Fatalf("$and len = %d, want 2", len(andClause))
	}

	dueClauseDoc, ok := andClause[0].(bson.D)
	if !ok {
		t.Fatalf("dueClause = %T, want bson.D", andClause[0])
	}

	dueOr := mustLookupArray(t, dueClauseDoc, "$or")
	if len(dueOr) != 2 {
		t.Fatalf("dueClause $or len = %d, want 2", len(dueOr))
	}

	nbClauseDoc, ok := dueOr[0].(bson.D)
	if !ok {
		t.Fatalf("nbClause = %T, want bson.D", dueOr[0])
	}

	nbExists := mustLookupDoc(t, nbClauseDoc, "not_before")
	if val, _ := bsonLookup(t, nbExists, "$exists"); val != false {
		t.Fatalf("dueClause not_before $exists = %v, want false", val)
	}

	dueExprDoc, ok := dueOr[1].(bson.D)
	if !ok {
		t.Fatalf("dueExprDoc = %T, want bson.D", dueOr[1])
	}

	dueExpr := mustLookupDoc(t, dueExprDoc, "$expr")
	dueLte := mustLookupArray(t, dueExpr, "$lte")
	if len(dueLte) != 2 || dueLte[0] != "$not_before" || dueLte[1] != "$$NOW" {
		t.Fatalf("dueClause $lte = %+v", dueLte)
	}

	capClauseDoc, ok := andClause[1].(bson.D)
	if !ok {
		t.Fatalf("capClause = %T, want bson.D", andClause[1])
	}

	capExpr := mustLookupDoc(t, capClauseDoc, "$expr")
	capLt := mustLookupArray(t, capExpr, "$lt")
	if len(capLt) != 2 || capLt[0] != "$delivery_starts" {
		t.Fatalf("ClaimDueFilter startCap $lt = %+v", capLt)
	}

	capAddDoc, ok := capLt[1].(bson.D)
	if !ok {
		t.Fatalf("capAdd = %T, want bson.D", capLt[1])
	}

	capAdd := mustLookupArray(t, capAddDoc, "$add")
	if len(capAdd) != 2 || capAdd[0] != "$max_attempts" || capAdd[1] != domain.DeliveryStartsSlack {
		t.Fatalf("ClaimDueFilter startCap $add = %+v", capAdd)
	}

	capFilter := persist.CapDeadFilter(testJobID)
	capAnd := mustLookupArray(t, capFilter, "$and")
	if len(capAnd) != 2 {
		t.Fatalf("CapDeadFilter $and len = %d, want 2", len(capAnd))
	}

	capDeadDoc, ok := capAnd[1].(bson.D)
	if !ok {
		t.Fatalf("capDeadDoc = %T, want bson.D", capAnd[1])
	}

	capDeadExpr := mustLookupDoc(t, capDeadDoc, "$expr")
	capDeadGte := mustLookupArray(t, capDeadExpr, "$gte")
	if len(capDeadGte) != 2 || capDeadGte[0] != "$delivery_starts" {
		t.Fatalf("CapDeadFilter startCap $gte = %+v", capDeadGte)
	}
}

func TestMarkPublishedFilterAndPipelineStructure(t *testing.T) {
	t.Parallel()

	filter := persist.MarkPublishedFilter(testJobID, 3)
	if gen, _ := bsonLookup(t, filter, "dispatch.generation"); gen != 3 {
		t.Fatalf("dispatch.generation = %v, want 3", gen)
	}

	if st, _ := bsonLookup(t, filter, "dispatch.status"); st != dispatch.StatusPending {
		t.Fatalf("dispatch.status = %v, want pending", st)
	}

	pipe := persist.MarkPublishedPipeline()

	setStage, ok := findSetStage(pipe)
	if !ok {
		t.Fatal("MarkPublishedPipeline missing $set")
	}

	if st, _ := bsonLookup(t, setStage, "dispatch.status"); st != dispatch.StatusPublished {
		t.Fatalf("dispatch.status = %v", st)
	}

	if pub, _ := bsonLookup(t, setStage, "dispatch.published_at"); pub != "$$NOW" {
		t.Fatalf("dispatch.published_at = %v, want $$NOW", pub)
	}
}

func TestFiltersCompareDirectionWithServerNow(t *testing.T) {
	t.Parallel()

	lease := persist.LeaseFilter(testJobID)
	expr := mustLookupDoc(t, lease, "$expr")
	ltArgs := mustLookupArray(t, expr, "$lt")
	if len(ltArgs) != 2 || ltArgs[0] != "$claim_expires_at" || ltArgs[1] != "$$NOW" {
		t.Fatalf("LeaseFilter $lt = %+v", ltArgs)
	}

	held := persist.LeaseHeldFilter(testJobID)
	heldExpr := mustLookupDoc(t, held, "$expr")
	gteArgs := mustLookupArray(t, heldExpr, "$gte")
	if len(gteArgs) != 2 || gteArgs[0] != "$claim_expires_at" || gteArgs[1] != "$$NOW" {
		t.Fatalf("LeaseHeldFilter $gte = %+v", gteArgs)
	}

	notDue := persist.NotDueFilter(testJobID)
	notDueExpr := mustLookupDoc(t, notDue, "$expr")
	gtArgs := mustLookupArray(t, notDueExpr, "$gt")
	if len(gtArgs) != 2 || gtArgs[0] != "$not_before" || gtArgs[1] != "$$NOW" {
		t.Fatalf("NotDueFilter $gt = %+v", gtArgs)
	}

	notDueRetry := persist.NotDueRetryFilter(testJobID, 4)
	if gen, _ := bsonLookup(t, notDueRetry, "dispatch.generation"); gen != 4 {
		t.Fatalf("NotDueRetryFilter gen = %v", gen)
	}

	if intent, _ := bsonLookup(t, notDueRetry, "dispatch.intent"); intent != dispatch.IntentRetry {
		t.Fatalf("NotDueRetryFilter intent = %v", intent)
	}

	ndExpr := mustLookupDoc(t, notDueRetry, "$expr")
	ndGt := mustLookupArray(t, ndExpr, "$gt")
	if len(ndGt) != 2 || ndGt[0] != "$not_before" || ndGt[1] != "$$NOW" {
		t.Fatalf("NotDueRetryFilter $gt = %+v", ndGt)
	}

	pending := persist.PendingFilter()
	statusIn := mustLookupDoc(t, pending, "status")
	allowed := mustLookupArray(t, statusIn, "$in")
	if len(allowed) != 2 || allowed[0] != string(domain.StatusQueued) || allowed[1] != string(domain.StatusDead) {
		t.Fatalf("PendingFilter status $in = %+v", allowed)
	}

	if ds, _ := bsonLookup(t, pending, "dispatch.status"); ds != dispatch.StatusPending {
		t.Fatalf("PendingFilter dispatch.status = %v", ds)
	}

	scan := persist.LeaseScanFilter()
	if st, _ := bsonLookup(t, scan, "status"); st != string(domain.StatusRunning) {
		t.Fatalf("LeaseScanFilter status = %v", st)
	}

	heal := persist.HealingFilter(30000)
	if ds, _ := bsonLookup(t, heal, "dispatch.status"); ds != dispatch.StatusPublished {
		t.Fatalf("HealingFilter dispatch.status = %v", ds)
	}

	healID := persist.HealPublishedFilter(testJobID, 4, 30000)
	if gen, _ := bsonLookup(t, healID, "dispatch.generation"); gen != 4 {
		t.Fatalf("HealPublishedFilter gen = %v", gen)
	}

	promote := persist.PromoteDueRetryFilter(testJobID, 2)
	if intent, _ := bsonLookup(t, promote, "dispatch.intent"); intent != dispatch.IntentRetry {
		t.Fatalf("PromoteDueRetryFilter intent = %v", intent)
	}

	replayFilter := persist.ReplayFilter(testJobID)
	replayExpr := mustLookupDoc(t, replayFilter, "$expr")
	replayLt := mustLookupArray(t, replayExpr, "$lt")
	if len(replayLt) != 2 || replayLt[0] != "$replay_count" || replayLt[1] != domain.ReplayCap {
		t.Fatalf("ReplayFilter $lt = %+v, want [$replay_count %d]", replayLt, domain.ReplayCap)
	}
}

func TestPendingDispatchClearsOptionalFieldsWithoutDuplicateKeys(t *testing.T) {
	t.Parallel()

	pipelines := [...]struct {
		name     string
		pipeline mongo.Pipeline
	}{
		{name: "CapDead", pipeline: persist.CapDeadPipeline()},
		{name: "EnqueuePending", pipeline: persist.EnqueuePendingPipeline()},
		{name: "LeaseRecover", pipeline: persist.LeaseRecoverPipeline()},
		{name: "Replay", pipeline: persist.ReplayPipeline("ops")},
	}

	for _, tc := range pipelines {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			setStage, ok := findSetStage(tc.pipeline)
			if !ok {
				t.Fatal("missing $set")
			}

			disp := mustLookupDoc(t, setStage, "dispatch")
			for _, field := range [...]string{"published_at", "not_before", "attempt"} {
				if val, exists := bsonLookup(t, disp, field); !exists || val != "$$REMOVE" {
					t.Fatalf("%s dispatch.%s = %v (exists=%v), want $$REMOVE", tc.name, field, val, exists)
				}
			}
		})
	}
}

func TestOutcomeAndCapPipelinesStructure(t *testing.T) {
	t.Parallel()

	successPipe := persist.OutcomePipeline(deliver.OutcomeIn{Status: domain.StatusSucceeded})

	setStage, ok := findSetStage(successPipe)
	if !ok {
		t.Fatal("success pipeline missing $set")
	}

	if _, rotated := bsonLookup(t, setStage, "dispatch"); rotated {
		t.Fatalf("success pipeline must not rotate dispatch: %+v", setStage)
	}

	if ds, _ := bsonLookup(t, setStage, "dispatch.status"); ds != dispatch.StatusPublished {
		t.Fatalf("success dispatch.status = %v, want published", ds)
	}

	pubAt := mustLookupDoc(t, setStage, "dispatch.published_at")
	ifNull := mustLookupArray(t, pubAt, "$ifNull")
	if len(ifNull) != 2 || ifNull[0] != "$dispatch.published_at" || ifNull[1] != "$$NOW" {
		t.Fatalf("success dispatch.published_at $ifNull = %+v", ifNull)
	}

	retryPipe := persist.OutcomePipeline(deliver.OutcomeIn{
		Status:       domain.StatusQueued,
		DelaySeconds: 2,
		Queue:        "jobs.delay.2s",
		AttemptsDone: 1,
	})
	if len(retryPipe) < 3 {
		t.Fatalf("retryPipe len = %d", len(retryPipe))
	}

	retrySet, ok := retryPipe[len(retryPipe)-1][0].Value.(bson.D)
	if !ok {
		t.Fatalf("retry final stage = %+v", retryPipe[len(retryPipe)-1])
	}

	retryDisp := mustLookupDoc(t, retrySet, "dispatch")
	if countKeys(retryDisp, "attempt") != 1 || countKeys(retryDisp, "not_before") != 1 {
		t.Fatalf("duplicate keys in retry dispatch: %+v", retryDisp)
	}

	if att, _ := bsonLookup(t, retryDisp, "attempt"); att != 1 {
		t.Fatalf("retry dispatch.attempt = %v, want 1", att)
	}

	if pub, _ := bsonLookup(t, retryDisp, "published_at"); pub != "$$REMOVE" {
		t.Fatalf("retry dispatch.published_at = %v, want $$REMOVE", pub)
	}

	nb := mustLookupDoc(t, retryDisp, "not_before")
	nbAdd := mustLookupArray(t, nb, "$add")
	if len(nbAdd) != 2 || nbAdd[0] != "$$NOW" || nbAdd[1] != int64(2000) {
		t.Fatalf("retry dispatch.not_before $add = %+v", nbAdd)
	}
}

func TestIndexModelsUniqueAndPartial(t *testing.T) {
	t.Parallel()

	models := persist.IndexModels()
	if len(models) != 5 {
		t.Fatalf("IndexModels() len = %d", len(models))
	}

	keys0, ok := models[0].Keys.(bson.D)
	if !ok || keys0[0].Key != "producer_idempotency_key" {
		t.Fatalf("models[0].Keys = %+v", models[0].Keys)
	}

	keys1, ok := models[1].Keys.(bson.D)
	if !ok || len(keys1) != 2 || keys1[0].Key != "status" || keys1[1].Key != "updated_at" || keys1[1].Value != -1 {
		t.Fatalf("models[1].Keys = %+v, want {status:1, updated_at:-1}", models[1].Keys)
	}

	keys2, ok := models[2].Keys.(bson.D)
	if !ok || len(keys2) != 3 ||
		keys2[0].Key != "status" ||
		keys2[1].Key != "dispatch.status" ||
		keys2[2].Key != "dispatch.created_at" {
		t.Fatalf("models[2].Keys = %+v, want {status:1, dispatch.status:1, dispatch.created_at:1}", models[2].Keys)
	}

	var opts3 options.IndexOptions
	for _, fn := range models[3].Options.List() {
		if err := fn(&opts3); err != nil {
			t.Fatal(err)
		}
	}

	partial3, ok := opts3.PartialFilterExpression.(bson.D)
	if !ok {
		t.Fatalf("models[3] missing partialFilterExpression: %+v", opts3.PartialFilterExpression)
	}

	if val, _ := bsonLookup(t, partial3, "status"); val != string(domain.StatusRunning) {
		t.Fatalf("models[3] partial status = %v, want running", val)
	}
}

func TestOutcomeFilterGenerationCAS(t *testing.T) {
	t.Parallel()

	withoutGen := persist.OutcomeFilter(testJobID, "fence", 2, 0)
	if _, hasGen := bsonLookup(t, withoutGen, "dispatch.generation"); hasGen {
		t.Fatalf("OutcomeFilter with gen=0 must omit dispatch.generation: %+v", withoutGen)
	}

	withGen := persist.OutcomeFilter(testJobID, "fence", 2, 5)
	if gen, hasGen := bsonLookup(t, withGen, "dispatch.generation"); !hasGen || gen != 5 {
		t.Fatalf("OutcomeFilter with gen=5 = %v (has=%v)", gen, hasGen)
	}

	if val, _ := bsonLookup(t, withGen, "fence_token"); val != "fence" {
		t.Fatalf("fence_token = %v", val)
	}
}
