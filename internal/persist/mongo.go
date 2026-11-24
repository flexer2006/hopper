package persist

import (
	"context"
	"errors"
	"fmt"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/flexer2006/hopper/internal/deliver"
	"github.com/flexer2006/hopper/internal/dispatch"
	"github.com/flexer2006/hopper/internal/domain"
)

type driverColl interface {
	insertOne(ctx context.Context, doc any) error
	findOne(ctx context.Context, filter any, opts *options.FindOneOptionsBuilder, dst any) error
	findOneAndUpdate(
		ctx context.Context,
		filter, update any,
		opts *options.FindOneAndUpdateOptionsBuilder,
		dst any,
	) error
	findAll(ctx context.Context, filter any, opts *options.FindOptionsBuilder, dst any) error
}

type realDriverColl struct{ coll *mongo.Collection }

type mongoColl struct{ coll driverColl }

func (r realDriverColl) insertOne(ctx context.Context, doc any) error {
	_, err := r.coll.InsertOne(ctx, doc)

	return err //nolint:wrapcheck // mapped by MapDriverError in mongoColl
}

func (r realDriverColl) findOne(
	ctx context.Context,
	filter any,
	opts *options.FindOneOptionsBuilder,
	dst any,
) error {
	if opts == nil {
		return r.coll.FindOne(ctx, filter).Decode(dst) //nolint:wrapcheck // mapped by MapDriverError
	}

	return r.coll.FindOne(ctx, filter, opts).Decode(dst) //nolint:wrapcheck // mapped by MapDriverError
}

func (r realDriverColl) findOneAndUpdate(
	ctx context.Context,
	filter, update any,
	opts *options.FindOneAndUpdateOptionsBuilder,
	dst any,
) error {
	if opts == nil {
		return r.coll.FindOneAndUpdate(ctx, filter, update).Decode(dst) //nolint:wrapcheck // mapped by MapDriverError
	}

	return r.coll.FindOneAndUpdate(ctx, filter, update, opts).Decode(dst) //nolint:wrapcheck // mapped by MapDriverError
}

func (r realDriverColl) findAll(
	ctx context.Context,
	filter any,
	opts *options.FindOptionsBuilder,
	dst any,
) error {
	var (
		cur *mongo.Cursor
		err error
	)

	if opts == nil {
		cur, err = r.coll.Find(ctx, filter)
	} else {
		cur, err = r.coll.Find(ctx, filter, opts)
	}

	if err != nil {
		return err //nolint:wrapcheck // mapped by MapDriverError
	}

	return cur.All(ctx, dst) //nolint:wrapcheck // mapped by MapDriverError
}

func MapDriverError(op string, err error) error {
	if err == nil {
		return nil
	}

	if errors.Is(err, mongo.ErrNoDocuments) {
		return ErrNotFound
	}

	if mongo.IsDuplicateKeyError(err) {
		return ErrDuplicateKey
	}

	return fmt.Errorf("%s: %w", op, err)
}

func (c *mongoColl) insert(ctx context.Context, doc *jobDoc) error {
	return MapDriverError("insert", c.coll.insertOne(ctx, doc))
}

func (c *mongoColl) byID(ctx context.Context, id string) (jobDoc, error) {
	return c.findOne(ctx, bson.D{{Key: fID, Value: id}}, nil)
}

func (c *mongoColl) byProducerKey(ctx context.Context, key string) (jobDoc, error) {
	return c.findOne(ctx, bson.D{{Key: "producer_idempotency_key", Value: key}}, producerKeyProj())
}

func (c *mongoColl) findOne(ctx context.Context, filter, projection bson.D) (jobDoc, error) {
	var (
		doc  jobDoc
		opts *options.FindOneOptionsBuilder
	)

	if len(projection) > 0 {
		opts = options.FindOne().SetProjection(projection)
	}

	err := c.coll.findOne(ctx, filter, opts, &doc)
	if err != nil {
		return jobDoc{}, MapDriverError("find", err)
	}

	return doc, nil
}

func (c *mongoColl) findAndUpdate(
	ctx context.Context,
	filter bson.D,
	pipeline mongo.Pipeline,
	projection bson.D,
) (jobDoc, error) {
	opts := options.FindOneAndUpdate().SetReturnDocument(options.After)
	if len(projection) > 0 {
		opts = opts.SetProjection(projection)
	}

	var doc jobDoc

	err := c.coll.findOneAndUpdate(ctx, filter, pipeline, opts, &doc)
	if err != nil {
		return jobDoc{}, MapDriverError("findAndUpdate", err)
	}

	return doc, nil
}

func (c *mongoColl) claimDue(ctx context.Context, id, worker, fence string, lease time.Duration) (jobDoc, error) {
	return c.findAndUpdate(ctx, ClaimDueFilter(id), ClaimDuePipeline(fence, worker, lease.Milliseconds()), nil)
}

func (c *mongoColl) capDead(ctx context.Context, id string) (jobDoc, error) {
	return c.findAndUpdate(ctx, CapDeadFilter(id), CapDeadPipeline(), intentPostProj())
}

func (c *mongoColl) outcome(ctx context.Context, in deliver.OutcomeIn) (jobDoc, error) {
	proj := intentPostProj()
	if in.Status == domain.StatusSucceeded {
		proj = idProj()
	}

	doc, err := c.findAndUpdate(
		ctx,
		OutcomeFilter(in.ID, in.FenceToken, in.Cycle, in.Generation),
		OutcomePipeline(in),
		proj,
	)
	if errors.Is(err, ErrNotFound) {
		return jobDoc{}, ErrStaleFence
	}

	return doc, err
}

func (c *mongoColl) markPublished(ctx context.Context, id string, generation int) (jobDoc, error) {
	doc, err := c.findAndUpdate(ctx, MarkPublishedFilter(id, generation), MarkPublishedPipeline(), idProj())
	if err == nil {
		return doc, nil
	}

	if !errors.Is(err, ErrNotFound) {
		return jobDoc{}, err
	}

	existing, findErr := c.findOne(ctx, bson.D{{Key: fID, Value: id}}, dispatchCheckProj())
	if findErr != nil {
		return jobDoc{}, findErr
	}

	if existing.Dispatch.Generation == generation && existing.Dispatch.Status == dispatch.StatusPublished {
		return existing, nil
	}

	return jobDoc{}, ErrStaleGeneration
}

func (c *mongoColl) recoverLease(ctx context.Context, id string) (jobDoc, error) {
	return c.findAndUpdate(ctx, LeaseFilter(id), LeaseRecoverPipeline(), idProj())
}

func (c *mongoColl) replay(ctx context.Context, id, by string) (jobDoc, error) {
	doc, err := c.findAndUpdate(ctx, ReplayFilter(id), ReplayPipeline(by), replayPostProj())
	if !errors.Is(err, ErrNotFound) {
		return doc, err
	}

	existing, findErr := c.findOne(ctx, bson.D{{Key: fID, Value: id}}, statusProj())
	if findErr != nil {
		return jobDoc{}, findErr
	}

	if existing.Status != string(domain.StatusDead) {
		return jobDoc{}, ErrReplayNotDead
	}

	return jobDoc{}, ErrReplayCap
}

func (c *mongoColl) skipReason(ctx context.Context, id string) error {
	doc, err := c.findOne(ctx, bson.D{{Key: fID, Value: id}}, statusProj())
	if err != nil {
		return err
	}

	switch domain.Status(doc.Status) {
	case domain.StatusSucceeded, domain.StatusDead:
		return ErrTerminal
	case domain.StatusRunning:
		return c.runningSkip(ctx, id)
	case domain.StatusQueued:
		return c.queuedSkip(ctx, id)
	default:
		return ErrNotFound
	}
}

func (c *mongoColl) runningSkip(ctx context.Context, id string) error {
	_, err := c.findOne(ctx, LeaseHeldFilter(id), idProj())
	if err == nil {
		return ErrLeaseHeld
	}

	if errors.Is(err, ErrNotFound) {
		return ErrNotRunning
	}

	return err
}

func (c *mongoColl) queuedSkip(ctx context.Context, id string) error {
	_, err := c.findOne(ctx, NotDueFilter(id), idProj())
	if err == nil {
		return ErrNotDue
	}

	if errors.Is(err, ErrNotFound) {
		return ErrClaimConflict
	}

	return err
}

func (c *mongoColl) listPending(ctx context.Context, limit int) ([]jobDoc, error) {
	opts := options.Find().
		SetLimit(int64(limit)).
		SetSort(bson.D{{Key: fDispatchCreatedAt, Value: 1}}).
		SetProjection(pendingProj())

	return c.findDocs(ctx, PendingFilter(), opts)
}

func (c *mongoColl) listExpiredLeases(ctx context.Context, limit int) ([]jobDoc, error) {
	opts := options.Find().
		SetLimit(int64(limit)).
		SetProjection(idProj())

	return c.findDocs(ctx, LeaseScanFilter(), opts)
}

func (c *mongoColl) listDueHealing(ctx context.Context, age time.Duration, limit int) ([]jobDoc, error) {
	opts := options.Find().
		SetLimit(int64(limit)).
		SetProjection(healingProj())

	return c.findDocs(ctx, HealingFilter(age.Milliseconds()), opts)
}

func (c *mongoColl) listDead(ctx context.Context, limit int) ([]jobDoc, error) {
	opts := options.Find().
		SetLimit(int64(limit)).
		SetSort(bson.D{{Key: fUpdatedAt, Value: -1}}).
		SetProjection(deadListProj())

	return c.findDocs(ctx, bson.D{{Key: fStatus, Value: string(domain.StatusDead)}}, opts)
}

func (c *mongoColl) promoteDueRetry(ctx context.Context, id string, generation int) (jobDoc, error) {
	doc, err := c.findAndUpdate(ctx, PromoteDueRetryFilter(id, generation), EnqueuePendingPipeline(), casIntentProj())
	if err == nil {
		return doc, nil
	}

	if !errors.Is(err, ErrNotFound) {
		return jobDoc{}, err
	}

	_, notDueErr := c.findOne(ctx, NotDueRetryFilter(id, generation), idProj())
	if notDueErr == nil {
		return jobDoc{}, ErrRetryNotDue
	}

	if !errors.Is(notDueErr, ErrNotFound) {
		return jobDoc{}, notDueErr
	}

	return jobDoc{}, ErrNotFound
}

func (c *mongoColl) startHealing(ctx context.Context, id string, generation int, age time.Duration) (jobDoc, error) {
	return c.findAndUpdate(
		ctx,
		HealPublishedFilter(id, generation, age.Milliseconds()),
		EnqueuePendingPipeline(),
		casIntentProj(),
	)
}

func (c *mongoColl) findDocs(ctx context.Context, filter bson.D, opts *options.FindOptionsBuilder) ([]jobDoc, error) {
	docs := make([]jobDoc, 0)

	err := c.coll.findAll(ctx, filter, opts, &docs)
	if err != nil {
		return nil, MapDriverError("find", err)
	}

	return docs, nil
}

func idProj() bson.D { return bson.D{{Key: fID, Value: 1}} }

func statusProj() bson.D { return bson.D{{Key: fID, Value: 1}, {Key: fStatus, Value: 1}} }

func dispatchCheckProj() bson.D {
	return bson.D{
		{Key: fID, Value: 1},
		{Key: fDispatchGen, Value: 1},
		{Key: fDispatchStatus, Value: 1},
	}
}

func producerKeyProj() bson.D {
	return bson.D{
		{Key: fID, Value: 1},
		{Key: "request_hash", Value: 1},
		{Key: fStatus, Value: 1},
		{Key: fDispatchStatus, Value: 1},
		{Key: fDispatchQueue, Value: 1},
		{Key: fDispatchIntent, Value: 1},
		{Key: fDispatchGen, Value: 1},
	}
}

func replayPostProj() bson.D {
	return bson.D{
		{Key: fID, Value: 1},
		{Key: fStatus, Value: 1},
		{Key: fCycle, Value: 1},
		{Key: fDispatchGen, Value: 1},
	}
}

func casIntentProj() bson.D {
	return bson.D{
		{Key: fID, Value: 1},
		{Key: fCycle, Value: 1},
		{Key: fDispatch, Value: 1},
	}
}

func intentPostProj() bson.D {
	return bson.D{
		{Key: fID, Value: 1},
		{Key: fCycle, Value: 1},
		{Key: fDispatch, Value: 1},
		{Key: fAttempts, Value: bson.D{{Key: opSlice, Value: -1}}},
	}
}

func healingProj() bson.D {
	return bson.D{
		{Key: fID, Value: 1},
		{Key: fCycle, Value: 1},
		{Key: fDispatchQueue, Value: 1},
		{Key: fDispatchIntent, Value: 1},
		{Key: fDispatchGen, Value: 1},
		{Key: fDispatchNotBefore, Value: 1},
	}
}

func pendingProj() bson.D {
	return bson.D{
		{Key: fID, Value: 1},
		{Key: fCycle, Value: 1},
		{Key: fDispatchQueue, Value: 1},
		{Key: fDispatchIntent, Value: 1},
		{Key: fDispatchGen, Value: 1},
		{Key: fDispatchNotBefore, Value: 1},
		{Key: fAttempts, Value: bson.D{{Key: opSlice, Value: -1}}},
	}
}

func deadListProj() bson.D {
	return bson.D{
		{Key: fPayload, Value: 0},
		{Key: fAttempts, Value: 0},
		{Key: fDispatchHistory, Value: 0},
		{Key: fReplayHistory, Value: 0},
	}
}
