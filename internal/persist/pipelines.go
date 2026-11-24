package persist

import (
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/flexer2006/hopper/internal/deliver"
	"github.com/flexer2006/hopper/internal/dispatch"
	"github.com/flexer2006/hopper/internal/domain"
)

func historyConcat() bson.D {
	return bson.D{{Key: opSlice, Value: bson.A{
		bson.D{{Key: opConcatArrays, Value: bson.A{
			bson.A{"$dispatch"},
			bson.D{{Key: opIfNull, Value: bson.A{"$dispatch_history", bson.A{}}}},
		}}},
		dispatchHistoryCap,
	}}}
}

func appendAttempts(rows []domain.Attempt) bson.D {
	return bson.D{{Key: opConcatArrays, Value: bson.A{
		bson.D{{Key: opIfNull, Value: bson.A{pathAttempts, bson.A{}}}},
		mapAttempts(rows),
	}}}
}

func pendingDispatch(intent, queue string, cycle any) bson.D {
	return bson.D{
		{Key: "generation", Value: bson.D{{Key: opAdd, Value: bson.A{"$dispatch.generation", 1}}}},
		{Key: "intent", Value: intent},
		{Key: "queue", Value: queue},
		{Key: fStatus, Value: dispatch.StatusPending},
		{Key: "created_at", Value: serverNow},
		{Key: fCycle, Value: cycle},
		{Key: "published_at", Value: opRemove},
		{Key: fNotBefore, Value: opRemove},
		{Key: "attempt", Value: opRemove},
	}
}

func setField(doc bson.D, key string, val any) bson.D {
	for i := range doc {
		if doc[i].Key == key {
			doc[i].Value = val

			return doc
		}
	}

	return append(doc, bson.E{Key: key, Value: val})
}

func unsetFence() bson.D {
	return bson.D{{Key: opUnset, Value: bson.A{fFenceToken, "claimed_by", fClaimExpiresAt}}}
}

func statusDispatchPipeline(status domain.Status, intent, queue string) mongo.Pipeline {
	return mongo.Pipeline{
		bson.D{{Key: opSet, Value: bson.D{
			{Key: fStatus, Value: string(status)},
			{Key: fUpdatedAt, Value: serverNow},
			{Key: fDispatchHistory, Value: historyConcat()},
			{Key: fDispatch, Value: pendingDispatch(intent, queue, pathCycle)},
		}}},
		unsetFence(),
		bson.D{{Key: opUnset, Value: bson.A{fNotBefore}}},
	}
}

func CapDeadPipeline() mongo.Pipeline {
	return statusDispatchPipeline(domain.StatusDead, dispatch.IntentDLQ, domain.QueueDLQ)
}

func EnqueuePendingPipeline() mongo.Pipeline {
	return mongo.Pipeline{
		bson.D{{Key: opSet, Value: bson.D{
			{Key: fUpdatedAt, Value: serverNow},
			{Key: fDispatchHistory, Value: historyConcat()},
			{Key: fDispatch, Value: pendingDispatch(dispatch.IntentEnqueue, domain.QueueJobs, pathCycle)},
		}}},
		bson.D{{Key: opUnset, Value: bson.A{fNotBefore}}},
	}
}

func LeaseRecoverPipeline() mongo.Pipeline {
	return statusDispatchPipeline(domain.StatusQueued, dispatch.IntentEnqueue, domain.QueueJobs)
}

func ReplayPipeline(by string) mongo.Pipeline {
	entry := bson.D{
		{Key: "at", Value: serverNow},
		{Key: "by", Value: by},
		{Key: "from_cycle", Value: pathCycle},
		{Key: "to_cycle", Value: bson.D{{Key: opAdd, Value: bson.A{pathCycle, 1}}}},
	}

	return mongo.Pipeline{
		bson.D{{Key: opSet, Value: bson.D{
			{Key: fStatus, Value: string(domain.StatusQueued)},
			{Key: fCycle, Value: bson.D{{Key: opAdd, Value: bson.A{pathCycle, 1}}}},
			{Key: "attempts_done", Value: 0},
			{Key: "delivery_starts", Value: 0},
			{Key: "replay_count", Value: bson.D{{Key: opAdd, Value: bson.A{"$replay_count", 1}}}},
			{Key: fUpdatedAt, Value: serverNow},
			{Key: "replay_history", Value: bson.D{{Key: opSlice, Value: bson.A{
				bson.D{{Key: opConcatArrays, Value: bson.A{
					bson.A{entry},
					bson.D{{Key: opIfNull, Value: bson.A{"$replay_history", bson.A{}}}},
				}}},
				replayHistoryCap,
			}}}},
			{Key: fDispatchHistory, Value: historyConcat()},
			{Key: fDispatch, Value: pendingDispatch(
				dispatch.IntentEnqueue,
				domain.QueueJobs,
				bson.D{{Key: opAdd, Value: bson.A{pathCycle, 1}}},
			)},
		}}},
		unsetFence(),
		bson.D{{Key: opUnset, Value: bson.A{fNotBefore}}},
	}
}

func OutcomePipeline(in deliver.OutcomeIn) mongo.Pipeline {
	set := bson.D{
		{Key: fAttempts, Value: appendAttempts(in.Attempts)},
		{Key: "attempts_done", Value: in.AttemptsDone},
		{Key: fStatus, Value: string(in.Status)},
		{Key: fUpdatedAt, Value: serverNow},
	}

	stages := mongo.Pipeline{
		bson.D{{Key: opSet, Value: set}},
		unsetFence(),
	}

	if in.Status == domain.StatusSucceeded {
		set = append(set,
			bson.E{Key: fDispatchStatus, Value: dispatch.StatusPublished},
			bson.E{Key: fPublishedAt, Value: bson.D{{Key: opIfNull, Value: bson.A{"$" + fPublishedAt, serverNow}}}},
		)
		stages[0] = bson.D{{Key: opSet, Value: set}}

		return append(stages, bson.D{{Key: opUnset, Value: bson.A{fNotBefore}}})
	}

	return append(stages, retryOutcomeStages(in)...)
}

func retryOutcomeStages(in deliver.OutcomeIn) mongo.Pipeline {
	intent := dispatch.IntentRetry
	queue := in.Queue

	if in.Status == domain.StatusDead {
		intent = dispatch.IntentDLQ
		queue = domain.QueueDLQ
	}

	if queue == "" {
		queue = domain.QueueJobs
	}

	dispatchSet := pendingDispatch(intent, queue, pathCycle)
	dispatchSet = setField(dispatchSet, "attempt", in.AttemptsDone)

	setFields := bson.D{
		{Key: fDispatchHistory, Value: historyConcat()},
		{Key: fDispatch, Value: dispatchSet},
	}

	extra := make(mongo.Pipeline, 0, 1)

	if in.DelaySeconds > 0 {
		due := bson.D{{Key: opAdd, Value: bson.A{serverNow, int64(in.DelaySeconds) * msPerSecond}}}

		dispatchSet = setField(dispatchSet, fNotBefore, due)

		setFields[1].Value = dispatchSet
		setFields = append(setFields, bson.E{Key: fNotBefore, Value: due})
	} else {
		extra = mongo.Pipeline{bson.D{{Key: opUnset, Value: bson.A{fNotBefore}}}}
	}

	return append(extra, bson.D{{Key: opSet, Value: setFields}})
}
