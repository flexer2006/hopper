package persist

import "time"

const (
	defaultLease       = 30 * time.Second
	maxPayloadBytes    = 262144
	maxProducerKey     = 256
	maxClaimedBy       = 128
	maxReplayBy        = 128
	fenceBytes         = 16
	dispatchHistoryCap = 50
	replayHistoryCap   = 20
	msPerSecond        = 1000
	firstGeneration    = 1
	defaultScanLimit   = 64
	maxScanLimit       = 256
	serverNow          = "$$NOW"
	opRemove           = "$$REMOVE"
	fID                = "_id"
	fStatus            = "status"
	fNotBefore         = "not_before"
	fFenceToken        = "fence_token"
	fClaimExpiresAt    = "claim_expires_at"
	fUpdatedAt         = "updated_at"
	fPayload           = "payload"
	fDispatchStatus    = "dispatch.status"
	fDispatchHistory   = "dispatch_history"
	fReplayHistory     = "replay_history"
	fDispatch          = "dispatch"
	fDispatchGen       = "dispatch.generation"
	fDispatchIntent    = "dispatch.intent"
	fDispatchQueue     = "dispatch.queue"
	fDispatchNotBefore = "dispatch.not_before"
	fDispatchCreatedAt = "dispatch.created_at"
	fPublishedAt       = "dispatch.published_at"
	fCycle             = "cycle"
	fAttempts          = "attempts"
	pathCycle          = "$cycle"
	pathAttempts       = "$attempts"
	pathNotBefore      = "$not_before"
	pathClaimExpiresAt = "$claim_expires_at"
	opExpr             = "$expr"
	opAdd              = "$add"
	opSet              = "$set"
	opUnset            = "$unset"
	opLt               = "$lt"
	opAnd              = "$and"
	opExists           = "$exists"
	opConcatArrays     = "$concatArrays"
	opIfNull           = "$ifNull"
	opSlice            = "$slice"
)
