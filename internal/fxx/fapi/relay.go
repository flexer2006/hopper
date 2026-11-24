package fapi

import (
	"go.uber.org/fx"
	"go.uber.org/zap"

	"github.com/flexer2006/hopper/internal/dispatch"
	"github.com/flexer2006/hopper/internal/enqueue"
	"github.com/flexer2006/hopper/internal/platform"
	"github.com/flexer2006/hopper/internal/query"
	"github.com/flexer2006/hopper/internal/replay"
)

type relayHolder struct{ relay *dispatch.Relay }

type relayIn struct {
	fx.In

	Jobs      dispatch.Jobs      `optional:"true"`
	Publisher dispatch.Publisher `optional:"true"`
	Log       *zap.Logger
	Cfg       *platform.Config
}

type enqueueIn struct {
	fx.In

	Store  enqueue.Store `optional:"true"`
	Holder *relayHolder
}

type queryIn struct {
	fx.In

	Store query.Store `optional:"true"`
}

type replayIn struct {
	fx.In

	Store  replay.Store `optional:"true"`
	Holder *relayHolder
}

type relayLife struct {
	fx.In

	LC     fx.Lifecycle
	Holder *relayHolder
}

func newRelayHolder(in relayIn) *relayHolder {
	holder := new(relayHolder)
	holder.relay = dispatch.NewRelayFrom(in.Jobs, in.Publisher, in.Cfg, in.Log)

	return holder
}

func startHeldRelay(in relayLife) {
	if in.Holder == nil || in.Holder.relay == nil {
		return
	}

	hooks := in.Holder.relay.BindStart()
	in.LC.Append(fx.Hook{OnStart: hooks.Start, OnStop: hooks.Stop})
}

func asPublisher[T any](holder *relayHolder) T {
	var zero T
	if holder == nil || holder.relay == nil {
		return zero
	}

	pub, ok := any(holder.relay).(T)
	if !ok {
		return zero
	}

	return pub
}

func newEnqueue(in enqueueIn) *enqueue.Service {
	if in.Store == nil {
		return nil
	}

	return enqueue.NewService(in.Store, asPublisher[enqueue.Publisher](in.Holder))
}

func newQuery(in queryIn) *query.Service {
	if in.Store == nil {
		return nil
	}

	return query.NewService(in.Store)
}

func newReplay(in replayIn) *replay.Service {
	if in.Store == nil {
		return nil
	}

	return replay.NewService(in.Store, asPublisher[replay.Publisher](in.Holder))
}
