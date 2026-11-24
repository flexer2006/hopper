package persist

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
)

type Options struct {
	URI, Database, Collection string
	Lease                     time.Duration
}

type OpenClose struct{ Start, Stop func(context.Context) error }

type readyClient interface {
	closer
	hello(ctx context.Context) (bson.M, error)
	createIndexes(ctx context.Context, db, coll string, models []mongo.IndexModel) error
	collection(db, coll string) driverColl
}

type realReadyClient struct{ client *mongo.Client }

type redactedError struct {
	cause error
	msg   string
}

type dialFn func(*options.ClientOptions) (readyClient, error)

const DefaultCloseTimeout = 5 * time.Second

func (e *redactedError) Error() string { return e.msg }

func (e *redactedError) Unwrap() error { return e.cause }

func (r realReadyClient) Disconnect(ctx context.Context) error {
	return r.client.Disconnect(ctx) //nolint:wrapcheck // wrapped by caller
}

func (r realReadyClient) Ping(ctx context.Context, rp *readpref.ReadPref) error {
	return r.client.Ping(ctx, rp) //nolint:wrapcheck // wrapped by caller
}

func (r realReadyClient) hello(ctx context.Context) (bson.M, error) {
	var hello bson.M

	err := r.client.Database("admin").RunCommand(ctx, bson.D{{Key: "hello", Value: 1}}).Decode(&hello)
	if err != nil {
		return nil, err //nolint:wrapcheck // wrapped by ready
	}

	return hello, nil
}

func (r realReadyClient) createIndexes(ctx context.Context, db, coll string, models []mongo.IndexModel) error {
	_, err := r.client.Database(db).Collection(coll).Indexes().CreateMany(ctx, models)

	return err //nolint:wrapcheck // wrapped by ready
}

func (r realReadyClient) collection(db, coll string) driverColl {
	return realDriverColl{coll: r.client.Database(db).Collection(coll)}
}

func mongoDial(clientOpts *options.ClientOptions) (readyClient, error) {
	client, err := mongo.Connect(clientOpts)
	if err != nil {
		return nil, err //nolint:wrapcheck // wrapped and redacted by openWith
	}

	return realReadyClient{client: client}, nil
}

func Open(ctx context.Context, opts Options) (*Store, error) {
	return openWith(ctx, opts, mongoDial)
}

func openWith(ctx context.Context, opts Options, dial dialFn) (*Store, error) {
	opts = withOpenDefaults(opts)
	if !URIHasReplicaSet(opts.URI) {
		return nil, fmt.Errorf("%w: uri missing replicaSet", ErrStandalone)
	}

	client, err := dial(ClientOptions(opts.URI))
	if err != nil {
		return nil, redactURIError("mongo connect", err)
	}

	store, readyErr := ready(ctx, client, opts)
	if readyErr == nil {
		return store, nil
	}

	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), DefaultCloseTimeout)
	defer cancel()

	disErr := client.Disconnect(cleanupCtx)
	if disErr != nil {
		return nil, redactURIError("mongo ready", errors.Join(readyErr, disErr))
	}

	return nil, redactURIError("mongo ready", readyErr)
}

func (s *Store) Open(ctx context.Context, opts Options) error {
	if s == nil {
		return ErrNotOpen
	}

	if s.client != nil {
		return ErrAlreadyOpen
	}

	opened, err := Open(ctx, opts)
	if err != nil {
		return err
	}

	s.adopt(opened)

	return nil
}

func (s *Store) BindOpenClose(opts Options, closeTimeout time.Duration) OpenClose {
	if closeTimeout <= 0 {
		closeTimeout = DefaultCloseTimeout
	}

	return OpenClose{
		Start: func(ctx context.Context) error {
			err := s.Open(ctx, opts)
			if err != nil {
				return fmt.Errorf("mongo open: %w", err)
			}

			return nil
		},
		Stop: func(ctx context.Context) error {
			stopCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), closeTimeout)
			defer cancel()

			return s.Close(stopCtx)
		},
	}
}

func (s *Store) adopt(opened *Store) {
	s.coll = opened.coll
	s.now = opened.now
	s.newFence = opened.newFence
	s.client = opened.client
	s.lease = opened.lease
}

func withOpenDefaults(opts Options) Options {
	if opts.Database == "" {
		opts.Database = "hopper"
	}

	if opts.Collection == "" {
		opts.Collection = "jobs"
	}

	if opts.Lease <= 0 {
		opts.Lease = defaultLease
	}

	return opts
}

func ready(ctx context.Context, client readyClient, opts Options) (*Store, error) {
	err := client.Ping(ctx, readpref.Primary())
	if err != nil {
		return nil, fmt.Errorf("mongo ping: %w", err)
	}

	hello, err := client.hello(ctx)
	if err != nil {
		return nil, fmt.Errorf("mongo hello: %w", err)
	}

	_, err = SetNameFromHello(hello)
	if err != nil {
		return nil, err
	}

	err = client.createIndexes(ctx, opts.Database, opts.Collection, IndexModels())
	if err != nil {
		return nil, fmt.Errorf("mongo indexes: %w", err)
	}

	jobs := new(mongoColl)
	jobs.coll = client.collection(opts.Database, opts.Collection)

	store := new(Store)
	store.coll = jobs
	store.now = func() time.Time { return time.Now().UTC() }
	store.newFence = randomFence
	store.lease = opts.Lease
	store.client = client

	return store, nil
}

func redactURIError(op string, err error) error {
	if err == nil {
		return nil
	}

	if urlErr, ok := errors.AsType[*url.Error](err); ok {
		urlErr.URL = redactURI(urlErr.URL)
	}

	raw := err.Error()

	clean := redactCredentialsInText(raw)
	if clean == raw {
		return fmt.Errorf("%s: %w", op, err)
	}

	var cause error

	switch {
	case errors.Is(err, ErrStandalone):
		cause = ErrStandalone
	case errors.Is(err, context.Canceled):
		cause = context.Canceled
	case errors.Is(err, context.DeadlineExceeded):
		cause = context.DeadlineExceeded
	}

	return &redactedError{
		cause: cause,
		msg:   fmt.Sprintf("%s: %s", op, clean),
	}
}

func redactURI(raw string) string {
	return redactCredentialsInText(raw)
}

func redactCredentialsInText(text string) string {
	const schemeSep = "://"

	var builder strings.Builder

	rest := text
	changed := false

	for {
		idx := strings.Index(rest, schemeSep)
		if idx < 0 {
			if !changed {
				return text
			}

			builder.WriteString(rest)

			return builder.String()
		}

		prefixEnd := idx + len(schemeSep)
		builder.WriteString(rest[:prefixEnd])
		rest = rest[prefixEnd:]

		atIdx := findUserinfoEnd(rest)
		if atIdx >= 0 {
			builder.WriteString("[redacted]@")

			rest = rest[atIdx+1:]
			changed = true
		}
	}
}

func findUserinfoEnd(afterScheme string) int {
	for i := range len(afterScheme) {
		switch afterScheme[i] {
		case '@':
			return i
		case '/', ' ', '\t', '\n', '\r', '"', '\'':
			return -1
		}
	}

	return -1
}
