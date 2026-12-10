package persist //nolint:testpackage // unexported closer, adopt, readyClient, Store fields

import (
	"context"
	"errors"
	"net/url"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"

	"github.com/flexer2006/hopper/internal/testutil"
)

type fakeClient struct {
	pingErr, disconnectErr error
	pings, disconnects     int
}

type fakeReadyClient struct {
	helloErr, indexErr error
	drv                driverColl
	helloDoc           bson.M
	gotDB, gotColl     string
	fakeClient         //nolint:embeddedstructfieldcheck // fieldalignment requires optimal order
	gotModels          []mongo.IndexModel
}

const replicaURI = "mongodb://localhost:27017/?replicaSet=rs0"

func (f *fakeClient) Ping(_ context.Context, _ *readpref.ReadPref) error {
	f.pings++

	return f.pingErr
}

func (f *fakeClient) Disconnect(_ context.Context) error {
	f.disconnects++

	return f.disconnectErr
}

func (f *fakeReadyClient) hello(_ context.Context) (bson.M, error) {
	if f.helloErr != nil {
		return nil, f.helloErr
	}

	return f.helloDoc, nil
}

func (f *fakeReadyClient) createIndexes(
	_ context.Context,
	db, coll string,
	models []mongo.IndexModel,
) error {
	f.gotDB = db
	f.gotColl = coll
	f.gotModels = models

	return f.indexErr
}

func (f *fakeReadyClient) collection(db, coll string) driverColl {
	f.gotDB = db
	f.gotColl = coll

	return f.drv
}

func TestStoreOpenNilReceiver(t *testing.T) {
	t.Parallel()

	var store *Store

	err := store.Open(t.Context(), Options{URI: replicaURI})
	if !errors.Is(err, ErrNotOpen) {
		t.Fatalf("(*Store)(nil).Open() err = %v, want ErrNotOpen", err)
	}
}

func TestStoreOpenRejectsAlreadyOpenWithoutDialing(t *testing.T) {
	t.Parallel()

	client := new(fakeClient{})

	store := new(Store)
	store.client = client

	err := store.Open(t.Context(), Options{URI: replicaURI})
	if !errors.Is(err, ErrAlreadyOpen) {
		t.Fatalf("Open() on open store err = %v, want ErrAlreadyOpen", err)
	}

	if client.disconnects != 0 {
		t.Fatalf("Open() disconnected the live client %d times, want 0", client.disconnects)
	}

	if store.client != client {
		t.Fatal("Open() replaced the live client")
	}
}

func TestStoreAdoptCopiesEveryField(t *testing.T) {
	t.Parallel()

	client := new(fakeClient{})

	now := testutil.BaseTime
	fence := func() (string, error) { return "fence", nil }

	opened := new(Store)
	opened.coll = new(mongoColl{coll: new(fakeDriverColl{})})
	opened.now = now
	opened.newFence = fence
	opened.client = client
	opened.lease = 42 * time.Second

	store := new(Store)
	store.adopt(opened)

	if store.coll != opened.coll || store.client != client || store.lease != 42*time.Second {
		t.Fatalf("adopt() = %+v, want fields of %+v", store, opened)
	}

	if store.now == nil || !store.now().Equal(now()) {
		t.Fatal("adopt() did not carry now")
	}

	got, err := store.newFence()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got != "fence" {
		t.Fatalf("adopt() newFence = %q %v", got, err)
	}
}

func TestStoreCloseReleasesClientAndPingReportsNotOpen(t *testing.T) {
	t.Parallel()

	client := new(fakeClient{})

	store := new(Store)
	store.coll = new(mongoColl{coll: new(fakeDriverColl{})})
	store.client = client

	err := store.Ping(t.Context())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if client.pings != 1 {
		t.Fatalf("Ping() before Close err = %v pings = %d", err, client.pings)
	}

	err = store.Close(t.Context())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if client.disconnects != 1 {
		t.Fatalf("Close() err = %v disconnects = %d", err, client.disconnects)
	}

	err = store.Ping(t.Context())
	if !errors.Is(err, ErrNotOpen) {
		t.Fatalf("Ping() after Close err = %v, want ErrNotOpen", err)
	}

	if client.pings != 1 {
		t.Fatalf("Ping() after Close reached the driver (%d pings)", client.pings)
	}

	err = store.Close(t.Context())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if client.disconnects != 1 {
		t.Fatalf("second Close() err = %v disconnects = %d, want idempotent", err, client.disconnects)
	}

	if store.coll == nil {
		t.Fatal("Close() dropped coll; post-close calls must surface driver errors, not nil dereferences")
	}
}

func TestStoreCloseKeepsClientOnDisconnectError(t *testing.T) {
	t.Parallel()

	want := errors.New("disconnect")

	client := new(fakeClient{disconnectErr: want})

	store := new(Store)
	store.client = client

	err := store.Close(t.Context())
	if !errors.Is(err, want) {
		t.Fatalf("Close() err = %v, want %v", err, want)
	}

	if store.client != client {
		t.Fatal("Close() released the client despite a failed Disconnect")
	}
}

func TestStorePingPropagatesDriverError(t *testing.T) {
	t.Parallel()

	want := errors.New("ping")

	store := new(Store)
	store.client = new(fakeClient{pingErr: want})

	err := store.Ping(t.Context())
	if !errors.Is(err, want) {
		t.Fatalf("Ping() err = %v, want %v", err, want)
	}
}

func TestBindOpenCloseStartWrapsOpen(t *testing.T) {
	t.Parallel()

	store := new(Store)

	hooks := store.BindOpenClose(Options{}, 0)

	err := hooks.Start(t.Context())
	if !errors.Is(err, ErrStandalone) {
		t.Fatalf("start err = %v, want ErrStandalone", err)
	}

	err = hooks.Stop(t.Context())
	if err != nil {
		t.Fatalf("stop on unopened store = %v", err)
	}
}

func TestBindOpenCloseStopDisconnects(t *testing.T) {
	t.Parallel()

	client := new(fakeClient{})

	store := new(Store)
	store.client = client

	hooks := store.BindOpenClose(Options{}, time.Second)

	err := hooks.Stop(t.Context())
	if err != nil {
		t.Fatal(err)
	}

	if client.disconnects != 1 {
		t.Fatalf("disconnects = %d, want 1", client.disconnects)
	}
}

func TestOpenWithReadySeam(t *testing.T) {
	t.Parallel()

	t.Run("success", func(t *testing.T) {
		t.Parallel()

		fc := new(fakeReadyClient{
			helloDoc: bson.M{"setName": "rs0"},
			drv:      new(fakeDriverColl{}),
		})

		store, err := openWith(
			t.Context(),
			Options{URI: replicaURI},
			func(_ *options.ClientOptions) (readyClient, error) {
				return fc, nil
			},
		)
		if err != nil {
			t.Fatalf("openWith() err = %v", err)
		}

		if store == nil || store.lease != defaultLease || fc.gotDB != "hopper" || fc.gotColl != "jobs" {
			t.Fatalf("openWith() = %+v db=%s coll=%s", store, fc.gotDB, fc.gotColl)
		}

		if len(fc.gotModels) != 5 {
			t.Fatalf("indexes created = %d, want 5", len(fc.gotModels))
		}
	})

	t.Run("dial error redacts credentials", func(t *testing.T) {
		t.Parallel()

		secret := "s3cr3tPass"
		_, err := openWith(t.Context(), Options{
			URI: "mongodb://alice:" + secret + "@db.example:27017/hopper?replicaSet=rs0",
		}, func(_ *options.ClientOptions) (readyClient, error) {
			return nil, new(url.Error{
				Op:  "parse",
				URL: "mongodb://alice:" + secret + "@db.example:27017/hopper?replicaSet=rs0",
				Err: errors.New("bad port"),
			})
		})
		if err == nil {
			t.Fatal("expected error, got nil")
		}
		if strings.Contains(err.Error(), secret) {
			t.Fatalf("dial error leaked secret or nil: %v", err)
		}

		if !strings.Contains(err.Error(), "[redacted]@db.example") {
			t.Fatalf("dial error missing redaction marker: %v", err)
		}
	})

	t.Run("ready errors disconnect and redact", func(t *testing.T) {
		t.Parallel()

		pingFail := new(fakeReadyClient{})
		pingFail.pingErr = errors.New("mongodb://u:p1@h/db")

		idxFail := new(fakeReadyClient{
			helloDoc: bson.M{"setName": "rs0"},
			indexErr: errors.New("idx"),
		})
		idxFail.disconnectErr = errors.New("disc")

		cases := [...]struct {
			want   error
			client *fakeReadyClient
			name   string
		}{
			{
				name:   "ping",
				client: pingFail,
			},
			{
				name:   "hello",
				client: new(fakeReadyClient{helloErr: errors.New("hello failed")}),
				want:   nil,
			},
			{
				name:   "standalone",
				client: new(fakeReadyClient{helloDoc: bson.M{}}),
				want:   ErrStandalone,
			},
			{
				name:   "indexes",
				client: idxFail,
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()

				_, err := openWith(
					t.Context(),
					Options{URI: replicaURI},
					func(_ *options.ClientOptions) (readyClient, error) {
						return tc.client, nil
					},
				)
				if err == nil {
					t.Fatal("expected error")
				}

				if tc.client.disconnects != 1 {
					t.Fatalf("disconnects = %d, want 1", tc.client.disconnects)
				}

				if tc.want != nil && !errors.Is(err, tc.want) {
					t.Fatalf("err = %v, want %v", err, tc.want)
				}

				if strings.Contains(err.Error(), "p1@") {
					t.Fatalf("leaked password in err: %v", err)
				}
			})
		}
	})
}

func TestOpenRedactsCredentialsFromInvalidURI(t *testing.T) {
	t.Parallel()

	const secret = "topSecret%Pass#Word"
	uri := "mongodb://alice:" + secret + "@localhost:27017/hopper?replicaSet=rs0"

	_, err := Open(t.Context(), Options{URI: uri})
	if err == nil {
		t.Fatal("expected Open error for malformed password")
	}

	if strings.Contains(err.Error(), secret) || strings.Contains(err.Error(), "topSecret") {
		t.Fatalf("Open() leaked credentials in error: %v", err)
	}
}

func TestRedactURIErrorPreservesSentinels(t *testing.T) {
	t.Parallel()

	if redactURIError("op", nil) != nil {
		t.Fatal("nil error must stay nil")
	}

	raw := errors.New("mongodb://u:secret@h/db: " + context.Canceled.Error())
	wrapped := redactURIError("dial", errors.Join(context.Canceled, raw))
	if !errors.Is(wrapped, context.Canceled) || strings.Contains(wrapped.Error(), "secret") {
		t.Fatalf("wrapped = %v", wrapped)
	}

	if re, ok := errors.AsType[*redactedError](wrapped); !ok || !errors.Is(re.Unwrap(), context.Canceled) {
		t.Fatalf("redactedError unwrap = %v", wrapped)
	}
}
