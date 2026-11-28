package worker_test

import (
	"net/http"
	"testing"
)

func TestMalformedEnqueueBodies(t *testing.T) {
	t.Parallel()

	cases := [...]struct {
		name string
		body []byte
	}{
		{name: "uppercase id", body: []byte(`{"job_id":"AAAAAAAAAAAAAAAAAAAAAAAA"}`)},
		{
			name: "duplicate job_id field",
			body: []byte(`{"job_id":"0123456789abcdef01234567","job_id":"abcdef0123456789abcdef01"}`),
		},
		{name: "invalid utf-8", body: []byte("{\"job_id\":\"\xff\"}")},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			aux := &stubAux{}
			wkr := newWorker(
				t,
				newStore(newClock()),
				&stubHTTP{code: http.StatusOK},
				aux,
				&recOutbox{},
				newClock(),
				"w1",
			)
			deliv := &memDelivery{body: tc.body}

			err := wkr.Process(t.Context(), deliv)
			if err != nil {
				t.Fatalf("Process() err = %v", err)
			}

			if !deliv.acked.Load() || len(aux.bodies) != 1 {
				t.Fatalf(
					"malformed body must be acked and sent to dlq: acked=%v dlq=%d",
					deliv.acked.Load(),
					len(aux.bodies),
				)
			}
		})
	}
}
