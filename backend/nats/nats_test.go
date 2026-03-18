package nats

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/cschleiden/go-workflows/backend"
	"github.com/cschleiden/go-workflows/backend/history"
	"github.com/cschleiden/go-workflows/backend/test"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

const natsURL = "nats://localhost:4222"

func Test_NATSBackend(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	setup := getCreateBackend(t)
	test.BackendTest(t, setup, nil)
}

func Test_EndToEndNATSBackend(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	setup := getCreateBackend(t)
	test.EndToEndBackendTest(t, setup, nil)
}

func getCreateBackend(t *testing.T) func(options ...backend.BackendOption) test.TestBackend {
	t.Helper()

	conn, err := nats.Connect(natsURL)
	if err != nil {
		t.Skipf("NATS not available at %s: %v", natsURL, err)
	}
	t.Cleanup(func() { conn.Close() })

	return func(options ...backend.BackendOption) test.TestBackend {
		js, err := jetstream.New(conn)
		if err != nil {
			panic(err)
		}

		ctx := context.Background()

		// Clean up all streams and KV buckets for test isolation
		cleanupNATS(ctx, js)

		b, err := NewNATSBackend(conn,
			WithBlockTimeout(10*time.Millisecond),
			WithTimerPollInterval(50*time.Millisecond),
			WithBackendOptions(options...),
		)
		if err != nil {
			panic(err)
		}

		return b
	}
}

func cleanupNATS(ctx context.Context, js jetstream.JetStream) {
	// Delete all streams
	streamLister := js.ListStreams(ctx)
	for s := range streamLister.Info() {
		_ = js.DeleteStream(ctx, s.Config.Name)
	}

	// Delete all KV buckets
	kvLister := js.KeyValueStores(ctx)
	for s := range kvLister.Status() {
		_ = js.DeleteKeyValue(ctx, s.Bucket())
	}
}

var _ test.TestBackend = (*natsBackend)(nil)

// GetFutureEvents implements test.TestBackend by listing all timer entries.
func (nb *natsBackend) GetFutureEvents(ctx context.Context) ([]*history.Event, error) {
	keys, err := nb.timersKV.Keys(ctx)
	if err != nil {
		if errors.Is(err, jetstream.ErrNoKeysFound) {
			return nil, nil
		}
		return nil, err
	}

	var events []*history.Event
	for _, key := range keys {
		entry, err := nb.timersKV.Get(ctx, key)
		if err != nil {
			continue
		}

		var timer timerEntry
		if err := json.Unmarshal(entry.Value(), &timer); err != nil {
			continue
		}

		events = append(events, timer.Event)
	}

	return events, nil
}
