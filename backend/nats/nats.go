package nats

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/cschleiden/go-workflows/backend"
	"github.com/cschleiden/go-workflows/backend/metrics"
	"github.com/cschleiden/go-workflows/internal/metrickeys"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/otel/trace"
)

var _ backend.Backend = (*natsBackend)(nil)

type natsBackend struct {
	conn    *nats.Conn
	js      jetstream.JetStream
	options *Options
	subjs   *subjects

	instancesKV           jetstream.KeyValue
	activeExecKV          jetstream.KeyValue
	timersKV              jetstream.KeyValue
	instancesByCreationKV jetstream.KeyValue
	locksKV               jetstream.KeyValue

	stream jetstream.Stream

	mu                  sync.Mutex
	workflowConsumers   map[string]jetstream.Consumer
	activityConsumers   map[string]jetstream.Consumer
	pendingActivityMsgs map[string]jetstream.Msg // keyed by activity task ID

	timerCancel context.CancelFunc
	timerDone   chan struct{}
}

// NewNATSBackend creates a new NATS JetStream backend. The caller owns the NATS connection
// and is responsible for closing it after calling Close on this backend.
func NewNATSBackend(conn *nats.Conn, opts ...Option) (*natsBackend, error) {
	options := &Options{
		Options:           backend.ApplyOptions(),
		BlockTimeout:      2 * time.Second,
		StreamPrefix:      "wf",
		TimerPollInterval: 500 * time.Millisecond,
	}

	for _, opt := range opts {
		opt(options)
	}

	js, err := jetstream.New(conn)
	if err != nil {
		return nil, fmt.Errorf("creating jetstream context: %w", err)
	}

	ctx := context.Background()

	subjs := newSubjects(options.StreamPrefix)

	stream, err := js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
		Name:     subjs.streamName(),
		Subjects: []string{options.StreamPrefix + ".>"},
		Storage:  jetstream.FileStorage,
		Duplicates: 5 * time.Minute,
		AllowDirect: true,
	})
	if err != nil {
		return nil, fmt.Errorf("creating stream: %w", err)
	}

	instancesKV, err := js.CreateOrUpdateKeyValue(ctx, jetstream.KeyValueConfig{
		Bucket: subjs.instancesBucket(),
	})
	if err != nil {
		return nil, fmt.Errorf("creating instances KV bucket: %w", err)
	}

	activeExecKV, err := js.CreateOrUpdateKeyValue(ctx, jetstream.KeyValueConfig{
		Bucket: subjs.activeExecBucket(),
	})
	if err != nil {
		return nil, fmt.Errorf("creating active executions KV bucket: %w", err)
	}

	timersKV, err := js.CreateOrUpdateKeyValue(ctx, jetstream.KeyValueConfig{
		Bucket: subjs.timersBucket(),
	})
	if err != nil {
		return nil, fmt.Errorf("creating timers KV bucket: %w", err)
	}

	instancesByCreationKV, err := js.CreateOrUpdateKeyValue(ctx, jetstream.KeyValueConfig{
		Bucket: subjs.instancesByCreationBucket(),
	})
	if err != nil {
		return nil, fmt.Errorf("creating instances-by-creation KV bucket: %w", err)
	}

	locksKV, err := js.CreateOrUpdateKeyValue(ctx, jetstream.KeyValueConfig{
		Bucket: subjs.locksBucket(),
	})
	if err != nil {
		return nil, fmt.Errorf("creating locks KV bucket: %w", err)
	}

	timerCtx, timerCancel := context.WithCancel(context.Background())
	timerDone := make(chan struct{})

	nb := &natsBackend{
		conn:    conn,
		js:      js,
		options: options,
		subjs:   subjs,

		instancesKV:           instancesKV,
		activeExecKV:          activeExecKV,
		timersKV:              timersKV,
		instancesByCreationKV: instancesByCreationKV,
		locksKV:               locksKV,

		stream: stream,

		workflowConsumers:   make(map[string]jetstream.Consumer),
		activityConsumers:   make(map[string]jetstream.Consumer),
		pendingActivityMsgs: make(map[string]jetstream.Msg),

		timerCancel: timerCancel,
		timerDone:   timerDone,
	}

	go nb.runTimerPoller(timerCtx, timerDone)

	return nb, nil
}

// Metrics returns the configured metrics client for the backend.
func (nb *natsBackend) Metrics() metrics.Client {
	return nb.options.Metrics.WithTags(metrics.Tags{metrickeys.Backend: "nats"})
}

// Tracer returns the configured trace provider for the backend.
func (nb *natsBackend) Tracer() trace.Tracer {
	return nb.options.TracerProvider.Tracer(backend.TracerName)
}

// Options returns the configured options for the backend.
func (nb *natsBackend) Options() *backend.Options {
	return nb.options.Options
}

// Close stops the timer goroutine. It does NOT close the NATS connection (the caller owns it).
func (nb *natsBackend) Close() error {
	nb.timerCancel()
	<-nb.timerDone
	return nil
}

// FeatureSupported returns true if the given feature is supported by the backend.
func (nb *natsBackend) FeatureSupported(feature backend.Feature) bool {
	switch feature {
	case backend.Feature_Expiration:
		return false
	}
	return true
}
