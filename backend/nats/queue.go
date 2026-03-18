package nats

import (
	"context"
	"fmt"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/cschleiden/go-workflows/workflow"
)

func (nb *natsBackend) PrepareWorkflowQueues(ctx context.Context, queues []workflow.Queue) error {
	nb.mu.Lock()
	defer nb.mu.Unlock()

	for _, queue := range queues {
		queueStr := string(queue)
		if _, exists := nb.workflowConsumers[queueStr]; exists {
			continue
		}

		cons, err := nb.js.CreateOrUpdateConsumer(ctx, nb.subjs.streamName(), jetstream.ConsumerConfig{
			Durable:       fmt.Sprintf("%s-wf-%s", nb.options.StreamPrefix, queueStr),
			FilterSubject: nb.subjs.workflowTaskSubject(queue),
			AckPolicy:     jetstream.AckExplicitPolicy,
			AckWait:       nb.options.WorkflowLockTimeout,
			MaxDeliver:    -1,
			MaxAckPending: -1,
		})
		if err != nil {
			return fmt.Errorf("creating workflow consumer for queue %s: %w", queueStr, err)
		}

		nb.workflowConsumers[queueStr] = cons
	}

	return nil
}

func (nb *natsBackend) PrepareActivityQueues(ctx context.Context, queues []workflow.Queue) error {
	nb.mu.Lock()
	defer nb.mu.Unlock()

	for _, queue := range queues {
		queueStr := string(queue)
		if _, exists := nb.activityConsumers[queueStr]; exists {
			continue
		}

		cons, err := nb.js.CreateOrUpdateConsumer(ctx, nb.subjs.streamName(), jetstream.ConsumerConfig{
			Durable:       fmt.Sprintf("%s-act-%s", nb.options.StreamPrefix, queueStr),
			FilterSubject: nb.subjs.activityTaskSubject(queue),
			AckPolicy:     jetstream.AckExplicitPolicy,
			AckWait:       nb.options.ActivityLockTimeout,
			MaxDeliver:    -1,
			MaxAckPending: -1,
		})
		if err != nil {
			return fmt.Errorf("creating activity consumer for queue %s: %w", queueStr, err)
		}

		nb.activityConsumers[queueStr] = cons
	}

	return nil
}
