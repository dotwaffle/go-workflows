package nats

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/cschleiden/go-workflows/backend"
	"github.com/cschleiden/go-workflows/backend/history"
	"github.com/cschleiden/go-workflows/core"
	"github.com/cschleiden/go-workflows/workflow"
	natsc "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

type activityData struct {
	Instance *core.WorkflowInstance `json:"instance,omitempty"`
	Queue    string                 `json:"queue,omitempty"`
	ID       string                 `json:"id,omitempty"`
	Event    *history.Event         `json:"event,omitempty"`
}

func (nb *natsBackend) GetActivityTask(ctx context.Context, queues []workflow.Queue) (*backend.ActivityTask, error) {
	nb.mu.Lock()
	consumers := make([]jetstream.Consumer, 0, len(queues))
	consumerQueues := make([]workflow.Queue, 0, len(queues))
	for _, q := range queues {
		if cons, ok := nb.activityConsumers[string(q)]; ok {
			consumers = append(consumers, cons)
			consumerQueues = append(consumerQueues, q)
		}
	}
	nb.mu.Unlock()

	for i, cons := range consumers {
		msgs, err := cons.Fetch(1, jetstream.FetchMaxWait(nb.options.BlockTimeout))
		if err != nil {
			if errors.Is(err, jetstream.ErrMsgIteratorClosed) {
				continue
			}
			return nil, fmt.Errorf("fetching activity task: %w", err)
		}

		for msg := range msgs.Messages() {
			var ad activityData
			if err := json.Unmarshal(msg.Data(), &ad); err != nil {
				_ = msg.Nak()
				return nil, fmt.Errorf("unmarshaling activity data: %w", err)
			}

			// Store the NATS message for later acking
			nb.mu.Lock()
			nb.pendingActivityMsgs[ad.ID] = msg
			nb.mu.Unlock()

			return &backend.ActivityTask{
				WorkflowInstance: ad.Instance,
				Queue:            consumerQueues[i],
				ID:               ad.ID,
				ActivityID:       ad.ID,
				Event:            ad.Event,
			}, nil
		}

		if err := msgs.Error(); err != nil && !errors.Is(err, jetstream.ErrMsgIteratorClosed) {
			continue
		}
	}

	return nil, nil
}

func (nb *natsBackend) ExtendActivityTask(ctx context.Context, task *backend.ActivityTask) error {
	nb.mu.Lock()
	msg, ok := nb.pendingActivityMsgs[task.ID]
	nb.mu.Unlock()

	if !ok {
		return fmt.Errorf("no pending NATS message for activity task %s", task.ID)
	}

	return msg.InProgress()
}

func (nb *natsBackend) CompleteActivityTask(ctx context.Context, task *backend.ActivityTask, result *history.Event) error {
	// Read instance state to get the workflow queue
	state, _, err := nb.readInstance(ctx, task.WorkflowInstance)
	if err != nil {
		return fmt.Errorf("reading instance for activity completion: %w", err)
	}

	// Publish result event to pending subject
	eventData, err := marshalEvent(result)
	if err != nil {
		return fmt.Errorf("marshaling activity result: %w", err)
	}

	msg := &natsc.Msg{
		Subject: nb.subjs.pendingSubject(task.WorkflowInstance),
		Data:    eventData,
		Header:  natsc.Header{},
	}
	msg.Header.Set("Nats-Msg-Id", nb.subjs.dedupID("pending", task.WorkflowInstance, result.ID))

	if _, err := nb.js.PublishMsg(ctx, msg); err != nil {
		return fmt.Errorf("publishing activity result: %w", err)
	}

	// Publish workflow task notification
	taskMsg := &natsc.Msg{
		Subject: nb.subjs.workflowTaskSubject(workflow.Queue(state.Queue)),
		Data:    []byte(nb.subjs.instanceKey(task.WorkflowInstance)),
	}

	if _, err := nb.js.PublishMsg(ctx, taskMsg); err != nil {
		return fmt.Errorf("publishing workflow task for activity completion: %w", err)
	}

	// Ack activity task
	nb.mu.Lock()
	actMsg, ok := nb.pendingActivityMsgs[task.ID]
	if ok {
		delete(nb.pendingActivityMsgs, task.ID)
	}
	nb.mu.Unlock()

	if ok {
		if err := actMsg.Ack(); err != nil {
			return fmt.Errorf("acking activity task: %w", err)
		}
	}

	return nil
}
