package nats

import (
	"context"
	"fmt"

	"github.com/cschleiden/go-workflows/backend"
	"github.com/cschleiden/go-workflows/backend/history"
	"github.com/cschleiden/go-workflows/workflow"
	"github.com/nats-io/nats.go"
)

func (nb *natsBackend) SignalWorkflow(ctx context.Context, instanceID string, event *history.Event) error {
	instance, err := nb.readActiveInstanceExecution(ctx, instanceID)
	if err != nil {
		return fmt.Errorf("reading active instance execution: %w", err)
	}

	if instance == nil {
		return backend.ErrInstanceNotFound
	}

	state, _, err := nb.readInstance(ctx, instance)
	if err != nil {
		return err
	}

	eventData, err := marshalEvent(event)
	if err != nil {
		return fmt.Errorf("marshaling signal event: %w", err)
	}

	msg := &nats.Msg{
		Subject: nb.subjs.pendingSubject(instance),
		Data:    eventData,
		Header:  nats.Header{},
	}
	msg.Header.Set("Nats-Msg-Id", nb.subjs.dedupID("pending", instance, event.ID))

	if _, err := nb.js.PublishMsg(ctx, msg); err != nil {
		return fmt.Errorf("publishing signal event: %w", err)
	}

	// Publish workflow task notification
	taskMsg := &nats.Msg{
		Subject: nb.subjs.workflowTaskSubject(workflow.Queue(state.Queue)),
		Data:    []byte(nb.subjs.instanceKey(instance)),
	}

	if _, err := nb.js.PublishMsg(ctx, taskMsg); err != nil {
		return fmt.Errorf("publishing workflow task for signal: %w", err)
	}

	return nil
}
