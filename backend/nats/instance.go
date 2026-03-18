package nats

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/cschleiden/go-workflows/backend"
	"github.com/cschleiden/go-workflows/backend/history"
	"github.com/cschleiden/go-workflows/backend/metadata"
	"github.com/cschleiden/go-workflows/core"
	"github.com/cschleiden/go-workflows/workflow"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

type instanceState struct {
	Queue string `json:"queue"`

	Instance *core.WorkflowInstance     `json:"instance,omitempty"`
	State    core.WorkflowInstanceState `json:"state,omitempty"`

	Metadata *metadata.WorkflowMetadata `json:"metadata,omitempty"`

	CreatedAt   time.Time  `json:"created_at,omitempty"`
	CompletedAt *time.Time `json:"completed_at,omitempty"`

	LastSequenceID int64 `json:"last_sequence_id,omitempty"`
}

func (nb *natsBackend) CreateWorkflowInstance(ctx context.Context, instance *workflow.Instance, event *history.Event) error {
	a := event.Attributes.(*history.ExecutionStartedAttributes)

	// CAS create in activeExecKV — if key exists, instance already exists
	activeInstance, err := json.Marshal(instance)
	if err != nil {
		return fmt.Errorf("marshaling instance: %w", err)
	}

	_, err = nb.activeExecKV.Create(ctx, nb.subjs.activeExecKey(instance.InstanceID), activeInstance)
	if err != nil {
		if errors.Is(err, jetstream.ErrKeyExists) {
			return backend.ErrInstanceAlreadyExists
		}
		return fmt.Errorf("creating active execution: %w", err)
	}

	state := &instanceState{
		Queue:     string(a.Queue),
		Instance:  instance,
		State:     core.WorkflowInstanceStateActive,
		Metadata:  a.Metadata,
		CreatedAt: time.Now(),
	}

	stateData, err := json.Marshal(state)
	if err != nil {
		return fmt.Errorf("marshaling instance state: %w", err)
	}

	if _, err := nb.instancesKV.Put(ctx, nb.subjs.instanceKey(instance), stateData); err != nil {
		return fmt.Errorf("storing instance state: %w", err)
	}

	// Store creation-ordered index entry
	creationKey := fmt.Sprintf("%d.%s.%s", time.Now().UTC().UnixNano(), instance.InstanceID, instance.ExecutionID)
	indexData, err := json.Marshal(nb.subjs.instanceKey(instance))
	if err != nil {
		return fmt.Errorf("marshaling creation index: %w", err)
	}

	if _, err := nb.instancesByCreationKV.Put(ctx, creationKey, indexData); err != nil {
		return fmt.Errorf("storing creation index: %w", err)
	}

	// Publish initial event to pending subject
	eventData, err := marshalEvent(event)
	if err != nil {
		return fmt.Errorf("marshaling initial event: %w", err)
	}

	msg := &nats.Msg{
		Subject: nb.subjs.pendingSubject(instance),
		Data:    eventData,
		Header:  nats.Header{},
	}
	msg.Header.Set("Nats-Msg-Id", nb.subjs.dedupID("pending", instance, event.ID))

	if _, err := nb.js.PublishMsg(ctx, msg); err != nil {
		return fmt.Errorf("publishing initial event: %w", err)
	}

	// Publish workflow task notification
	queue := a.Queue
	if queue == "" {
		queue = workflow.QueueDefault
	}

	taskMsg := &nats.Msg{
		Subject: nb.subjs.workflowTaskSubject(queue),
		Data:    []byte(nb.subjs.instanceKey(instance)),
	}

	if _, err := nb.js.PublishMsg(ctx, taskMsg); err != nil {
		return fmt.Errorf("publishing workflow task notification: %w", err)
	}

	return nil
}

func (nb *natsBackend) GetWorkflowInstanceState(ctx context.Context, instance *core.WorkflowInstance) (core.WorkflowInstanceState, error) {
	// If ExecutionID is empty, look up via activeExecKV
	if instance.ExecutionID == "" {
		activeInstance, err := nb.readActiveInstanceExecution(ctx, instance.InstanceID)
		if err != nil {
			return core.WorkflowInstanceStateActive, err
		}
		if activeInstance == nil {
			return core.WorkflowInstanceStateActive, backend.ErrInstanceNotFound
		}
		instance = activeInstance
	}

	state, _, err := nb.readInstance(ctx, instance)
	if err != nil {
		return core.WorkflowInstanceStateActive, err
	}
	return state.State, nil
}

func (nb *natsBackend) GetWorkflowInstanceHistory(ctx context.Context, instance *core.WorkflowInstance, lastSequenceID *int64) ([]*history.Event, error) {
	subject := nb.subjs.historySubject(instance)

	cons, err := nb.js.OrderedConsumer(ctx, nb.subjs.streamName(), jetstream.OrderedConsumerConfig{
		FilterSubjects: []string{subject},
	})
	if err != nil {
		return nil, fmt.Errorf("creating history consumer: %w", err)
	}

	var events []*history.Event

	for {
		msgs, err := cons.Fetch(100, jetstream.FetchMaxWait(200*time.Millisecond))
		if err != nil {
			if errors.Is(err, jetstream.ErrMsgIteratorClosed) {
				break
			}
			return nil, fmt.Errorf("fetching history events: %w", err)
		}

		count := 0
		for msg := range msgs.Messages() {
			count++
			event, err := unmarshalEvent(msg.Data())
			if err != nil {
				return nil, fmt.Errorf("unmarshaling history event: %w", err)
			}

			if lastSequenceID != nil && event.SequenceID <= *lastSequenceID {
				continue
			}

			events = append(events, event)
		}

		if err := msgs.Error(); err != nil {
			return nil, fmt.Errorf("consuming history messages: %w", err)
		}

		if count == 0 {
			break
		}
	}

	return events, nil
}

func (nb *natsBackend) CancelWorkflowInstance(ctx context.Context, instance *core.WorkflowInstance, cancelEvent *history.Event) error {
	state, _, err := nb.readInstance(ctx, instance)
	if err != nil {
		return err
	}

	eventData, err := marshalEvent(cancelEvent)
	if err != nil {
		return fmt.Errorf("marshaling cancel event: %w", err)
	}

	msg := &nats.Msg{
		Subject: nb.subjs.pendingSubject(instance),
		Data:    eventData,
		Header:  nats.Header{},
	}
	msg.Header.Set("Nats-Msg-Id", nb.subjs.dedupID("pending", instance, cancelEvent.ID))

	if _, err := nb.js.PublishMsg(ctx, msg); err != nil {
		return fmt.Errorf("publishing cancel event: %w", err)
	}

	// Publish workflow task notification
	taskMsg := &nats.Msg{
		Subject: nb.subjs.workflowTaskSubject(workflow.Queue(state.Queue)),
		Data:    []byte(nb.subjs.instanceKey(instance)),
	}

	if _, err := nb.js.PublishMsg(ctx, taskMsg); err != nil {
		return fmt.Errorf("publishing workflow task for cancel: %w", err)
	}

	return nil
}

func (nb *natsBackend) RemoveWorkflowInstance(ctx context.Context, instance *core.WorkflowInstance) error {
	state, _, err := nb.readInstance(ctx, instance)
	if err != nil {
		return err
	}

	if state.State != core.WorkflowInstanceStateFinished && state.State != core.WorkflowInstanceStateContinuedAsNew {
		return backend.ErrInstanceNotFinished
	}

	return nb.deleteInstance(ctx, instance)
}

func (nb *natsBackend) RemoveWorkflowInstances(ctx context.Context, options ...backend.RemovalOption) error {
	return backend.ErrNotSupported{
		Message: "not supported, use auto-expiration",
	}
}

func (nb *natsBackend) deleteInstance(ctx context.Context, instance *core.WorkflowInstance) error {
	// Delete from instancesKV
	if err := nb.instancesKV.Delete(ctx, nb.subjs.instanceKey(instance)); err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
		return fmt.Errorf("deleting instance state: %w", err)
	}

	// Delete from activeExecKV
	if err := nb.activeExecKV.Delete(ctx, nb.subjs.activeExecKey(instance.InstanceID)); err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
		return fmt.Errorf("deleting active execution: %w", err)
	}

	// Delete creation index entries — scan for matching keys
	nb.deleteCreationIndexEntry(ctx, instance)

	// Purge history and pending subjects from stream
	if err := nb.stream.Purge(ctx, jetstream.WithPurgeSubject(nb.subjs.historySubject(instance))); err != nil {
		return fmt.Errorf("purging history subject: %w", err)
	}

	if err := nb.stream.Purge(ctx, jetstream.WithPurgeSubject(nb.subjs.pendingSubject(instance))); err != nil {
		return fmt.Errorf("purging pending subject: %w", err)
	}

	// Delete timer entries for this instance
	nb.deleteTimersForInstance(ctx, instance)

	// Delete lock if present
	_ = nb.locksKV.Delete(ctx, nb.subjs.lockKey(instance))

	return nil
}

func (nb *natsBackend) deleteCreationIndexEntry(ctx context.Context, instance *core.WorkflowInstance) {
	suffix := fmt.Sprintf(".%s.%s", instance.InstanceID, instance.ExecutionID)

	keys, err := nb.instancesByCreationKV.Keys(ctx)
	if err != nil {
		return
	}

	for _, key := range keys {
		if len(key) > len(suffix) && key[len(key)-len(suffix):] == suffix {
			_ = nb.instancesByCreationKV.Delete(ctx, key)
			return
		}
	}
}

func (nb *natsBackend) deleteTimersForInstance(ctx context.Context, instance *core.WorkflowInstance) {
	prefix := fmt.Sprintf("%s.%s.", instance.InstanceID, instance.ExecutionID)

	keys, err := nb.timersKV.Keys(ctx)
	if err != nil {
		return
	}

	for _, key := range keys {
		if len(key) >= len(prefix) && key[:len(prefix)] == prefix {
			_ = nb.timersKV.Delete(ctx, key)
		}
	}
}

// readInstance reads the instance state from the KV store, returning the state, its KV revision, and any error.
func (nb *natsBackend) readInstance(ctx context.Context, instance *core.WorkflowInstance) (*instanceState, uint64, error) {
	entry, err := nb.instancesKV.Get(ctx, nb.subjs.instanceKey(instance))
	if err != nil {
		if errors.Is(err, jetstream.ErrKeyNotFound) {
			return nil, 0, backend.ErrInstanceNotFound
		}
		return nil, 0, fmt.Errorf("reading instance state: %w", err)
	}

	var state instanceState
	if err := json.Unmarshal(entry.Value(), &state); err != nil {
		return nil, 0, fmt.Errorf("unmarshaling instance state: %w", err)
	}

	return &state, entry.Revision(), nil
}

// readActiveInstanceExecution reads the current active execution for an instance ID.
func (nb *natsBackend) readActiveInstanceExecution(ctx context.Context, instanceID string) (*core.WorkflowInstance, error) {
	entry, err := nb.activeExecKV.Get(ctx, nb.subjs.activeExecKey(instanceID))
	if err != nil {
		if errors.Is(err, jetstream.ErrKeyNotFound) {
			return nil, nil
		}
		return nil, fmt.Errorf("reading active instance execution: %w", err)
	}

	var instance core.WorkflowInstance
	if err := json.Unmarshal(entry.Value(), &instance); err != nil {
		return nil, fmt.Errorf("unmarshaling active instance: %w", err)
	}

	return &instance, nil
}
