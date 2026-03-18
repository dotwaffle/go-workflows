package nats

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/cschleiden/go-workflows/backend"
	"github.com/cschleiden/go-workflows/backend/history"
	"github.com/cschleiden/go-workflows/core"
	"github.com/cschleiden/go-workflows/internal/log"
	"github.com/cschleiden/go-workflows/internal/propagators"
	"github.com/cschleiden/go-workflows/internal/workflowerrors"
	"github.com/cschleiden/go-workflows/workflow"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

type workflowTaskData struct {
	Msg              jetstream.Msg
	InstanceRevision uint64
	CreatedAt        time.Time
	LastPendingSeq   uint64 // stream sequence of the last pending event we read
}

func (nb *natsBackend) GetWorkflowTask(ctx context.Context, queues []workflow.Queue) (*backend.WorkflowTask, error) {
	if err := nb.scheduleDueTimers(ctx); err != nil {
		return nil, fmt.Errorf("scheduling due timers: %w", err)
	}

	nb.mu.Lock()
	consumers := make([]jetstream.Consumer, 0, len(queues))
	consumerQueues := make([]workflow.Queue, 0, len(queues))
	for _, q := range queues {
		if cons, ok := nb.workflowConsumers[string(q)]; ok {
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
			return nil, fmt.Errorf("fetching workflow task: %w", err)
		}

		for msg := range msgs.Messages() {
			instanceKey := string(msg.Data())

			instance, err := nb.instanceFromKey(instanceKey)
			if err != nil {
				_ = msg.Nak()
				continue
			}

			// Try to acquire instance lock — prevents concurrent processing.
			// If locked, Ack the notification since the lock holder will process all pending events.
			_, lockErr := nb.locksKV.Create(ctx, nb.subjs.lockKey(instance), []byte("locked"))
			if lockErr != nil {
				if errors.Is(lockErr, jetstream.ErrKeyExists) {
					_ = msg.Ack()
					continue
				}
				_ = msg.Nak()
				continue
			}

			state, revision, err := nb.readInstance(ctx, instance)
			if err != nil {
				_ = nb.locksKV.Delete(ctx, nb.subjs.lockKey(instance))
				if errors.Is(err, backend.ErrInstanceNotFound) {
					_ = msg.Term()
					continue
				}
				_ = msg.Nak()
				return nil, fmt.Errorf("reading instance for task: %w", err)
			}

			// Read pending events with stream sequence tracking
			newEvents, lastSeq, err := nb.readPendingEvents(ctx, instance)
			if err != nil {
				_ = nb.locksKV.Delete(ctx, nb.subjs.lockKey(instance))
				_ = msg.Nak()
				return nil, fmt.Errorf("reading pending events: %w", err)
			}

			if len(newEvents) == 0 {
				_ = nb.locksKV.Delete(ctx, nb.subjs.lockKey(instance))
				_ = msg.Ack()
				continue
			}

			return &backend.WorkflowTask{
				ID:                    instanceKey,
				Queue:                 consumerQueues[i],
				WorkflowInstance:      state.Instance,
				WorkflowInstanceState: state.State,
				Metadata:              state.Metadata,
				LastSequenceID:        state.LastSequenceID,
				NewEvents:             newEvents,
				CustomData: &workflowTaskData{
					Msg:              msg,
					InstanceRevision: revision,
					CreatedAt:        state.CreatedAt,
					LastPendingSeq:   lastSeq,
				},
			}, nil
		}

		if err := msgs.Error(); err != nil && !errors.Is(err, jetstream.ErrMsgIteratorClosed) {
			continue
		}
	}

	return nil, nil
}

func (nb *natsBackend) ExtendWorkflowTask(ctx context.Context, task *backend.WorkflowTask) error {
	td := task.CustomData.(*workflowTaskData)
	return td.Msg.InProgress()
}

func (nb *natsBackend) CompleteWorkflowTask(
	ctx context.Context,
	task *backend.WorkflowTask,
	state core.WorkflowInstanceState,
	executedEvents, activityEvents, timerEvents []*history.Event,
	workflowEvents []*history.WorkflowEvent,
) error {
	instance := task.WorkflowInstance
	td := task.CustomData.(*workflowTaskData)

	// 1. Publish history events
	for _, event := range executedEvents {
		eventData, err := marshalEvent(event)
		if err != nil {
			return fmt.Errorf("marshaling executed event: %w", err)
		}

		msg := &nats.Msg{
			Subject: nb.subjs.historySubject(instance),
			Data:    eventData,
			Header:  nats.Header{},
		}
		msg.Header.Set("Nats-Msg-Id", nb.subjs.dedupID("history", instance, event.ID))

		if _, err := nb.js.PublishMsg(ctx, msg); err != nil {
			return fmt.Errorf("publishing history event: %w", err)
		}
	}

	// 2. Schedule activities
	for _, activityEvent := range activityEvents {
		a := activityEvent.Attributes.(*history.ActivityScheduledAttributes)
		queue := a.Queue
		if queue == "" {
			queue = task.Queue
		}

		ad := &activityData{
			Instance: instance,
			ID:       activityEvent.ID,
			Event:    activityEvent,
			Queue:    string(queue),
		}

		adData, err := json.Marshal(ad)
		if err != nil {
			return fmt.Errorf("marshaling activity data: %w", err)
		}

		msg := &nats.Msg{
			Subject: nb.subjs.activityTaskSubject(queue),
			Data:    adData,
			Header:  nats.Header{},
		}
		msg.Header.Set("Nats-Msg-Id", nb.subjs.dedupID("activity", instance, activityEvent.ID))

		if _, err := nb.js.PublishMsg(ctx, msg); err != nil {
			return fmt.Errorf("publishing activity task: %w", err)
		}
	}

	// 3. Handle workflow events (sub-workflows, signals to other workflows, etc.)
	groupedEvents := history.EventsByWorkflowInstance(workflowEvents)
	for targetInstance, events := range groupedEvents {
		m := events[0]
		createNewInstance := m.HistoryEvent.Type == history.EventType_WorkflowExecutionStarted

		if createNewInstance {
			if err := nb.handleNewSubWorkflow(ctx, task, instance, &targetInstance, events); err != nil {
				return err
			}
		} else {
			if err := nb.handleWorkflowEvents(ctx, &targetInstance, events); err != nil {
				return err
			}
		}
	}

	// 4. Handle timers
	for _, timerEvent := range timerEvents {
		entry := &timerEntry{
			Instance:        instance,
			Event:           timerEvent,
			Queue:           string(task.Queue),
			VisibleAt:       *timerEvent.VisibleAt,
			ScheduleEventID: timerEvent.ScheduleEventID,
		}

		entryData, err := json.Marshal(entry)
		if err != nil {
			return fmt.Errorf("marshaling timer entry: %w", err)
		}

		if _, err := nb.timersKV.Put(ctx, nb.subjs.timerKey(instance, timerEvent.ScheduleEventID), entryData); err != nil {
			return fmt.Errorf("storing timer: %w", err)
		}
	}

	// Cancel timers from executed events
	for _, event := range executedEvents {
		if event.Type == history.EventType_TimerCanceled {
			if err := nb.timersKV.Delete(ctx, nb.subjs.timerKey(instance, event.ScheduleEventID)); err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
				return fmt.Errorf("deleting canceled timer: %w", err)
			}
		}
	}

	// 5. Update instance state
	now := time.Now().UTC()
	updatedState := &instanceState{
		Queue:          string(task.Queue),
		Instance:       instance,
		State:          state,
		Metadata:       task.Metadata,
		LastSequenceID: lastSequenceID(executedEvents, task.LastSequenceID),
		CreatedAt:      td.CreatedAt,
	}

	if state == core.WorkflowInstanceStateFinished || state == core.WorkflowInstanceStateContinuedAsNew {
		updatedState.CompletedAt = &now
	}

	stateData, err := json.Marshal(updatedState)
	if err != nil {
		return fmt.Errorf("marshaling updated instance state: %w", err)
	}

	if _, err := nb.instancesKV.Update(ctx, nb.subjs.instanceKey(instance), stateData, td.InstanceRevision); err != nil {
		return fmt.Errorf("CAS updating instance state: %w", err)
	}

	// 6. When workflow finishes, remove from active executions
	if state == core.WorkflowInstanceStateFinished {
		_ = nb.activeExecKV.Delete(ctx, nb.subjs.activeExecKey(instance.InstanceID))
	}

	// 7. Ack the workflow task message and release the instance lock
	if err := td.Msg.Ack(); err != nil {
		return fmt.Errorf("acking workflow task: %w", err)
	}

	// 8. Purge only the pending events we actually read (up to and including the tracked sequence).
	// WithPurgeSequence purges messages with seq < given, so we pass lastSeq+1 to include lastSeq.
	if td.LastPendingSeq > 0 {
		_ = nb.stream.Purge(ctx,
			jetstream.WithPurgeSubject(nb.subjs.pendingSubject(instance)),
			jetstream.WithPurgeSequence(td.LastPendingSeq+1),
		)
	}

	// Release instance lock
	_ = nb.locksKV.Delete(ctx, nb.subjs.lockKey(instance))

	// 9. Check if new pending events arrived while we were processing — re-queue if so
	if state == core.WorkflowInstanceStateActive {
		hasMore, _ := nb.hasPendingEvents(ctx, instance)
		if hasMore {
			taskMsg := &nats.Msg{
				Subject: nb.subjs.workflowTaskSubject(task.Queue),
				Data:    []byte(nb.subjs.instanceKey(instance)),
			}
			_, _ = nb.js.PublishMsg(ctx, taskMsg)
		}
	}

	// 10. Post-completion handling
	if state == core.WorkflowInstanceStateFinished || state == core.WorkflowInstanceStateContinuedAsNew {
		// Trace workflow completion
		ctx, err = (&propagators.TracingContextPropagator{}).Extract(ctx, task.Metadata)
		if err != nil {
			nb.options.Logger.Error("extracting tracing context", log.ErrorKey, err)
		}

		// Auto expiration
		expiration := nb.options.AutoExpiration
		if state == core.WorkflowInstanceStateContinuedAsNew && nb.options.AutoExpirationContinueAsNew > 0 {
			expiration = nb.options.AutoExpirationContinueAsNew
		}

		if expiration > 0 {
			go nb.expireInstanceAfter(instance, expiration)
		}

		if nb.options.RemoveContinuedAsNewInstances && state == core.WorkflowInstanceStateContinuedAsNew {
			if err := nb.RemoveWorkflowInstance(ctx, instance); err != nil {
				return fmt.Errorf("removing continued-as-new instance: %w", err)
			}
		}
	}

	return nil
}

func (nb *natsBackend) handleNewSubWorkflow(
	ctx context.Context,
	task *backend.WorkflowTask,
	parentInstance *core.WorkflowInstance,
	targetInstance *core.WorkflowInstance,
	events []*history.WorkflowEvent,
) error {
	m := events[0]
	a := m.HistoryEvent.Attributes.(*history.ExecutionStartedAttributes)

	queue := a.Queue
	if queue == "" {
		queue = task.Queue
	}

	targetInstanceData, err := json.Marshal(targetInstance)
	if err != nil {
		return fmt.Errorf("marshaling target instance: %w", err)
	}

	_, err = nb.activeExecKV.Create(ctx, nb.subjs.activeExecKey(targetInstance.InstanceID), targetInstanceData)
	if err != nil {
		if errors.Is(err, jetstream.ErrKeyExists) {
			// Conflict — create SubWorkflowFailed event for the parent
			pfe := history.NewPendingEvent(time.Now(), history.EventType_SubWorkflowFailed, &history.SubWorkflowFailedAttributes{
				Error: workflowerrors.FromError(backend.ErrInstanceAlreadyExists),
			}, history.ScheduleEventID(targetInstance.ParentEventID))

			eventData, err := marshalEvent(pfe)
			if err != nil {
				return fmt.Errorf("marshaling conflict event: %w", err)
			}

			conflictMsg := &nats.Msg{
				Subject: nb.subjs.pendingSubject(parentInstance),
				Data:    eventData,
				Header:  nats.Header{},
			}
			conflictMsg.Header.Set("Nats-Msg-Id", nb.subjs.dedupID("conflict", parentInstance, pfe.ID))

			if _, err := nb.js.PublishMsg(ctx, conflictMsg); err != nil {
				return fmt.Errorf("publishing conflict event: %w", err)
			}

			taskMsg := &nats.Msg{
				Subject: nb.subjs.workflowTaskSubject(task.Queue),
				Data:    []byte(nb.subjs.instanceKey(parentInstance)),
			}
			if _, err := nb.js.PublishMsg(ctx, taskMsg); err != nil {
				return fmt.Errorf("publishing conflict workflow task: %w", err)
			}

			return nil
		}
		return fmt.Errorf("creating active execution for sub-workflow: %w", err)
	}

	newState := &instanceState{
		Queue:     string(queue),
		Instance:  targetInstance,
		State:     core.WorkflowInstanceStateActive,
		Metadata:  a.Metadata,
		CreatedAt: time.Now(),
	}

	newStateData, err := json.Marshal(newState)
	if err != nil {
		return fmt.Errorf("marshaling new instance state: %w", err)
	}

	if _, err := nb.instancesKV.Put(ctx, nb.subjs.instanceKey(targetInstance), newStateData); err != nil {
		return fmt.Errorf("storing new instance state: %w", err)
	}

	creationKey := fmt.Sprintf("%d.%s.%s", time.Now().UTC().UnixNano(), targetInstance.InstanceID, targetInstance.ExecutionID)
	indexData, err := json.Marshal(nb.subjs.instanceKey(targetInstance))
	if err != nil {
		return fmt.Errorf("marshaling creation index: %w", err)
	}

	if _, err := nb.instancesByCreationKV.Put(ctx, creationKey, indexData); err != nil {
		return fmt.Errorf("storing creation index: %w", err)
	}

	for _, ev := range events {
		eventData, err := marshalEvent(ev.HistoryEvent)
		if err != nil {
			return fmt.Errorf("marshaling sub-workflow event: %w", err)
		}

		msg := &nats.Msg{
			Subject: nb.subjs.pendingSubject(targetInstance),
			Data:    eventData,
			Header:  nats.Header{},
		}
		msg.Header.Set("Nats-Msg-Id", nb.subjs.dedupID("pending", targetInstance, ev.HistoryEvent.ID))

		if _, err := nb.js.PublishMsg(ctx, msg); err != nil {
			return fmt.Errorf("publishing sub-workflow event: %w", err)
		}
	}

	taskMsg := &nats.Msg{
		Subject: nb.subjs.workflowTaskSubject(queue),
		Data:    []byte(nb.subjs.instanceKey(targetInstance)),
	}

	if _, err := nb.js.PublishMsg(ctx, taskMsg); err != nil {
		return fmt.Errorf("publishing sub-workflow task notification: %w", err)
	}

	return nil
}

func (nb *natsBackend) handleWorkflowEvents(ctx context.Context, targetInstance *core.WorkflowInstance, events []*history.WorkflowEvent) error {
	targetState, _, err := nb.readInstance(ctx, targetInstance)
	if err != nil {
		return fmt.Errorf("reading target instance: %w", err)
	}

	for _, ev := range events {
		eventData, err := marshalEvent(ev.HistoryEvent)
		if err != nil {
			return fmt.Errorf("marshaling workflow event: %w", err)
		}

		msg := &nats.Msg{
			Subject: nb.subjs.pendingSubject(targetInstance),
			Data:    eventData,
			Header:  nats.Header{},
		}
		msg.Header.Set("Nats-Msg-Id", nb.subjs.dedupID("pending", targetInstance, ev.HistoryEvent.ID))

		if _, err := nb.js.PublishMsg(ctx, msg); err != nil {
			return fmt.Errorf("publishing workflow event: %w", err)
		}
	}

	taskMsg := &nats.Msg{
		Subject: nb.subjs.workflowTaskSubject(workflow.Queue(targetState.Queue)),
		Data:    []byte(nb.subjs.instanceKey(targetInstance)),
	}

	if _, err := nb.js.PublishMsg(ctx, taskMsg); err != nil {
		return fmt.Errorf("publishing target workflow task: %w", err)
	}

	return nil
}

// readPendingEvents returns pending events and the stream sequence of the last one read.
func (nb *natsBackend) readPendingEvents(ctx context.Context, instance *core.WorkflowInstance) ([]*history.Event, uint64, error) {
	subject := nb.subjs.pendingSubject(instance)

	cons, err := nb.js.OrderedConsumer(ctx, nb.subjs.streamName(), jetstream.OrderedConsumerConfig{
		FilterSubjects: []string{subject},
	})
	if err != nil {
		return nil, 0, fmt.Errorf("creating pending events consumer: %w", err)
	}

	var events []*history.Event
	var lastSeq uint64

	for {
		msgs, err := cons.Fetch(100, jetstream.FetchMaxWait(200*time.Millisecond))
		if err != nil {
			if errors.Is(err, jetstream.ErrMsgIteratorClosed) {
				break
			}
			return nil, 0, fmt.Errorf("fetching pending events: %w", err)
		}

		count := 0
		for msg := range msgs.Messages() {
			count++
			event, err := unmarshalEvent(msg.Data())
			if err != nil {
				return nil, 0, fmt.Errorf("unmarshaling pending event: %w", err)
			}

			// Track the stream sequence for safe purging
			meta, metaErr := msg.Metadata()
			if metaErr == nil {
				lastSeq = meta.Sequence.Stream
			}

			events = append(events, event)
		}

		if err := msgs.Error(); err != nil {
			return nil, 0, fmt.Errorf("consuming pending messages: %w", err)
		}

		if count == 0 {
			break
		}
	}

	return events, lastSeq, nil
}

// hasPendingEvents checks if there are pending events for the given instance.
func (nb *natsBackend) hasPendingEvents(ctx context.Context, instance *core.WorkflowInstance) (bool, error) {
	subject := nb.subjs.pendingSubject(instance)

	cons, err := nb.js.OrderedConsumer(ctx, nb.subjs.streamName(), jetstream.OrderedConsumerConfig{
		FilterSubjects: []string{subject},
	})
	if err != nil {
		return false, err
	}

	msgs, err := cons.Fetch(1, jetstream.FetchMaxWait(50*time.Millisecond))
	if err != nil {
		return false, err
	}

	for range msgs.Messages() {
		return true, nil
	}

	return false, nil
}

func (nb *natsBackend) instanceFromKey(key string) (*core.WorkflowInstance, error) {
	// Key format: "instanceID.executionID" — both are UUIDs containing only [a-f0-9-]
	idx := strings.LastIndex(key, ".")
	if idx < 0 {
		return nil, fmt.Errorf("invalid instance key: %s", key)
	}
	return core.NewWorkflowInstance(key[:idx], key[idx+1:]), nil
}

func (nb *natsBackend) expireInstanceAfter(instance *core.WorkflowInstance, after time.Duration) {
	time.Sleep(after)

	ctx := context.Background()
	_ = nb.deleteInstance(ctx, instance)
}

func lastSequenceID(events []*history.Event, fallback int64) int64 {
	if len(events) == 0 {
		return fallback
	}
	return events[len(events)-1].SequenceID
}
