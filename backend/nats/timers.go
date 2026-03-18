package nats

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/cschleiden/go-workflows/backend/history"
	"github.com/cschleiden/go-workflows/core"
	"github.com/cschleiden/go-workflows/workflow"
	natsc "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

type timerEntry struct {
	Instance        *core.WorkflowInstance `json:"instance"`
	Event           *history.Event         `json:"event"`
	Queue           string                 `json:"queue"`
	VisibleAt       time.Time              `json:"visible_at"`
	ScheduleEventID int64                  `json:"schedule_event_id"`
}

func (nb *natsBackend) scheduleDueTimers(ctx context.Context) error {
	keys, err := nb.timersKV.Keys(ctx)
	if err != nil {
		if errors.Is(err, jetstream.ErrNoKeysFound) {
			return nil
		}
		return fmt.Errorf("listing timer keys: %w", err)
	}

	now := time.Now()

	for _, key := range keys {
		entry, err := nb.timersKV.Get(ctx, key)
		if err != nil {
			if errors.Is(err, jetstream.ErrKeyNotFound) {
				continue
			}
			return fmt.Errorf("reading timer %s: %w", key, err)
		}

		var timer timerEntry
		if err := json.Unmarshal(entry.Value(), &timer); err != nil {
			return fmt.Errorf("unmarshaling timer %s: %w", key, err)
		}

		if timer.VisibleAt.After(now) {
			continue
		}

		// Timer is due — fire it
		firedEvent := history.NewPendingEvent(
			now,
			history.EventType_TimerFired,
			&history.TimerFiredAttributes{},
			history.ScheduleEventID(timer.ScheduleEventID),
		)

		eventData, err := marshalEvent(firedEvent)
		if err != nil {
			return fmt.Errorf("marshaling timer fired event: %w", err)
		}

		msg := &natsc.Msg{
			Subject: nb.subjs.pendingSubject(timer.Instance),
			Data:    eventData,
			Header:  natsc.Header{},
		}
		msg.Header.Set("Nats-Msg-Id", nb.subjs.dedupID("timer", timer.Instance, firedEvent.ID))

		if _, err := nb.js.PublishMsg(ctx, msg); err != nil {
			return fmt.Errorf("publishing timer fired event: %w", err)
		}

		// Publish workflow task notification
		taskMsg := &natsc.Msg{
			Subject: nb.subjs.workflowTaskSubject(workflow.Queue(timer.Queue)),
			Data:    []byte(nb.subjs.instanceKey(timer.Instance)),
		}

		if _, err := nb.js.PublishMsg(ctx, taskMsg); err != nil {
			return fmt.Errorf("publishing workflow task for timer: %w", err)
		}

		// Delete the timer
		if err := nb.timersKV.Delete(ctx, key); err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
			return fmt.Errorf("deleting fired timer: %w", err)
		}
	}

	return nil
}

func (nb *natsBackend) runTimerPoller(ctx context.Context, done chan struct{}) {
	defer close(done)

	ticker := time.NewTicker(nb.options.TimerPollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			_ = nb.scheduleDueTimers(ctx)
		}
	}
}
