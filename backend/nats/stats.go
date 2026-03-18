package nats

import (
	"context"
	"errors"
	"fmt"

	"github.com/cschleiden/go-workflows/backend"
	"github.com/cschleiden/go-workflows/workflow"
	"github.com/nats-io/nats.go/jetstream"
)

func (nb *natsBackend) GetStats(ctx context.Context) (*backend.Stats, error) {
	s := &backend.Stats{
		PendingWorkflowTasks: make(map[workflow.Queue]int64),
		PendingActivityTasks: make(map[workflow.Queue]int64),
	}

	// Count active instances via activeExecKV
	keys, err := nb.activeExecKV.Keys(ctx)
	if err != nil {
		if !errors.Is(err, jetstream.ErrNoKeysFound) {
			return nil, fmt.Errorf("counting active instances: %w", err)
		}
	} else {
		s.ActiveWorkflowInstances = int64(len(keys))
	}

	// Count pending workflow tasks
	nb.mu.Lock()
	wfConsumers := make(map[string]jetstream.Consumer, len(nb.workflowConsumers))
	for k, v := range nb.workflowConsumers {
		wfConsumers[k] = v
	}
	actConsumers := make(map[string]jetstream.Consumer, len(nb.activityConsumers))
	for k, v := range nb.activityConsumers {
		actConsumers[k] = v
	}
	nb.mu.Unlock()

	for queueName, cons := range wfConsumers {
		info, err := cons.Info(ctx)
		if err != nil {
			return nil, fmt.Errorf("getting workflow consumer info for %s: %w", queueName, err)
		}
		s.PendingWorkflowTasks[workflow.Queue(queueName)] = int64(info.NumPending) + int64(info.NumAckPending)
	}

	for queueName, cons := range actConsumers {
		info, err := cons.Info(ctx)
		if err != nil {
			return nil, fmt.Errorf("getting activity consumer info for %s: %w", queueName, err)
		}
		s.PendingActivityTasks[workflow.Queue(queueName)] = int64(info.NumPending) + int64(info.NumAckPending)
	}

	return s, nil
}
