package nats

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/cschleiden/go-workflows/core"
	"github.com/cschleiden/go-workflows/diag"
	"github.com/nats-io/nats.go/jetstream"
)

var _ diag.Backend = (*natsBackend)(nil)

func (nb *natsBackend) GetWorkflowInstances(ctx context.Context, afterInstanceID, afterExecutionID string, count int) ([]*diag.WorkflowInstanceRef, error) {
	keys, err := nb.instancesByCreationKV.Keys(ctx)
	if err != nil {
		if errors.Is(err, jetstream.ErrNoKeysFound) {
			return nil, nil
		}
		return nil, fmt.Errorf("listing creation index keys: %w", err)
	}

	// Sort in reverse order (newest first)
	sort.Sort(sort.Reverse(sort.StringSlice(keys)))

	// Find the start position if pagination is requested
	startIdx := 0
	if afterInstanceID != "" {
		afterSuffix := fmt.Sprintf(".%s.%s", afterInstanceID, afterExecutionID)
		for i, key := range keys {
			if strings.HasSuffix(key, afterSuffix) {
				startIdx = i + 1
				break
			}
		}
	}

	// Slice the keys
	endIdx := startIdx + count
	if endIdx > len(keys) {
		endIdx = len(keys)
	}
	selectedKeys := keys[startIdx:endIdx]

	refs := make([]*diag.WorkflowInstanceRef, 0, len(selectedKeys))
	for _, key := range selectedKeys {
		// Key format: "timestamp:instanceID:executionID"
		// Parse instanceID and executionID from the key
		instance := nb.instanceFromCreationKey(key)
		if instance == nil {
			continue
		}

		state, _, err := nb.readInstance(ctx, instance)
		if err != nil {
			continue
		}

		refs = append(refs, mapWorkflowInstance(state))
	}

	return refs, nil
}

func (nb *natsBackend) GetWorkflowInstance(ctx context.Context, instance *core.WorkflowInstance) (*diag.WorkflowInstanceRef, error) {
	state, _, err := nb.readInstance(ctx, instance)
	if err != nil {
		return nil, err
	}

	return mapWorkflowInstance(state), nil
}

func (nb *natsBackend) GetWorkflowTree(ctx context.Context, instance *core.WorkflowInstance) (*diag.WorkflowInstanceTree, error) {
	itb := diag.NewInstanceTreeBuilder(nb)
	return itb.BuildWorkflowInstanceTree(ctx, instance)
}

func mapWorkflowInstance(state *instanceState) *diag.WorkflowInstanceRef {
	return &diag.WorkflowInstanceRef{
		Instance:    state.Instance,
		CreatedAt:   state.CreatedAt,
		CompletedAt: state.CompletedAt,
		State:       state.State,
		Queue:       state.Queue,
	}
}

// instanceFromCreationKey parses an instance from a creation index key.
// Key format: "timestamp.instanceID.executionID"
// Both instanceID and executionID are UUIDs ([a-f0-9-]), so "." is unambiguous.
func (nb *natsBackend) instanceFromCreationKey(key string) *core.WorkflowInstance {
	// Find first dot (after timestamp digits)
	firstDot := strings.Index(key, ".")
	if firstDot < 0 {
		return nil
	}
	rest := key[firstDot+1:]

	// Find last dot (before executionID)
	lastDot := strings.LastIndex(rest, ".")
	if lastDot < 0 {
		return nil
	}

	instanceID := rest[:lastDot]
	executionID := rest[lastDot+1:]
	return core.NewWorkflowInstance(instanceID, executionID)
}
