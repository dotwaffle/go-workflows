package nats

import (
	"fmt"
	"strings"

	"github.com/cschleiden/go-workflows/core"
	"github.com/cschleiden/go-workflows/workflow"
)

// subjects centralizes all NATS subject and KV key naming conventions.
type subjects struct {
	prefix string
}

func newSubjects(prefix string) *subjects {
	return &subjects{prefix: prefix}
}

// Stream subjects

func (s *subjects) historySubject(instance *core.WorkflowInstance) string {
	return fmt.Sprintf("%s.history.%s.%s", s.prefix, instance.InstanceID, instance.ExecutionID)
}

func (s *subjects) pendingSubject(instance *core.WorkflowInstance) string {
	return fmt.Sprintf("%s.pending.%s.%s", s.prefix, instance.InstanceID, instance.ExecutionID)
}

func (s *subjects) workflowTaskSubject(queue workflow.Queue) string {
	return fmt.Sprintf("%s.task.workflow.%s", s.prefix, string(queue))
}

func (s *subjects) activityTaskSubject(queue workflow.Queue) string {
	return fmt.Sprintf("%s.task.activity.%s", s.prefix, string(queue))
}

// KV keys — NATS KV keys allow [a-zA-Z0-9._-/] only, so we use "." as separator.

func (s *subjects) instanceKey(instance *core.WorkflowInstance) string {
	return fmt.Sprintf("%s.%s", instance.InstanceID, instance.ExecutionID)
}

func (s *subjects) activeExecKey(instanceID string) string {
	return instanceID
}

func (s *subjects) timerKey(instance *core.WorkflowInstance, scheduleEventID int64) string {
	return fmt.Sprintf("%s.%s.%d", instance.InstanceID, instance.ExecutionID, scheduleEventID)
}

func (s *subjects) lockKey(instance *core.WorkflowInstance) string {
	return fmt.Sprintf("%s.%s", instance.InstanceID, instance.ExecutionID)
}

// Bucket names

func (s *subjects) locksBucket() string {
	return s.prefix + "-locks"
}

func (s *subjects) instancesBucket() string {
	return s.prefix + "-instances"
}

func (s *subjects) activeExecBucket() string {
	return s.prefix + "-active-executions"
}

func (s *subjects) timersBucket() string {
	return s.prefix + "-timers"
}

func (s *subjects) instancesByCreationBucket() string {
	return s.prefix + "-instances-by-creation"
}

// Stream name

func (s *subjects) streamName() string {
	return strings.ToUpper(s.prefix) + "_WORKFLOWS"
}

// Dedup ID helpers — these go in Nats-Msg-Id headers, not in KV keys, so ":" is fine.

func (s *subjects) dedupID(category string, instance *core.WorkflowInstance, eventID string) string {
	return fmt.Sprintf("%s:%s:%s:%s", category, instance.InstanceID, instance.ExecutionID, eventID)
}
