package nats

import (
	"encoding/json"
	"fmt"

	"github.com/cschleiden/go-workflows/backend/history"
)

func marshalEvent(event *history.Event) ([]byte, error) {
	data, err := json.Marshal(event)
	if err != nil {
		return nil, fmt.Errorf("marshaling event: %w", err)
	}
	return data, nil
}

func unmarshalEvent(data []byte) (*history.Event, error) {
	var event history.Event
	if err := json.Unmarshal(data, &event); err != nil {
		return nil, fmt.Errorf("unmarshaling event: %w", err)
	}
	return &event, nil
}
