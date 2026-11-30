package process

import "fmt"

// EventMapping names top-level allowlisted source fields. Fields maps destination
// names to source names. A signal binding must be reachable in this definition.
type EventMapping struct {
	Connector string            `json:"connector"`
	EventType string            `json:"type"`
	Business  string            `json:"business_field"`
	Signal    string            `json:"signal,omitempty"`
	Fields    map[string]string `json:"fields"`
}

type ActionBinding struct {
	Key       string            `json:"key"`
	Timeout   int               `json:"timeout_seconds"`
	Attempts  int               `json:"max_attempts"`
	Arguments map[string]string `json:"arguments"`
}

func (b ActionBinding) Valid() bool {
	return ValidKey(b.Key) && b.Timeout >= 1 && b.Timeout <= 15 && b.Attempts >= 1 && b.Attempts <= 5 && validFields(b.Arguments)
}

func validFields(fields map[string]string) bool {
	if len(fields) > 24 {
		return false
	}
	for field, value := range fields {
		if !ValidKey(field) || !ValidKey(value) {
			return false
		}
	}
	return true
}

func (d Definition) validateEventMappings() []Diagnostic {
	if len(d.Events) > MaxSteps {
		return []Diagnostic{{Path: "events", Code: "too_many_mappings"}}
	}
	var diagnostics []Diagnostic
	seen := make(map[[2]string]bool, len(d.Events))
	for index, item := range d.Events {
		key := [2]string{item.Connector, item.EventType}
		if !ValidKey(item.Connector) || !ValidKey(item.EventType) || !ValidKey(item.Business) || !validFields(item.Fields) || seen[key] ||
			(item.Signal != "" && (!ValidKey(item.Signal) || !d.ReachesSignal(d.Start, item.Signal))) {
			diagnostics = append(diagnostics, Diagnostic{Path: fmt.Sprintf("events[%d]", index), Code: "invalid_or_duplicate_mapping"})
		}
		seen[key] = true
	}
	return diagnostics
}
