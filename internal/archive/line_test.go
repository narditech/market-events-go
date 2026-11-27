package archive

import (
	"encoding/json"
	"testing"
)

func TestEncodePayloads(t *testing.T) {
	t.Parallel()

	got, err := EncodePayloads([]json.RawMessage{
		json.RawMessage(`{"event":{"id":"tick-0001"}}`),
		json.RawMessage("  {\"n\":2}\n"),
	})
	if err != nil {
		t.Fatal(err)
	}
	want := "{\"event\":{\"id\":\"tick-0001\"}}\n{\"n\":2}\n"
	if string(got) != want {
		t.Fatalf("jsonl = %q", got)
	}
}

func TestEncodePayloadsRejects(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		payload json.RawMessage
	}{
		{name: "empty", payload: json.RawMessage("  ")},
		{name: "not json", payload: json.RawMessage("{")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if _, err := EncodePayloads([]json.RawMessage{tt.payload}); err == nil {
				t.Fatal("expected error")
			}
		})
	}
}
