package ceremony

import (
	"encoding/json"
	"testing"
	"time"
)

func TestStateByInstanceReturnsCeremonyDeadline(t *testing.T) {
	store := NewStore()
	before := time.Now()
	const instanceID = "instance"
	wantToken := store.Start(instanceID, json.RawMessage(`{}`))
	token, state, ok := store.StateByInstance(instanceID)
	if !ok || token != wantToken {
		t.Fatal("active ceremony was not found")
	}
	if earliest, latest := before.Add(defaultTTL), time.Now().Add(defaultTTL); state.ExpiresAt.Before(earliest) || state.ExpiresAt.After(latest) {
		t.Fatalf("got deadline %v, want between %v and %v", state.ExpiresAt, earliest, latest)
	}
	encoded, err := json.Marshal(state)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := string(encoded), `{"stage":"challenge","publicKey":{},"skipHandoffUX":false}`; got != want {
		t.Fatalf("extension state changed: got %s, want %s", got, want)
	}
}
