package runtime_registry

import "testing"

func TestDeleteIfKeepsNewGeneration(t *testing.T) {
	previous := make(chan bool)
	current := make(chan bool)
	registry := NewMap(map[string]chan bool{"agent": previous})
	registry.Set("agent", current)
	registry.DeleteIf("agent", previous)
	if registry.Get("agent") != current {
		t.Fatal("retirement removed the replacement's stop channel")
	}
	registry.DeleteIf("agent", current)
	if _, exists := registry.Lookup("agent"); exists {
		t.Fatal("the current generation was not removed")
	}
}
