// Package runtime_registry provides synchronized lookups for the WhatsApp service's
// in-memory instance registries. Lifecycle operations still serialize by ID.
package runtime_registry

import (
	"maps"
	"sync"
)

type Map[V comparable] struct {
	mu     sync.RWMutex
	values map[string]V
}

func NewMap[V comparable](initial map[string]V) *Map[V] {
	return &Map[V]{values: maps.Clone(initial)}
}

func (m *Map[V]) Lookup(id string) (V, bool) {
	if m == nil {
		var zero V
		return zero, false
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	value, found := m.values[id]
	return value, found
}

func (m *Map[V]) Get(id string) V {
	value, _ := m.Lookup(id)
	return value
}

func (m *Map[V]) Set(id string, value V) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.values == nil {
		m.values = make(map[string]V)
	}
	m.values[id] = value
}

func (m *Map[V]) Delete(id string) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.values, id)
}

func (m *Map[V]) DeleteIf(id string, expected V) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if value, found := m.values[id]; found && value == expected {
		delete(m.values, id)
	}
}
