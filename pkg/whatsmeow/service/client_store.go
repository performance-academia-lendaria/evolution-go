package whatsmeow_service

import (
	"sync"

	"github.com/evolution-foundation/evolution-go/pkg/qrauth"
)

type deviceStoreInitializer struct {
	mu      sync.Mutex
	store   *qrauth.DeviceStore
	receipt *qrauth.DeviceStore
}

func (s *deviceStoreInitializer) get(receipts bool, open func() (*qrauth.DeviceStore, error)) (*qrauth.DeviceStore, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	slot := &s.store
	other := s.receipt
	if receipts {
		slot = &s.receipt
		other = s.store
	}
	if *slot == nil {
		container, err := open()
		if err != nil {
			return nil, err
		}
		if other != nil {
			container.LIDMap = other.LIDMap
		}
		*slot = container
	}
	return *slot, nil
}
