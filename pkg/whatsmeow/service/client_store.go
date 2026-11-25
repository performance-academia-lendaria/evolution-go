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
	if receipts {
		slot = &s.receipt
	}
	if *slot == nil {
		container, err := open()
		if err != nil {
			return nil, err
		}
		*slot = container
	}
	return *slot, nil
}
