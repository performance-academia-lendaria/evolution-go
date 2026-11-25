package whatsmeow_service

import (
	"sync"

	"github.com/evolution-foundation/evolution-go/pkg/qrauth"
)

type deviceStoreInitializer struct {
	mu    sync.Mutex
	store *qrauth.DeviceStore
}

func (s *deviceStoreInitializer) get(open func() (*qrauth.DeviceStore, error)) (*qrauth.DeviceStore, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.store == nil {
		container, err := open()
		if err != nil {
			return nil, err
		}
		s.store = container
	}
	return s.store, nil
}
