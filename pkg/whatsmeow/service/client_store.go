package whatsmeow_service

import (
	"context"
	"sync"

	"github.com/evolution-foundation/evolution-go/pkg/qrauth"
)

type deviceStoreInitializer struct {
	once           sync.Once
	initialization chan struct{}
	store          *qrauth.DeviceStore
	receipt        *qrauth.DeviceStore
}

func (s *deviceStoreInitializer) lock(ctx context.Context) error {
	s.once.Do(func() { s.initialization = make(chan struct{}, 1) })
	select {
	case s.initialization <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	if err := ctx.Err(); err != nil {
		s.unlock()
		return err
	}
	return nil
}

func (s *deviceStoreInitializer) unlock() {
	<-s.initialization
}

func (s *deviceStoreInitializer) get(ctx context.Context, receipts bool, open func() (*qrauth.DeviceStore, error)) (*qrauth.DeviceStore, error) {
	if err := s.lock(ctx); err != nil {
		return nil, err
	}
	defer s.unlock()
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
