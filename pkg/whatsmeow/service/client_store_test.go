package whatsmeow_service

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/evolution-foundation/evolution-go/pkg/qrauth"
	"go.mau.fi/whatsmeow/store/sqlstore"
)

func TestDeviceStoreUpgradeRunsOnceAcrossConcurrentStarts(t *testing.T) {
	var initializer deviceStoreInitializer
	var opened atomic.Int32
	container := &qrauth.DeviceStore{}
	var wg sync.WaitGroup
	start := make(chan struct{})
	for range 20 {
		wg.Go(func() {
			<-start
			got, err := initializer.get(false, func() (*qrauth.DeviceStore, error) {
				opened.Add(1)
				return container, nil
			})
			if err != nil || got != container {
				t.Errorf("store not shared: %p, %v", got, err)
			}
		})
	}
	close(start)
	wg.Wait()
	if opened.Load() != 1 {
		t.Fatalf("expected one database upgrade, got %d", opened.Load())
	}
}

func TestDeviceStoreUpgradesAreSerializedAcrossDrivers(t *testing.T) {
	var initializer deviceStoreInitializer
	var active, opened atomic.Int32
	legacy := &qrauth.DeviceStore{Container: &sqlstore.Container{LIDMap: &sqlstore.CachedLIDMap{}}}
	receipt := &qrauth.DeviceStore{Container: &sqlstore.Container{LIDMap: &sqlstore.CachedLIDMap{}}}
	var wg sync.WaitGroup
	start := make(chan struct{})
	for _, receipts := range []bool{false, true} {
		wg.Go(func() {
			<-start
			want := legacy
			if receipts {
				want = receipt
			}
			got, err := initializer.get(receipts, func() (*qrauth.DeviceStore, error) {
				if active.Add(1) != 1 {
					t.Error("different auth pools upgraded the SDK concurrently")
				}
				defer active.Add(-1)
				opened.Add(1)
				time.Sleep(10 * time.Millisecond)
				return want, nil
			})
			if err != nil || got != want {
				t.Errorf("store selected for wrong driver: %p, %v", got, err)
			}
		})
	}
	close(start)
	wg.Wait()
	if opened.Load() != 2 {
		t.Fatalf("expected initialization of both pools, got %d", opened.Load())
	}
	if legacy.LIDMap != receipt.LIDMap {
		t.Fatal("the pools maintain independent caches of WhatsApp address mappings")
	}
}

func TestDeviceStoreInitializationCanRetryAfterFailure(t *testing.T) {
	var initializer deviceStoreInitializer
	wantErr := errors.New("temporary database failure")
	if _, err := initializer.get(false, func() (*qrauth.DeviceStore, error) { return nil, wantErr }); !errors.Is(err, wantErr) {
		t.Fatal("initialization error was lost")
	}
	container := &qrauth.DeviceStore{}
	got, err := initializer.get(false, func() (*qrauth.DeviceStore, error) { return container, nil })
	if err != nil || got != container {
		t.Fatal("a transient failure permanently disabled device storage")
	}
}

func TestDeviceStoreIsReusedAcrossSequentialReconnects(t *testing.T) {
	var initializer deviceStoreInitializer
	opened := 0
	var first *qrauth.DeviceStore
	for cycle := range 21 { // Initial connection, then twenty reconnects.
		got, err := initializer.get(false, func() (*qrauth.DeviceStore, error) {
			opened++
			return &qrauth.DeviceStore{}, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if cycle == 0 {
			first = got
		}
		if got != first {
			t.Fatalf("reconnect %d created another device store", cycle)
		}
	}
	if opened != 1 {
		t.Fatalf("expected one auth pool across twenty reconnects, opened %d", opened)
	}
}
