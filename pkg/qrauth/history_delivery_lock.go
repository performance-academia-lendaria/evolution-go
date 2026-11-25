package qrauth

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"time"

	"github.com/gofrs/flock"
	"go.mau.fi/util/dbutil"
)

// withHistoryDeliveryLock coordinates the start and completion of the bounded
// send with the revocation commit. It does not take SQLite's database writer
// lock during the send. All processes sharing a SQLite file and its WAL also
// share the lock directory beside it.
func (q *HistoryQueue) withHistoryDeliveryLock(ctx context.Context, work func(context.Context) error) error {
	s := q.devices
	if s.db.Dialect == dbutil.Postgres {
		return s.doPairingTxn(ctx, func(tx context.Context) error {
			if _, err := s.db.Exec(tx, "SELECT pg_advisory_xact_lock(hashtextextended($1, 5472901))", q.instanceID.String()); err != nil {
				return err
			}
			return work(tx)
		})
	}
	var path string
	if err := s.db.QueryRow(ctx, "SELECT file FROM pragma_database_list WHERE name = 'main'").Scan(&path); err != nil {
		return err
	}
	if path == "" {
		return errors.New("QR history delivery requires a file-backed SQLite credential store")
	}
	path, err := filepath.EvalSymlinks(path)
	if err != nil {
		return err
	}
	dir := filepath.Join(filepath.Dir(path), ".qr-history-locks")
	if err := os.Mkdir(dir, 0700); err != nil && !errors.Is(err, os.ErrExist) {
		return err
	}
	lock := flock.New(filepath.Join(dir, q.instanceID.String()))
	locked, err := lock.TryLockContext(ctx, 20*time.Millisecond)
	if err != nil {
		return err
	}
	if !locked {
		return ctx.Err()
	}
	defer lock.Close()
	return work(ctx)
}

// WithPublication rechecks the durable fence just before any network I/O and
// keeps the fence through the publisher's deadline.
func (q *HistoryQueue) WithPublication(ctx context.Context, job *HistoryJob, send func(context.Context) error) error {
	return q.withHistoryDeliveryLock(ctx, func(fence context.Context) error {
		if err := q.checkNotRevoked(fence, true); err != nil {
			return err
		}
		if err := q.checkClaim(fence, job); err != nil {
			return err
		}
		return send(fence)
	})
}
