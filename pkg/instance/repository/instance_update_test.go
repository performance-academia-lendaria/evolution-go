package instance_repository

import (
	"errors"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
)

func TestUpdateOfDeletedInstanceCannotInsertItAgain(t *testing.T) {
	sqlDB, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { sqlDB.Close() })
	db, err := gorm.Open(postgres.New(postgres.Config{Conn: sqlDB}), &gorm.Config{})
	if err != nil {
		t.Fatal(err)
	}
	repository := NewInstanceRepository(db)
	for index, update := range []func(*instance_model.Instance) error{
		func(instance *instance_model.Instance) error {
			return repository.UpdateDisconnected(instance.Id, true)
		},
		func(instance *instance_model.Instance) error {
			return repository.UpdateConnectionSettings(t.Context(), instance, true)
		},
	} {
		mock.ExpectBegin()
		mock.ExpectExec(`UPDATE "instances" SET`).WillReturnResult(sqlmock.NewResult(0, 0))
		mock.ExpectCommit()
		if index == 1 {
			mock.ExpectQuery(`SELECT .* FROM "instances"`).WillReturnRows(sqlmock.NewRows([]string{"id"}))
		}
		err := update(&instance_model.Instance{
			Id:      "ab2874ed-0f43-4c9c-bb07-6701bcb66518",
			Webhook: "https://example.test/webhook",
		})
		if !errors.Is(err, gorm.ErrRecordNotFound) {
			t.Fatalf("a removed instance must remain removed: %v", err)
		}
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}
