package main

import (
	"context"
	"reflect"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
)

func TestLoadInstanceProxies(t *testing.T) {
	sqlDB, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer sqlDB.Close()
	db, err := gorm.Open(postgres.New(postgres.Config{Conn: sqlDB}), &gorm.Config{})
	if err != nil {
		t.Fatal(err)
	}
	want := []string{`{"host":"proxy.test","port":"8080"}`, `{"host":"pending.test","port":"8080"}`}
	mock.ExpectQuery(`SELECT DISTINCT "proxy" FROM "instances" WHERE proxy <> \$1 AND proxy <> \$2`).WithArgs("", "null").WillReturnRows(sqlmock.NewRows([]string{"proxy"}).AddRow(want[0]))
	mock.ExpectQuery(`SELECT DISTINCT "unlink_proxy" FROM "qr_instance_commands" WHERE client_name = \$1 AND unlink_due_at IS NOT NULL AND unlink_proxy IS NOT NULL`).
		WithArgs("synthetic-host").WillReturnRows(sqlmock.NewRows([]string{"unlink_proxy"}).AddRow(want[1]))
	got, err := loadInstanceProxies(context.Background(), db, "synthetic-host")
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("proxy records were not returned")
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}
