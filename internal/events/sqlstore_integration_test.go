package events

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
)

// This test creates and drops its own isolated database on the explicitly
// supplied development MySQL server. It never truncates an existing schema.
func integrationDatabase(t *testing.T) *sql.DB {
	t.Helper()
	dsn := os.Getenv("EVENTS_MYSQL_TEST_DSN")
	if dsn == "" {
		t.Skip("set EVENTS_MYSQL_TEST_DSN for transactional MySQL integration tests")
	}
	config, err := mysql.ParseDSN(dsn)
	if err != nil {
		t.Fatal("invalid integration-test DSN")
	}
	config.DBName = ""
	config.ParseTime = true
	admin, err := sql.Open("mysql", config.FormatDSN())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { admin.Close() })
	database := fmt.Sprintf("events_test_%d", time.Now().UnixNano())
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	if _, err := admin.ExecContext(ctx, "CREATE DATABASE "+database); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cleanupCancel()
		if _, err := admin.ExecContext(cleanupCtx, "DROP DATABASE "+database); err != nil {
			t.Errorf("drop isolated test database: %v", err)
		}
	})
	config.DBName = database
	db, err := sql.Open("mysql", config.FormatDSN())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	db.SetMaxOpenConns(16)
	migrationPath := os.Getenv("EVENTS_TEST_MIGRATION")
	if migrationPath == "" {
		migrationPath = filepath.Join("testdata", "000001_event_infrastructure.up.sql")
	}
	migration, err := os.ReadFile(migrationPath)
	if err != nil {
		t.Fatal(err)
	}
	for _, statement := range strings.Split(string(migration), ";") {
		if strings.TrimSpace(statement) != "" {
			if _, err := db.ExecContext(ctx, statement); err != nil {
				t.Fatal(err)
			}
		}
	}
	return db
}

func TestSQLIntegration(t *testing.T) {
	db := integrationDatabase(t)
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	t.Run("append shares the domain transaction", func(t *testing.T) {
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := Append(ctx, tx, testEvent()); err != nil {
			t.Fatal(err)
		}
		if err := tx.Rollback(); err != nil {
			t.Fatal(err)
		}
		var count int
		if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM platform_outbox").Scan(&count); err != nil || count != 0 {
			t.Fatalf("rolled-back event persisted: count=%d err=%v", count, err)
		}
	})

	t.Run("expired lease cannot acknowledge a new owner", func(t *testing.T) {
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := Append(ctx, tx, testEvent()); err != nil {
			t.Fatal(err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
		store := NewSQLStore(db)
		claims, err := store.Claim(ctx, 1, time.Second)
		if err != nil || len(claims) != 1 {
			t.Fatalf("first claim: %v %v", claims, err)
		}
		old := claims[0]
		concurrent, err := store.Claim(ctx, 1, time.Second)
		if err != nil || len(concurrent) != 0 {
			t.Fatalf("active lease was stolen: %v %v", concurrent, err)
		}
		time.Sleep(1100 * time.Millisecond)
		claims, err = store.Claim(ctx, 1, time.Second)
		if err != nil || len(claims) != 1 || claims[0].Token == old.Token || claims[0].Attempts != 2 {
			t.Fatalf("lease did not recover: %v %v", claims, err)
		}
		if err := store.Complete(ctx, old); !errors.Is(err, ErrLeaseLost) {
			t.Fatalf("stale completion must fail: %v", err)
		}
		if err := store.Complete(ctx, claims[0]); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("concurrent deliveries commit one database effect", func(t *testing.T) {
		if _, err := db.ExecContext(ctx, "CREATE TABLE test_effect (id INT PRIMARY KEY, total INT NOT NULL)"); err != nil {
			t.Fatal(err)
		}
		if _, err := db.ExecContext(ctx, "INSERT INTO test_effect VALUES (1, 0)"); err != nil {
			t.Fatal(err)
		}
		handler := func(ctx context.Context, tx *sql.Tx, _ Envelope) error {
			_, err := tx.ExecContext(ctx, "UPDATE test_effect SET total = total + 1 WHERE id = 1")
			return err
		}
		var wait sync.WaitGroup
		for i := 0; i < 8; i++ {
			wait.Add(1)
			go func() {
				defer wait.Done()
				if _, err := ProcessOnce(ctx, db, "test-consumer", testEvent(), handler); err != nil {
					t.Errorf("process duplicate delivery: %v", err)
				}
			}()
		}
		wait.Wait()
		var count int
		if err := db.QueryRowContext(ctx, "SELECT total FROM test_effect WHERE id = 1").Scan(&count); err != nil || count != 1 {
			t.Fatalf("effect applied more than once: total=%d err=%v", count, err)
		}
		event := testEvent()
		event.Sequence++
		if _, err := ProcessOnce(ctx, db, "test-consumer", event, handler); !errors.Is(err, ErrEventIDConflict) {
			t.Fatalf("different content under the same ID must fail: %v", err)
		}
	})

	t.Run("unimplemented handler leaves no receipt", func(t *testing.T) {
		_, err := ProcessOnce(ctx, db, "unimplemented", testEvent(), UnimplementedHandler)
		if !errors.Is(err, ErrHandlerNotImplemented) {
			t.Fatalf("missing implementation must fail: %v", err)
		}
		var count int
		if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM platform_event_receipts WHERE consumer_name = 'unimplemented'").Scan(&count); err != nil || count != 0 {
			t.Fatalf("failed handler left a receipt: count=%d err=%v", count, err)
		}
	})
}
