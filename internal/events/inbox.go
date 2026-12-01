package events

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"

	"github.com/go-sql-driver/mysql"
)

// Handler 在给定事务中修改数据。外部副作用
// 必须写入另一个发件箱，不能共用这个 SQL 事务。
type Handler func(context.Context, *sql.Tx, Envelope) error

func UnimplementedHandler(context.Context, *sql.Tx, Envelope) error {
	return ErrHandlerNotImplemented
}

// ProcessOnce 仅在处理器及其回执提交后返回 true。
// 先前已提交的事件返回 false, nil。两种 nil 错误结果都可以推进 Kafka 偏移量，
// 出错时偏移量必须保持未提交。
func ProcessOnce(ctx context.Context, db *sql.DB, consumerName string, event Envelope, handler Handler) (bool, error) {
	if db == nil || !validKey(consumerName) {
		return false, errors.New("consumer database and valid name are required")
	}
	if handler == nil {
		return false, ErrHandlerNotImplemented
	}
	payload, err := Encode(event)
	if err != nil {
		return false, err
	}
	digest := sha256.Sum256(payload)
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	_, err = tx.ExecContext(ctx, `INSERT INTO platform_event_receipts (consumer_name, event_id, event_hash)
		VALUES (?, ?, ?)`, consumerName, event.ID, digest[:])
	if err != nil {
		var sqlError *mysql.MySQLError
		if !errors.As(err, &sqlError) || sqlError.Number != 1062 {
			return false, fmt.Errorf("insert event receipt: %w", err)
		}
		var storedDigest []byte
		if err := tx.QueryRowContext(ctx, `SELECT event_hash FROM platform_event_receipts
			WHERE consumer_name = ? AND event_id = ?`, consumerName, event.ID).Scan(&storedDigest); err != nil {
			return false, err
		}
		if !bytes.Equal(storedDigest, digest[:]) {
			return false, ErrEventIDConflict
		}
		return false, nil
	}
	if err := handler(ctx, tx, event); err != nil {
		return false, fmt.Errorf("handle event %s: %w", event.ID, err)
	}
	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("commit event receipt: %w", err)
	}
	return true, nil
}
