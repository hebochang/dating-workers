package events

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"time"
)

// Append must run in the same transaction as the domain change. The caller
// commits that transaction only after both writes succeed.
func Append(ctx context.Context, tx *sql.Tx, event Envelope) error {
	if tx == nil {
		return errors.New("outbox append requires an active transaction")
	}
	payload, err := Encode(event)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO platform_outbox
		(event_id, aggregate_key, aggregate_sequence, event_type, payload, occurred_at)
		VALUES (?, ?, ?, ?, ?, ?)`, event.ID, event.Key(), event.Sequence, event.Type, payload, event.OccurredAt.UTC())
	if err != nil {
		return fmt.Errorf("append outbox: %w", err)
	}
	return nil
}

type Claim struct {
	RowID    int64
	EventID  string
	Payload  []byte
	Token    string
	Attempts int
}

// OutboxStore enforces lease ownership for every mutation. A successful
// broker publish followed by a lost lease may be published again.
type OutboxStore interface {
	Claim(context.Context, int, time.Duration) ([]Claim, error)
	Renew(context.Context, Claim, time.Duration) error
	Complete(context.Context, Claim) error
	Retry(context.Context, Claim, time.Duration, string, bool) error
}

type SQLStore struct {
	db *sql.DB
}

func NewSQLStore(db *sql.DB) *SQLStore {
	return &SQLStore{db: db}
}

func (s *SQLStore) Claim(ctx context.Context, limit int, lease time.Duration) ([]Claim, error) {
	if s.db == nil || limit < 1 || limit > 1000 || lease < time.Second {
		return nil, errors.New("invalid outbox database, batch size or lease duration")
	}
	var tokenBytes [16]byte
	if _, err := rand.Read(tokenBytes[:]); err != nil {
		return nil, fmt.Errorf("create lease token: %w", err)
	}
	token := hex.EncodeToString(tokenBytes[:])
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	rows, err := tx.QueryContext(ctx, `SELECT id, event_id, payload, attempts
		FROM platform_outbox
		WHERE delivered_at IS NULL AND failed_at IS NULL
		  AND available_at <= UTC_TIMESTAMP(6)
		  AND (lease_until IS NULL OR lease_until <= UTC_TIMESTAMP(6))
		ORDER BY id LIMIT ? FOR UPDATE SKIP LOCKED`, limit)
	if err != nil {
		return nil, fmt.Errorf("claim outbox: %w", err)
	}
	var claims []Claim
	for rows.Next() {
		claim := Claim{Token: token}
		if err := rows.Scan(&claim.RowID, &claim.EventID, &claim.Payload, &claim.Attempts); err != nil {
			rows.Close()
			return nil, err
		}
		claim.Attempts++
		claims = append(claims, claim)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}
	for _, claim := range claims {
		_, err = tx.ExecContext(ctx, `UPDATE platform_outbox
			SET lease_token = ?, lease_until = DATE_ADD(UTC_TIMESTAMP(6), INTERVAL ? MICROSECOND), attempts = attempts + 1
			WHERE id = ?`, token, lease.Microseconds(), claim.RowID)
		if err != nil {
			return nil, err
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("commit outbox claims: %w", err)
	}
	return claims, nil
}

func (s *SQLStore) Renew(ctx context.Context, claim Claim, lease time.Duration) error {
	if s.db == nil || lease < time.Second {
		return errors.New("invalid outbox database or lease duration")
	}
	result, err := s.db.ExecContext(ctx, `UPDATE platform_outbox
		SET lease_until = DATE_ADD(UTC_TIMESTAMP(6), INTERVAL ? MICROSECOND)
		WHERE id = ? AND lease_token = ? AND delivered_at IS NULL AND failed_at IS NULL
		  AND lease_until > UTC_TIMESTAMP(6)`, lease.Microseconds(), claim.RowID, claim.Token)
	return checkLease(result, err)
}

func (s *SQLStore) Complete(ctx context.Context, claim Claim) error {
	if s.db == nil {
		return errors.New("outbox database is required")
	}
	result, err := s.db.ExecContext(ctx, `UPDATE platform_outbox
		SET delivered_at = UTC_TIMESTAMP(6), lease_token = NULL, lease_until = NULL, last_error = NULL
		WHERE id = ? AND lease_token = ? AND delivered_at IS NULL AND failed_at IS NULL`, claim.RowID, claim.Token)
	return checkLease(result, err)
}

func (s *SQLStore) Retry(ctx context.Context, claim Claim, delay time.Duration, reason string, terminal bool) error {
	if s.db == nil || delay < 0 || len(reason) > 64 {
		return errors.New("invalid outbox retry parameters")
	}
	result, err := s.db.ExecContext(ctx, `UPDATE platform_outbox
		SET available_at = DATE_ADD(UTC_TIMESTAMP(6), INTERVAL ? MICROSECOND),
		    failed_at = IF(?, UTC_TIMESTAMP(6), NULL), last_error = ?, lease_token = NULL, lease_until = NULL
		WHERE id = ? AND lease_token = ? AND delivered_at IS NULL AND failed_at IS NULL`,
		delay.Microseconds(), terminal, reason, claim.RowID, claim.Token)
	return checkLease(result, err)
}

func checkLease(result sql.Result, err error) error {
	if err != nil {
		return err
	}
	count, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if count != 1 {
		return ErrLeaseLost
	}
	return nil
}
