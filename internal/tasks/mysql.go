package tasks

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

type MySQLStore struct{ DB *sql.DB }

const columns = "id,COALESCE(idempotency_key,''),prompt,status,attempts,max_attempts,result,error_message,created_at,updated_at,available_at,lease_until,lease_token"
const schema = `CREATE TABLE IF NOT EXISTS tasks (
 id CHAR(32) PRIMARY KEY, idempotency_key VARBINARY(128) UNIQUE NULL,
 prompt TEXT NOT NULL, status VARCHAR(16) NOT NULL, attempts INT NOT NULL, max_attempts INT NOT NULL,
 result MEDIUMTEXT NOT NULL, error_message TEXT NOT NULL,
 created_at DATETIME(6) NOT NULL, updated_at DATETIME(6) NOT NULL, available_at DATETIME(6) NOT NULL,
 lease_until DATETIME(6) NULL, lease_token VARCHAR(32) NOT NULL,
 INDEX idx_claim (status,available_at,id), INDEX idx_lease (status,lease_until)
) ENGINE=InnoDB`

func (s *MySQLStore) Init(ctx context.Context) error {
	_, err := s.DB.ExecContext(ctx, schema)
	return err
}
func (s *MySQLStore) Ping(ctx context.Context) error { return s.DB.PingContext(ctx) }

type scanner interface{ Scan(...any) error }

func scan(r scanner) (Task, error) {
	var t Task
	var lease sql.NullTime
	err := r.Scan(&t.ID, &t.Key, &t.Prompt, &t.Status, &t.Attempts, &t.MaxAttempts, &t.Result, &t.Error, &t.CreatedAt, &t.UpdatedAt, &t.AvailableAt, &lease, &t.LeaseToken)
	if lease.Valid {
		t.LeaseUntil = lease.Time
	}
	if errors.Is(err, sql.ErrNoRows) {
		return Task{}, ErrNotFound
	}
	return t, err
}
func (s *MySQLStore) Create(ctx context.Context, t Task) (Task, bool, error) {
	var key any
	if t.Key != "" {
		key = t.Key
	}
	_, err := s.DB.ExecContext(ctx, `INSERT INTO tasks(id,idempotency_key,prompt,status,attempts,max_attempts,result,error_message,created_at,updated_at,available_at,lease_until,lease_token) VALUES(?,?,?,?,?,?,?,?,?,?,?,NULL,'')`, t.ID, key, t.Prompt, t.Status, t.Attempts, t.MaxAttempts, "", "", t.CreatedAt, t.UpdatedAt, t.AvailableAt)
	if err == nil {
		return t, true, nil
	}
	if t.Key != "" {
		old, e := scan(s.DB.QueryRowContext(ctx, "SELECT "+columns+" FROM tasks WHERE idempotency_key=?", t.Key))
		if e == nil {
			if old.Prompt != t.Prompt || old.MaxAttempts != t.MaxAttempts {
				return Task{}, false, ErrConflict
			}
			return old, false, nil
		}
	}
	return Task{}, false, err
}
func (s *MySQLStore) Get(ctx context.Context, id string) (Task, error) {
	return scan(s.DB.QueryRowContext(ctx, "SELECT "+columns+" FROM tasks WHERE id=?", id))
}
func (s *MySQLStore) List(ctx context.Context, limit, offset int) ([]Task, error) {
	rows, err := s.DB.QueryContext(ctx, "SELECT "+columns+" FROM tasks ORDER BY created_at DESC,id DESC LIMIT ? OFFSET ?", limit, offset)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	all := []Task{}
	for rows.Next() {
		t, e := scan(rows)
		if e != nil {
			return nil, e
		}
		all = append(all, t)
	}
	return all, rows.Err()
}
func (s *MySQLStore) Claim(ctx context.Context, lease time.Duration) (Task, error) {
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return Task{}, err
	}
	defer tx.Rollback()
	now := time.Now().UTC()
	// Recover expired leases. Row locks and lease fencing prevent stale workers overwriting current results.
	_, err = tx.ExecContext(ctx, `UPDATE tasks SET status=IF(attempts>=max_attempts,'failed','queued'),error_message='worker lease expired',available_at=?,updated_at=?,lease_until=NULL,lease_token='' WHERE status='running' AND lease_until<=?`, now, now, now)
	if err != nil {
		return Task{}, err
	}
	t, err := scan(tx.QueryRowContext(ctx, "SELECT "+columns+" FROM tasks WHERE status='queued' AND available_at<=? ORDER BY available_at,id LIMIT 1 FOR UPDATE SKIP LOCKED", now))
	if errors.Is(err, ErrNotFound) {
		if e := tx.Commit(); e != nil {
			return Task{}, e
		}
		return Task{}, ErrNotFound
	}
	if err != nil {
		return Task{}, err
	}
	t.Status = Running
	t.Attempts++
	t.LeaseToken = NewID()
	t.LeaseUntil = now.Add(lease)
	t.UpdatedAt = now
	_, err = tx.ExecContext(ctx, "UPDATE tasks SET status=?,attempts=?,lease_until=?,lease_token=?,updated_at=? WHERE id=?", t.Status, t.Attempts, t.LeaseUntil, t.LeaseToken, now, t.ID)
	if err != nil {
		return Task{}, err
	}
	return t, tx.Commit()
}
func (s *MySQLStore) Finish(ctx context.Context, t Task, result string, runErr error, delay time.Duration, retry bool) error {
	n := next(t, result, runErr, delay, retry)
	r, err := s.DB.ExecContext(ctx, `UPDATE tasks SET status=?,result=?,error_message=?,available_at=?,updated_at=?,lease_until=NULL,lease_token='' WHERE id=? AND status='running' AND lease_token=? AND lease_until>?`, n.Status, n.Result, n.Error, n.AvailableAt, n.UpdatedAt, t.ID, t.LeaseToken, time.Now().UTC())
	if err != nil {
		return err
	}
	count, err := r.RowsAffected()
	if err != nil {
		return err
	}
	if count == 0 {
		return ErrTerminal
	}
	return nil
}
func (s *MySQLStore) Cancel(ctx context.Context, id string) error {
	r, err := s.DB.ExecContext(ctx, "UPDATE tasks SET status='canceled',updated_at=?,lease_until=NULL,lease_token='' WHERE id=? AND status IN ('queued','running')", time.Now().UTC(), id)
	if err != nil {
		return err
	}
	count, err := r.RowsAffected()
	if err != nil {
		return err
	}
	if count > 0 {
		return nil
	}
	_, err = s.Get(ctx, id)
	if err != nil {
		return err
	}
	return ErrTerminal
}
