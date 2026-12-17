package tasks

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"time"
)

type Status string

const (
	Queued    Status = "queued"
	Running   Status = "running"
	Succeeded Status = "succeeded"
	Failed    Status = "failed"
	Canceled  Status = "canceled"
)

var (
	ErrNotFound = errors.New("task not found")
	ErrConflict = errors.New("idempotency key already used with a different request")
	ErrTerminal = errors.New("task is already terminal")
)

type Task struct {
	ID          string    `json:"id"`
	Key         string    `json:"-"`
	Prompt      string    `json:"prompt"`
	Status      Status    `json:"status"`
	Attempts    int       `json:"attempts"`
	MaxAttempts int       `json:"max_attempts"`
	Result      string    `json:"result,omitempty"`
	Error       string    `json:"error,omitempty"`
	CreatedAt   time.Time `json:"created_at"`
	UpdatedAt   time.Time `json:"updated_at"`
	AvailableAt time.Time `json:"available_at"`
	LeaseUntil  time.Time `json:"-"`
	LeaseToken  string    `json:"-"`
}
type Store interface {
	Create(context.Context, Task) (Task, bool, error)
	Get(context.Context, string) (Task, error)
	List(context.Context, int, int) ([]Task, error)
	Claim(context.Context, time.Duration) (Task, error)
	Finish(context.Context, Task, string, error, time.Duration, bool) error
	Cancel(context.Context, string) error
	Ping(context.Context) error
}

func NewID() string {
	var x [16]byte
	if _, err := rand.Read(x[:]); err != nil {
		panic(err)
	}
	return hex.EncodeToString(x[:])
}
func NewTask(prompt, key string, max int) Task {
	now := time.Now().UTC()
	return Task{ID: NewID(), Prompt: prompt, Key: key, Status: Queued, MaxAttempts: max, CreatedAt: now, UpdatedAt: now, AvailableAt: now}
}
func terminal(s Status) bool { return s == Succeeded || s == Failed || s == Canceled }
func next(t Task, result string, err error, delay time.Duration, retryable bool) Task {
	t.UpdatedAt = time.Now().UTC()
	t.LeaseToken = ""
	t.LeaseUntil = time.Time{}
	if err == nil {
		t.Status = Succeeded
		t.Result = result
		t.Error = ""
		return t
	}
	t.Error = err.Error()
	if t.Attempts >= t.MaxAttempts || !retryable {
		t.Status = Failed
	} else {
		t.Status = Queued
		t.AvailableAt = t.UpdatedAt.Add(delay)
	}
	return t
}
