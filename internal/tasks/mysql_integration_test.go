package tasks

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"sync"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
)

func TestMySQLStoreIntegration(t *testing.T) {
	dsn := os.Getenv("TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("TEST_MYSQL_DSN not set; requires an isolated test database")
	}
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	s := &MySQLStore{DB: db}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err = s.Init(ctx); err != nil {
		t.Fatal(err)
	}
	// Only run against an isolated test database: claim uses all queued tasks.
	var count int
	if err = db.QueryRowContext(ctx, "SELECT COUNT(*) FROM tasks").Scan(&count); err != nil || count != 0 {
		t.Fatal("integration test requires empty tasks table", count, err)
	}
	a, created, err := s.Create(ctx, NewTask("hello", NewID(), 3))
	if err != nil || !created {
		t.Fatal(a, created, err)
	}
	defer db.Exec("DELETE FROM tasks WHERE id=?", a.ID)
	old, created, err := s.Create(ctx, NewTask("hello", a.Key, 3))
	if err != nil || created || old.ID != a.ID {
		t.Fatal(old, created, err)
	}
	var wg sync.WaitGroup
	claims := make(chan Task, 2)
	errs := make(chan error, 2)
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			job, e := s.Claim(ctx, time.Second)
			if e == nil {
				claims <- job
			} else if !errors.Is(e, ErrNotFound) {
				errs <- e
			}
		}()
	}
	wg.Wait()
	close(claims)
	close(errs)
	for e := range errs {
		t.Fatal(e)
	}
	if len(claims) != 1 {
		t.Fatal("expected exactly one claim", len(claims))
	}
	job := <-claims
	if job.ID != a.ID || job.Attempts != 1 {
		t.Fatal(job)
	}
	if err = s.Finish(ctx, job, "", errors.New("retry"), 0, true); err != nil {
		t.Fatal(err)
	}
	job, err = s.Claim(ctx, time.Second)
	if err != nil || job.Attempts != 2 {
		t.Fatal(job, err)
	}
	if err = s.Finish(ctx, job, "ok", nil, 0, false); err != nil {
		t.Fatal(err)
	}
	result, err := s.Get(ctx, a.ID)
	if err != nil || result.Status != Succeeded || result.Result != "ok" {
		t.Fatal(result, err)
	}
}
