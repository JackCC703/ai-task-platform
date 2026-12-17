package tasks

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestIdempotencyAndFencing(t *testing.T) {
	ctx := context.Background()
	s := NewMemoryStore()
	a, created, err := s.Create(ctx, NewTask("hello", "key", 3))
	if err != nil || !created {
		t.Fatal(a, created, err)
	}
	b, created, err := s.Create(ctx, NewTask("hello", "key", 3))
	if err != nil || created || b.ID != a.ID {
		t.Fatal(b, created, err)
	}
	_, _, err = s.Create(ctx, NewTask("different", "key", 3))
	if !errors.Is(err, ErrConflict) {
		t.Fatal(err)
	}
	first, err := s.Claim(ctx, time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(5 * time.Millisecond)
	second, err := s.Claim(ctx, time.Second)
	if err != nil || second.Attempts != 2 {
		t.Fatal(second, err)
	}
	if err = s.Finish(ctx, first, "stale", nil, 0, false); !errors.Is(err, ErrTerminal) {
		t.Fatal(err)
	}
	if err = s.Cancel(ctx, a.ID); err != nil {
		t.Fatal(err)
	}
	if err = s.Finish(ctx, second, "stale", nil, 0, false); !errors.Is(err, ErrTerminal) {
		t.Fatal(err)
	}
	got, _ := s.Get(ctx, a.ID)
	if got.Status != Canceled {
		t.Fatal(got)
	}
}
func TestRetryAndExhaustion(t *testing.T) {
	ctx := context.Background()
	s := NewMemoryStore()
	a, _, _ := s.Create(ctx, NewTask("x", "", 2))
	for i := 1; i <= 2; i++ {
		claim, err := s.Claim(ctx, time.Second)
		if err != nil || claim.Attempts != i {
			t.Fatal(claim, err)
		}
		if err = s.Finish(ctx, claim, "", errors.New("temporary"), 0, true); err != nil {
			t.Fatal(err)
		}
	}
	got, _ := s.Get(ctx, a.ID)
	if got.Status != Failed || got.Attempts != 2 {
		t.Fatal(got)
	}
	if _, err := s.Claim(ctx, time.Second); !errors.Is(err, ErrNotFound) {
		t.Fatal(err)
	}
}

type countingProvider struct{ active, peak atomic.Int32 }

func (p *countingProvider) Run(ctx context.Context, _ string) (string, error) {
	a := p.active.Add(1)
	defer p.active.Add(-1)
	for {
		old := p.peak.Load()
		if a <= old || p.peak.CompareAndSwap(old, a) {
			break
		}
	}
	select {
	case <-ctx.Done():
		return "", ctx.Err()
	case <-time.After(35 * time.Millisecond):
		return "result", nil
	}
}
func TestWorkerPool(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s := NewMemoryStore()
	for i := 0; i < 9; i++ {
		s.Create(ctx, NewTask("x", "", 2))
	}
	provider := &countingProvider{}
	p := Pool{Store: s, Provider: provider, Workers: 3, Timeout: time.Second, Poll: 5 * time.Millisecond}
	done := make(chan struct{})
	go func() { p.Run(ctx); close(done) }()
	defer func() { cancel(); <-done }()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		all, _ := s.List(ctx, 20, 0)
		n := 0
		for _, a := range all {
			if a.Status == Succeeded {
				n++
			}
		}
		if n == 9 {
			if provider.peak.Load() != 3 {
				t.Fatal(provider.peak.Load())
			}
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("workers did not complete")
}
func TestHTTP(t *testing.T) {
	r := Router(NewMemoryStore(), nil)
	req := func(method, path, body, key string) *httptest.ResponseRecorder {
		q := httptest.NewRequest(method, path, strings.NewReader(body))
		q.Header.Set("Content-Type", "application/json")
		q.Header.Set("Idempotency-Key", key)
		w := httptest.NewRecorder()
		r.ServeHTTP(w, q)
		return w
	}
	a := req("POST", "/v1/tasks", `{"prompt":"hello"}`, "abc")
	if a.Code != 202 {
		t.Fatal(a.Code, a.Body.String())
	}
	var job Task
	if err := json.Unmarshal(a.Body.Bytes(), &job); err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		method, path, body, key string
		want                    int
	}{
		{"POST", "/v1/tasks", `{"prompt":"hello"}`, "abc", 200},
		{"POST", "/v1/tasks", `{"prompt":"new"}`, "abc", 409},
		{"POST", "/v1/tasks", `{"prompt":""}`, "", 400},
		{"GET", "/v1/tasks?limit=101", "", "", 400},
		{"GET", "/v1/tasks/" + job.ID, "", "", 200},
		{"POST", "/v1/tasks/" + job.ID + "/cancel", "", "", 204},
		{"POST", "/v1/tasks/" + job.ID + "/cancel", "", "", 409},
		{"GET", "/v1/tasks/missing", "", "", 404},
		{"GET", "/healthz", "", "", 200},
	}
	for _, c := range cases {
		w := req(c.method, c.path, c.body, c.key)
		if w.Code != c.want {
			t.Errorf("%s %s: got %d want %d (%s)", c.method, c.path, w.Code, c.want, w.Body.String())
		}
	}
}
func TestProvider(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer demo" {
			t.Error("missing auth")
		}
		w.Write([]byte(`{"choices":[{"message":{"content":"answer"}}]}`))
	}))
	defer server.Close()
	p := HTTPProvider{Endpoint: server.URL, Model: "demo", APIKey: "demo", Client: server.Client()}
	result, err := p.Run(context.Background(), "hi")
	if err != nil || result != "answer" {
		t.Fatal(result, err)
	}
}
