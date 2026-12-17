package tasks

import (
	"context"
	"sort"
	"sync"
	"time"
)

type MemoryStore struct {
	mu    sync.Mutex
	tasks map[string]Task
	keys  map[string]string
}

func NewMemoryStore() *MemoryStore {
	return &MemoryStore{tasks: map[string]Task{}, keys: map[string]string{}}
}
func (s *MemoryStore) Ping(context.Context) error { return nil }
func (s *MemoryStore) Create(_ context.Context, t Task) (Task, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if t.Key != "" {
		if id, ok := s.keys[t.Key]; ok {
			old := s.tasks[id]
			if old.Prompt != t.Prompt || old.MaxAttempts != t.MaxAttempts {
				return Task{}, false, ErrConflict
			}
			return old, false, nil
		}
		s.keys[t.Key] = t.ID
	}
	s.tasks[t.ID] = t
	return t, true, nil
}
func (s *MemoryStore) Get(_ context.Context, id string) (Task, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	t, ok := s.tasks[id]
	if !ok {
		return Task{}, ErrNotFound
	}
	return t, nil
}
func (s *MemoryStore) List(_ context.Context, limit, offset int) ([]Task, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	all := make([]Task, 0, len(s.tasks))
	for _, t := range s.tasks {
		all = append(all, t)
	}
	sort.Slice(all, func(i, j int) bool {
		if all[i].CreatedAt.Equal(all[j].CreatedAt) {
			return all[i].ID > all[j].ID
		}
		return all[i].CreatedAt.After(all[j].CreatedAt)
	})
	if offset >= len(all) {
		return []Task{}, nil
	}
	end := offset + limit
	if end > len(all) {
		end = len(all)
	}
	return all[offset:end], nil
}
func (s *MemoryStore) Claim(_ context.Context, lease time.Duration) (Task, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now().UTC()
	var chosen Task
	for id, t := range s.tasks {
		if t.Status == Running && !t.LeaseUntil.After(now) {
			t = next(t, "", context.DeadlineExceeded, 0, true)
			t.AvailableAt = now
			s.tasks[id] = t
		}
		if t.Status == Queued && !t.AvailableAt.After(now) && (chosen.ID == "" || t.AvailableAt.Before(chosen.AvailableAt)) {
			chosen = t
		}
	}
	if chosen.ID == "" {
		return Task{}, ErrNotFound
	}
	chosen.Status = Running
	chosen.Attempts++
	chosen.LeaseToken = NewID()
	chosen.LeaseUntil = now.Add(lease)
	chosen.UpdatedAt = now
	s.tasks[chosen.ID] = chosen
	return chosen, nil
}
func (s *MemoryStore) Finish(_ context.Context, claim Task, result string, err error, delay time.Duration, retry bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	t, ok := s.tasks[claim.ID]
	if !ok {
		return ErrNotFound
	}
	if t.Status != Running || t.LeaseToken != claim.LeaseToken || !t.LeaseUntil.After(time.Now()) {
		return ErrTerminal
	}
	s.tasks[t.ID] = next(t, result, err, delay, retry)
	return nil
}
func (s *MemoryStore) Cancel(_ context.Context, id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	t, ok := s.tasks[id]
	if !ok {
		return ErrNotFound
	}
	if terminal(t.Status) {
		return ErrTerminal
	}
	t.Status = Canceled
	t.UpdatedAt = time.Now().UTC()
	t.LeaseToken = ""
	t.LeaseUntil = time.Time{}
	s.tasks[id] = t
	return nil
}
