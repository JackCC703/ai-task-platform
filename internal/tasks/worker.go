package tasks

import (
	"context"
	"errors"
	"log"
	"sync"
	"time"
)

type Provider interface {
	Run(context.Context, string) (string, error)
}
type PermanentError struct{ Message string }

func (e PermanentError) Error() string { return e.Message }

type Waiter interface {
	Wait(context.Context)
	Notify(context.Context)
}
type Pool struct {
	Store    Store
	Provider Provider
	Wake     Waiter
	Workers  int
	Timeout  time.Duration
	Poll     time.Duration
}

func (p *Pool) Run(ctx context.Context) {
	var wg sync.WaitGroup
	for i := 0; i < p.Workers; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); p.loop(ctx) }()
	}
	wg.Wait()
}
func (p *Pool) loop(ctx context.Context) {
	for ctx.Err() == nil {
		claimCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		t, err := p.Store.Claim(claimCtx, p.Timeout+15*time.Second)
		cancel()
		if err != nil {
			if !errors.Is(err, ErrNotFound) && ctx.Err() == nil {
				log.Printf("claim: %v", err)
			}
			p.wait(ctx)
			continue
		}
		runCtx, stop := context.WithTimeout(ctx, p.Timeout)
		result, runErr := p.Provider.Run(runCtx, t.Prompt)
		stop()
		// Complete with an independent, bounded context on graceful shutdown.
		writeCtx, done := context.WithTimeout(context.Background(), 5*time.Second)
		var permanent PermanentError
		delay := time.Second * time.Duration(1<<min(t.Attempts-1, 5))
		if e := p.Store.Finish(writeCtx, t, result, runErr, delay, !errors.As(runErr, &permanent)); e != nil && !errors.Is(e, ErrTerminal) {
			log.Printf("finish %s: %v", t.ID, e)
		}
		done()
	}
}
func (p *Pool) wait(ctx context.Context) {
	if p.Wake != nil {
		c, stop := context.WithTimeout(ctx, p.Poll)
		defer stop()
		p.Wake.Wait(c)
		return
	}
	timer := time.NewTimer(p.Poll)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-timer.C:
	}
}
