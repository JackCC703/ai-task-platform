package tasks

import (
	"context"
	"github.com/redis/go-redis/v9"
	"time"
)

type RedisWake struct{ Client *redis.Client }

// Redis is a best-effort wake-up hint; the durable queue lives in MySQL.
// Limit list length and expiry so notifications cannot grow unbounded.
const wakeKey = "ai-task-platform:notify"

func (w RedisWake) Notify(ctx context.Context) {
	c, stop := context.WithTimeout(ctx, 500*time.Millisecond)
	defer stop()
	_, _ = w.Client.Pipelined(c, func(p redis.Pipeliner) error {
		p.LPush(c, wakeKey, "1")
		p.LTrim(c, wakeKey, 0, 99)
		p.Expire(c, wakeKey, time.Minute)
		return nil
	})
}
func (w RedisWake) Wait(ctx context.Context) {
	// Poll briefly via RPOP. Fall back to the caller's polling deadline.
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			if _, err := w.Client.RPop(ctx, wakeKey).Result(); err == nil {
				return
			} else if err != redis.Nil {
				<-ctx.Done()
				return
			}
		}
	}
}
