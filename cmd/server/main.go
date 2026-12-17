package main

import (
	"context"
	"database/sql"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/JackCC703/ai-task-platform/internal/tasks"
	_ "github.com/go-sql-driver/mysql"
	"github.com/redis/go-redis/v9"
)

func env(key, def string) string {
	if s := os.Getenv(key); s != "" {
		return s
	}
	return def
}
func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	workers, err := strconv.Atoi(env("WORKERS", "4"))
	if err != nil || workers < 1 || workers > 64 {
		log.Fatal("WORKERS must be 1-64")
	}
	timeout, err := time.ParseDuration(env("TASK_TIMEOUT", "30s"))
	if err != nil || timeout < time.Second || timeout > 10*time.Minute {
		log.Fatal("TASK_TIMEOUT must be 1s-10m")
	}
	var store tasks.Store
	switch env("STORE", "memory") {
	case "memory":
		store = tasks.NewMemoryStore()
		log.Println("memory mode: task state is not persistent")
	case "mysql":
		dsn := os.Getenv("MYSQL_DSN")
		if dsn == "" {
			log.Fatal("MYSQL_DSN required (include parseTime=true&loc=UTC)")
		}
		db, err := sql.Open("mysql", dsn)
		if err != nil {
			log.Fatal(err)
		}
		defer db.Close()
		db.SetMaxOpenConns(workers + 8)
		db.SetMaxIdleConns(workers + 4)
		db.SetConnMaxLifetime(5 * time.Minute)
		s := &tasks.MySQLStore{DB: db}
		c, cancel := context.WithTimeout(ctx, 10*time.Second)
		err = s.Init(c)
		cancel()
		if err != nil {
			log.Fatal(err)
		}
		store = s
	default:
		log.Fatal("STORE must be memory or mysql")
	}
	var wake tasks.Waiter
	if addr := os.Getenv("REDIS_ADDR"); addr != "" {
		client := redis.NewClient(&redis.Options{Addr: addr, Password: os.Getenv("REDIS_PASSWORD"), DialTimeout: 500 * time.Millisecond, ReadTimeout: 500 * time.Millisecond, WriteTimeout: 500 * time.Millisecond, MaxRetries: -1, ContextTimeoutEnabled: true})
		defer client.Close()
		wake = tasks.RedisWake{Client: client}
	}
	var provider tasks.Provider = tasks.MockProvider{}
	if endpoint := os.Getenv("MODEL_ENDPOINT"); endpoint != "" {
		if os.Getenv("MODEL_NAME") == "" {
			log.Fatal("MODEL_NAME is required for remote provider")
		}
		provider = tasks.HTTPProvider{Endpoint: endpoint, Model: os.Getenv("MODEL_NAME"), APIKey: os.Getenv("MODEL_API_KEY"), Client: &http.Client{Timeout: timeout, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}
	}
	p := &tasks.Pool{Store: store, Provider: provider, Wake: wake, Workers: workers, Timeout: timeout, Poll: time.Second}
	done := make(chan struct{})
	go func() { p.Run(ctx); close(done) }()
	srv := &http.Server{Addr: env("LISTEN_ADDR", "127.0.0.1:8080"), Handler: tasks.Router(store, wake), ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 15 * time.Second, WriteTimeout: 15 * time.Second, IdleTimeout: 60 * time.Second}
	go func() {
		log.Printf("listening %s", srv.Addr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Printf("server error: %v", err)
			stop()
		}
	}()
	<-ctx.Done()
	shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdown); err != nil {
		log.Printf("shutdown: %v", err)
	}
	<-done
}
