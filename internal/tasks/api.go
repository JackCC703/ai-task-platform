package tasks

import (
	"errors"
	"net/http"
	"strconv"
	"strings"

	"github.com/gin-gonic/gin"
)

func Router(store Store, wake Waiter) *gin.Engine {
	r := gin.New()
	r.Use(gin.Recovery(), gin.Logger())
	r.GET("/healthz", func(c *gin.Context) {
		if err := store.Ping(c.Request.Context()); err != nil {
			c.JSON(503, gin.H{"status": "unavailable"})
			return
		}
		c.JSON(200, gin.H{"status": "ok"})
	})
	r.POST("/v1/tasks", func(c *gin.Context) {
		c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, 32*1024)
		var in struct {
			Prompt      string `json:"prompt"`
			MaxAttempts *int   `json:"max_attempts"`
		}
		if err := c.ShouldBindJSON(&in); err != nil {
			c.JSON(400, gin.H{"error": "invalid JSON"})
			return
		}
		in.Prompt = strings.TrimSpace(in.Prompt)
		max := 3
		if in.MaxAttempts != nil {
			max = *in.MaxAttempts
		}
		key := strings.TrimSpace(c.GetHeader("Idempotency-Key"))
		if len(in.Prompt) == 0 || len(in.Prompt) > 8000 || max < 1 || max > 5 || len(key) > 128 {
			c.JSON(400, gin.H{"error": "prompt must be 1-8000 bytes; max_attempts 1-5; key <=128 bytes"})
			return
		}
		t, created, err := store.Create(c.Request.Context(), NewTask(in.Prompt, key, max))
		if err != nil {
			apiError(c, err)
			return
		}
		if created && wake != nil {
			wake.Notify(c.Request.Context())
		}
		c.Header("Location", "/v1/tasks/"+t.ID)
		if created {
			c.JSON(202, t)
		} else {
			c.JSON(200, t)
		}
	})
	r.GET("/v1/tasks/:id", func(c *gin.Context) {
		t, err := store.Get(c.Request.Context(), c.Param("id"))
		if err != nil {
			apiError(c, err)
			return
		}
		c.JSON(200, t)
	})
	r.GET("/v1/tasks", func(c *gin.Context) {
		lim, e1 := strconv.Atoi(c.DefaultQuery("limit", "20"))
		off, e2 := strconv.Atoi(c.DefaultQuery("offset", "0"))
		if e1 != nil || e2 != nil || lim < 1 || lim > 100 || off < 0 || off > 1000000 {
			c.JSON(400, gin.H{"error": "invalid pagination"})
			return
		}
		data, err := store.List(c.Request.Context(), lim, off)
		if err != nil {
			apiError(c, err)
			return
		}
		c.JSON(200, gin.H{"tasks": data, "limit": lim, "offset": off})
	})
	r.POST("/v1/tasks/:id/cancel", func(c *gin.Context) {
		err := store.Cancel(c.Request.Context(), c.Param("id"))
		if err != nil {
			apiError(c, err)
			return
		}
		c.Status(204)
	})
	return r
}
func apiError(c *gin.Context, err error) {
	switch {
	case errors.Is(err, ErrNotFound):
		c.JSON(404, gin.H{"error": "task not found"})
	case errors.Is(err, ErrConflict), errors.Is(err, ErrTerminal):
		c.JSON(409, gin.H{"error": err.Error()})
	default:
		c.JSON(500, gin.H{"error": "internal server error"})
	}
}
