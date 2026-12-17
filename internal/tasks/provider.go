package tasks

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"
)

type MockProvider struct{}

func (MockProvider) Run(ctx context.Context, prompt string) (string, error) {
	timer := time.NewTimer(150 * time.Millisecond)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return "", ctx.Err()
	case <-timer.C:
		return "Mock inference: " + prompt, nil
	}
}

type HTTPProvider struct {
	Endpoint, Model, APIKey string
	Client                  *http.Client
}

func (p HTTPProvider) Run(ctx context.Context, prompt string) (string, error) {
	payload := map[string]any{"model": p.Model, "messages": []map[string]string{{"role": "user", "content": prompt}}}
	b, err := json.Marshal(payload)
	if err != nil {
		return "", err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.Endpoint, bytes.NewReader(b))
	if err != nil {
		return "", PermanentError{"invalid provider endpoint"}
	}
	req.Header.Set("Content-Type", "application/json")
	if p.APIKey != "" {
		req.Header.Set("Authorization", "Bearer "+p.APIKey)
	}
	client := p.Client
	if client == nil {
		client = http.DefaultClient
	}
	resp, err := client.Do(req)
	if err != nil {
		return "", fmt.Errorf("provider request failed: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		msg := fmt.Sprintf("provider HTTP %d", resp.StatusCode)
		if resp.StatusCode != 429 && resp.StatusCode != 408 && resp.StatusCode < 500 {
			return "", PermanentError{msg}
		}
		return "", fmt.Errorf("%s", msg)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20+1))
	if err != nil {
		return "", err
	}
	if len(body) > 1<<20 {
		return "", PermanentError{"provider response too large"}
	}
	var out struct {
		Choices []struct {
			Message struct {
				Content string `json:"content"`
			} `json:"message"`
		} `json:"choices"`
	}
	if err = json.Unmarshal(body, &out); err != nil || len(out.Choices) == 0 {
		return "", PermanentError{"invalid provider response"}
	}
	return out.Choices[0].Message.Content, nil
}
