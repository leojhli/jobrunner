// Package client is a small Go client for the jobrunner API.
package client

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"jobrunner/internal/job"
)

type Client struct {
	base  string
	token string
	http  *http.Client
}

func New(base, token string) *Client {
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.MaxIdleConnsPerHost = 64
	t.ResponseHeaderTimeout = 30 * time.Second // no overall timeout: followed logs may run for hours
	return &Client{base: strings.TrimRight(base, "/"), token: token, http: &http.Client{Transport: t}}
}

// Error is a reply from the API that was not a success.
type Error struct {
	Status  int
	Message string
}

func (e *Error) Error() string { return e.Message }

func (c *Client) send(ctx context.Context, method, path string, header http.Header, body any) (*http.Response, error) {
	var r io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return nil, err
		}
		r = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, r)
	if err != nil {
		return nil, err
	}
	if header != nil {
		req.Header = header
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode < 300 {
		return resp, nil
	}
	defer resp.Body.Close()
	var e struct {
		Error string `json:"error"`
	}
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	if json.Unmarshal(raw, &e) != nil || e.Error == "" {
		e.Error = fmt.Sprintf("server replied %s", resp.Status)
	}
	return nil, &Error{resp.StatusCode, e.Error}
}

func (c *Client) call(ctx context.Context, method, path string, header http.Header, in, out any) error {
	resp, err := c.send(ctx, method, path, header, in)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	return json.NewDecoder(resp.Body).Decode(out)
}

// Submit queues a job. The key makes it safe to retry: the same key and job
// never run twice.
func (c *Client) Submit(ctx context.Context, spec job.Spec, key string) (job.Job, error) {
	var j job.Job
	h := http.Header{}
	if key != "" {
		h.Set("Idempotency-Key", key)
	}
	err := c.call(ctx, "POST", "/v1/jobs", h, spec, &j)
	return j, err
}

func (c *Client) Get(ctx context.Context, id int64) (job.Job, error) {
	var j job.Job
	err := c.call(ctx, "GET", fmt.Sprintf("/v1/jobs/%d", id), nil, nil, &j)
	return j, err
}

func (c *Client) List(ctx context.Context, state string, all bool, limit int) ([]job.Job, error) {
	q := url.Values{"limit": {strconv.Itoa(limit)}}
	if state != "" {
		q.Set("state", state)
	}
	if all {
		q.Set("all", "true")
	}
	var out struct{ Jobs []job.Job }
	err := c.callInto(ctx, "/v1/jobs?"+q.Encode(), &out)
	return out.Jobs, err
}

func (c *Client) callInto(ctx context.Context, path string, out any) error {
	return c.call(ctx, "GET", path, nil, nil, out)
}

func (c *Client) Cancel(ctx context.Context, id int64) (job.State, error) {
	var out struct{ State job.State }
	err := c.call(ctx, "POST", fmt.Sprintf("/v1/jobs/%d/cancel", id), nil, nil, &out)
	return out.State, err
}

// Logs copies a job's output to w. Attempt 0 means the latest.
func (c *Client) Logs(ctx context.Context, id int64, attempt int, follow bool, w io.Writer) error {
	q := url.Values{}
	if attempt > 0 {
		q.Set("attempt", strconv.Itoa(attempt))
	}
	if follow {
		q.Set("follow", "true")
	}
	resp, err := c.send(ctx, "GET", fmt.Sprintf("/v1/jobs/%d/logs?%s", id, q.Encode()), nil, nil)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if _, err := io.Copy(w, resp.Body); err != nil {
		return fmt.Errorf("log stream was cut off: %w", err)
	}
	return nil
}

// Wait polls until the job is finished.
func (c *Client) Wait(ctx context.Context, id int64) (job.Job, error) {
	for {
		j, err := c.Get(ctx, id)
		if err != nil || j.State.Terminal() {
			return j, err
		}
		select {
		case <-ctx.Done():
			return j, ctx.Err()
		case <-time.After(300 * time.Millisecond):
		}
	}
}

func (c *Client) Workers(ctx context.Context) ([]job.Worker, error) {
	var out struct{ Workers []job.Worker }
	err := c.callInto(ctx, "/v1/workers", &out)
	return out.Workers, err
}

// AddUser creates a user and returns their token, which is shown only once.
func (c *Client) AddUser(ctx context.Context, name string, weight int, admin bool) (string, error) {
	var out struct{ Token string }
	in := map[string]any{"name": name, "weight": weight, "admin": admin}
	err := c.call(ctx, "POST", "/v1/users", nil, in, &out)
	return out.Token, err
}
