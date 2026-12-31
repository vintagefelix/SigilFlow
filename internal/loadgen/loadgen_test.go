package loadgen

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

func TestNormalize(t *testing.T) {
	if _, err := (Config{QPS: 10, Duration: time.Second}).Normalize(); err == nil {
		t.Fatal("expected error for empty target")
	}
	if _, err := (Config{Target: "http://x", Duration: time.Second}).Normalize(); err == nil {
		t.Fatal("expected error for qps <= 0")
	}
	c, err := (Config{Target: "http://x", QPS: 100, Duration: time.Second}).Normalize()
	if err != nil {
		t.Fatal(err)
	}
	if c.Concurrency != 200 {
		t.Errorf("Concurrency = %d, want 200", c.Concurrency)
	}
	if c.Timeout != 30*time.Second {
		t.Errorf("Timeout = %s, want 30s", c.Timeout)
	}
	if c.Prefix != "" {
		t.Errorf("Prefix should stay empty for a pure datetime+random taskid, got %q", c.Prefix)
	}
	if c.Body == "" {
		t.Errorf("Body should be filled, got %q", c.Body)
	}
	if got := c.Total(); got != 100 {
		t.Errorf("Total = %d, want 100", got)
	}
	if _, err := (Config{Target: "http://x", QPS: 100, Duration: time.Millisecond}).Normalize(); err != nil {
		t.Fatal(err)
	}
}

func TestRunSendsAtTargetQPSWithUniqueTaskID(t *testing.T) {
	var mu sync.Mutex
	seen := make(map[string]int)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			t.Errorf("method = %s", r.Method)
		}
		mu.Lock()
		seen[r.Header.Get("taskid")]++
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	stats, err := Run(context.Background(), Config{
		Target:   srv.URL + "/ingest",
		QPS:      100,
		Duration: 200 * time.Millisecond,
		Prefix:   "t-case",
		Client:   srv.Client(),
	})
	if err != nil {
		t.Fatal(err)
	}
	if stats.Sent != 20 || stats.Succeeded != 20 || stats.Failed != 0 {
		t.Errorf("Sent/Succeeded/Failed = %d/%d/%d, want 20/20/0", stats.Sent, stats.Succeeded, stats.Failed)
	}
	if stats.Status[http.StatusOK] != 20 {
		t.Errorf("status 200 count = %d, want 20", stats.Status[http.StatusOK])
	}
	if stats.Elapsed < 150*time.Millisecond || stats.Elapsed > 2*time.Second {
		t.Errorf("elapsed = %s, expected roughly 200ms (pacing broken?)", stats.Elapsed)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(seen) != 20 {
		t.Errorf("unique taskid count = %d, want 20", len(seen))
	}
	for id, n := range seen {
		if n != 1 {
			t.Errorf("taskid %s sent %d times", id, n)
		}
	}
}

func TestRunCountsNon2xxAsFailure(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer srv.Close()

	stats, err := Run(context.Background(), Config{
		Target:   srv.URL,
		QPS:      50,
		Duration: 100 * time.Millisecond,
		Client:   srv.Client(),
	})
	if err != nil {
		t.Fatal(err)
	}
	if stats.Sent != 5 || stats.Failed != 5 || stats.Succeeded != 0 {
		t.Errorf("Sent/Failed/Succeeded = %d/%d/%d, want 5/5/0", stats.Sent, stats.Failed, stats.Succeeded)
	}
	if len(stats.Errors) == 0 {
		t.Error("expected at least one error sample")
	}
}

func TestRunBackpressureIsObservable(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		time.Sleep(40 * time.Millisecond)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	stats, err := Run(context.Background(), Config{
		Target:      srv.URL,
		QPS:         100,
		Duration:    100 * time.Millisecond,
		Concurrency: 1,
		Client:      srv.Client(),
	})
	if err != nil {
		t.Fatal(err)
	}
	if stats.Blocked == 0 {
		t.Error("Blocked should be > 0 when concurrency is 1 and downstream is slow")
	}
	if stats.ActualQPS >= float64(stats.TargetQPS) {
		t.Errorf("ActualQPS %.1f should be below target %d under backpressure", stats.ActualQPS, stats.TargetQPS)
	}
}

func TestRunRespectsContextCancellation(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	stats, err := Run(ctx, Config{
		Target:   srv.URL,
		QPS:      100,
		Duration: 2 * time.Second,
		Client:   srv.Client(),
	})
	if err != nil {
		t.Fatal(err)
	}
	if stats.Sent >= 200 {
		t.Errorf("Sent = %d, should be < 200 after cancellation", stats.Sent)
	}
}

func TestSummarize(t *testing.T) {
	if got := summarize(nil)["p50"]; got != "n/a" {
		t.Errorf("empty p50 = %s, want n/a", got)
	}
	got := summarize([]time.Duration{
		10 * time.Millisecond, 20 * time.Millisecond, 30 * time.Millisecond,
		40 * time.Millisecond, 50 * time.Millisecond,
	})
	if got["min"] != "10ms" || got["max"] != "50ms" || got["p50"] != "30ms" {
		t.Errorf("unexpected summary: %+v", got)
	}
}
