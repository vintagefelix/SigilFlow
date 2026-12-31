// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
// Package loadgen provides a precisely rate-controlled load injector for the flow entry point.
//
// It only sends POST requests to the flow entry (such as listen's /ingest) at a target QPS,
// generates a unique taskid for each request, and records success rate, status-code distribution and latency percentiles.
// It does not take part in orchestration and does not read MQ -- to verify a flow completed, check the engine's UI/API.
package loadgen

import (
	"context"
	"fmt"
	"io"
	"math"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/vintagefelix/sigilflow/internal/flowclient"
)

// Config holds the parameters of one load test.
type Config struct {
	Target      string        // full URL, for example http://127.0.0.1:18081/ingest
	QPS         int           // target requests per second
	Duration    time.Duration // how long to run
	Concurrency int           // max in-flight requests; <=0 auto-selects max(2*QPS,16), capped at 512
	Timeout     time.Duration // per-request timeout; <=0 uses 30s
	Prefix      string        // optional taskid prefix; empty means a pure datetime+random taskid
	Body        string        // request body; when empty, use the default JSON
	Headers     http.Header   // extra headers (cannot override taskid, which is forcibly rewritten)
	Client      *http.Client  // optional, for test injection
}

const defaultBody = `{"source":"loadgen","priority":"normal","mock":{"scenario":"order-create","amount":128.5,"currency":"CNY","region":"cn-east-1","items":[{"sku":"SKU-1001","qty":1},{"sku":"SKU-1002","qty":2}]}}`

// Stats holds the results of one load test.
type Stats struct {
	Sent       int64             `json:"sent"`
	Succeeded  int64             `json:"succeeded"`
	Failed     int64             `json:"failed"`
	Blocked    int64             `json:"blocked"` // number of times injection waited due to the concurrency limit
	Status     map[int]int64     `json:"status"`
	Errors     []string          `json:"errors,omitempty"`
	Latencies  []time.Duration   `json:"-"`
	StartedAt  time.Time         `json:"started_at"`
	Elapsed    time.Duration     `json:"-"`
	ElapsedMS  float64           `json:"elapsed_ms"`
	TargetQPS  int               `json:"target_qps"`
	ActualQPS  float64           `json:"actual_qps"`
	Percentile map[string]string `json:"latency"`
}

// Normalize fills in defaults and validates parameters.
func (c Config) Normalize() (Config, error) {
	c.Target = strings.TrimSpace(c.Target)
	if c.Target == "" {
		return c, fmt.Errorf("loadgen: target is required")
	}
	if c.QPS <= 0 {
		return c, fmt.Errorf("loadgen: qps must be > 0")
	}
	if c.Duration <= 0 {
		return c, fmt.Errorf("loadgen: duration must be > 0")
	}
	if c.Concurrency <= 0 {
		c.Concurrency = c.QPS * 2
		if c.Concurrency < 16 {
			c.Concurrency = 16
		}
		if c.Concurrency > 512 {
			c.Concurrency = 512
		}
	}
	if c.Timeout <= 0 {
		c.Timeout = 30 * time.Second
	}
	if c.Body == "" {
		c.Body = defaultBody
	}
	return c, nil
}

// Interval returns the planned gap between two adjacent requests.
func (c Config) Interval() time.Duration {
	return time.Second / time.Duration(c.QPS)
}

// Total returns the total number of requests planned for this load test.
func (c Config) Total() int {
	return int(c.Duration / c.Interval())
}

func newClient(cfg Config) *http.Client {
	if cfg.Client != nil {
		return cfg.Client
	}
	return &http.Client{
		Timeout: cfg.Timeout,
		Transport: &http.Transport{
			MaxIdleConns:        cfg.Concurrency * 2,
			MaxIdleConnsPerHost: cfg.Concurrency * 2,
			MaxConnsPerHost:     cfg.Concurrency,
		},
	}
}

// Run sends requests on a planned schedule and aggregates the results.
//
// The send pace is computed as "the i-th request should be sent at start + i*interval", rather than
// accumulated with a Ticker, avoiding drift at high QPS. The concurrency limit uses a semaphore; when
// in-flight requests saturate it the injector waits (counted as Blocked) and actual QPS drops -- this is
// exactly the observable signal of backpressure in the synchronous chain.
func Run(ctx context.Context, raw Config) (Stats, error) {
	cfg, err := raw.Normalize()
	if err != nil {
		return Stats{}, err
	}
	interval := cfg.Interval()
	total := cfg.Total()
	if total <= 0 {
		return Stats{}, fmt.Errorf("loadgen: duration %s is shorter than one interval %s", cfg.Duration, interval)
	}

	client := newClient(cfg)
	sem := make(chan struct{}, cfg.Concurrency)
	stats := Stats{
		Status:    make(map[int]int64),
		StartedAt: time.Now(),
		TargetQPS: cfg.QPS,
	}
	var mu sync.Mutex
	var wg sync.WaitGroup

	// recordErrorLocked requires the caller to already hold mu, avoiding a self-deadlock from re-locking inside the lock.
	recordErrorLocked := func(msg string) {
		if len(stats.Errors) < 5 {
			stats.Errors = append(stats.Errors, msg)
		}
	}

	start := time.Now()
Loop:
	for i := 0; i < total; i++ {
		planned := start.Add(time.Duration(i) * interval)
		if d := time.Until(planned); d > 0 {
			select {
			case <-time.After(d):
			case <-ctx.Done():
				break Loop
			}
		}

		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
			break Loop
		default:
			mu.Lock()
			stats.Blocked++
			mu.Unlock()
			select {
			case sem <- struct{}{}:
			case <-ctx.Done():
				break Loop
			}
		}

		wg.Add(1)
		go func(seq int) {
			defer wg.Done()
			defer func() { <-sem }()

			taskID := flowclient.NewTaskID()
			if cfg.Prefix != "" {
				taskID = cfg.Prefix + "-" + taskID
			}
			req, err := http.NewRequest(http.MethodPost, cfg.Target, strings.NewReader(cfg.Body))
			if err != nil {
				mu.Lock()
				stats.Sent++
				stats.Failed++
				recordErrorLocked(fmt.Sprintf("new request %s: %v", taskID, err))
				mu.Unlock()
				return
			}
			for k, values := range cfg.Headers {
				for _, v := range values {
					req.Header.Add(k, v)
				}
			}
			req.Header.Set("Content-Type", "application/json")
			// The entry uses taskid as the unique flow identifier; spanid is not sent, letting listen generate the root span.
			req.Header.Set("taskid", taskID)

			t0 := time.Now()
			resp, err := client.Do(req)
			latency := time.Since(t0)
			if err != nil {
				mu.Lock()
				stats.Sent++
				stats.Failed++
				stats.Latencies = append(stats.Latencies, latency)
				recordErrorLocked(fmt.Sprintf("%s: %v", taskID, err))
				mu.Unlock()
				return
			}
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()

			mu.Lock()
			stats.Sent++
			stats.Status[resp.StatusCode]++
			stats.Latencies = append(stats.Latencies, latency)
			if resp.StatusCode >= 200 && resp.StatusCode < 300 {
				stats.Succeeded++
			} else {
				stats.Failed++
				recordErrorLocked(fmt.Sprintf("%s: HTTP %d", taskID, resp.StatusCode))
			}
			mu.Unlock()
		}(i)
	}

	// N requests span only (N-1) intervals; finishing right after the last request would
	// overestimate the actual QPS for short runs. Here we wait until the full window ends (cancellable by ctx);
	// if the downstream is slow, in-flight requests also make Elapsed exceed the window, which is the backpressure signal.
	if wait := time.Until(start.Add(cfg.Duration)); wait > 0 {
		select {
		case <-time.After(wait):
		case <-ctx.Done():
		}
	}

	wg.Wait()
	stats.Elapsed = time.Since(start)
	stats.ElapsedMS = float64(stats.Elapsed) / float64(time.Millisecond)
	if stats.Elapsed > 0 {
		stats.ActualQPS = float64(stats.Sent) / stats.Elapsed.Seconds()
	}
	stats.Percentile = summarize(stats.Latencies)
	return stats, nil
}

func summarize(in []time.Duration) map[string]string {
	out := map[string]string{
		"p50": "n/a", "p95": "n/a", "p99": "n/a", "min": "n/a", "max": "n/a",
	}
	if len(in) == 0 {
		return out
	}
	sorted := append([]time.Duration(nil), in...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	pick := func(p float64) time.Duration {
		idx := int(math.Ceil(p/100*float64(len(sorted)))) - 1
		if idx < 0 {
			idx = 0
		}
		if idx >= len(sorted) {
			idx = len(sorted) - 1
		}
		return sorted[idx]
	}
	out["min"] = sorted[0].String()
	out["max"] = sorted[len(sorted)-1].String()
	out["p50"] = pick(50).String()
	out["p95"] = pick(95).String()
	out["p99"] = pick(99).String()
	return out
}

// WriteReport writes a human-readable report.
func WriteReport(w io.Writer, s Stats) {
	fmt.Fprintf(w, "Target QPS      : %d\n", s.TargetQPS)
	fmt.Fprintf(w, "Actual QPS      : %.1f\n", s.ActualQPS)
	fmt.Fprintf(w, "Duration          : %s\n", s.Elapsed.Round(time.Millisecond))
	fmt.Fprintf(w, "Sent / Succeeded / Failed : %d / %d / %d\n", s.Sent, s.Succeeded, s.Failed)
	fmt.Fprintf(w, "Concurrency waits  : %d  (non-zero means the injector was blocked by in-flight requests; the synchronous chain has backpressure)\n", s.Blocked)
	if s.Sent > 0 {
		fmt.Fprintf(w, "Success rate        : %.2f%%\n", float64(s.Succeeded)/float64(s.Sent)*100)
	}
	if len(s.Status) > 0 {
		fmt.Fprintf(w, "Status code distribution    : ")
		codes := make([]int, 0, len(s.Status))
		for c := range s.Status {
			codes = append(codes, c)
		}
		sort.Ints(codes)
		for i, c := range codes {
			if i > 0 {
				fmt.Fprintf(w, ", ")
			}
			fmt.Fprintf(w, "%d=%d", c, s.Status[c])
		}
		fmt.Fprintln(w)
	}
	fmt.Fprintf(w, "Latency          : min=%s p50=%s p95=%s p99=%s max=%s\n",
		s.Percentile["min"], s.Percentile["p50"], s.Percentile["p95"],
		s.Percentile["p99"], s.Percentile["max"])
	for _, e := range s.Errors {
		fmt.Fprintf(w, "Error samples      : %s\n", e)
	}
}
