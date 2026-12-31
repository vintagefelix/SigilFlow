// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package demosvc

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	neturl "net/url"
	"os"
	"strings"
	"time"

	"github.com/vintagefelix/sigilflow/internal/configcenter"
)

// ResumeConfig is the per-service opt-in policy stored in each service's own
// Nacos config key. A service with enabled=false never pulls unfinished work.
type ResumeConfig struct {
	Enabled      bool   `json:"enabled"`
	Lookback     string `json:"lookback"`
	Interval     string `json:"interval"`
	MaxAttempts  int    `json:"max_attempts"`
	LeaseSeconds int    `json:"lease_seconds"`
}

func defaultResumeConfig() ResumeConfig {
	return ResumeConfig{
		Enabled:      false,
		Lookback:     "24h",
		Interval:     "5s",
		MaxAttempts:  3,
		LeaseSeconds: 60,
	}
}

func parseResumeConfig(e *configcenter.Entry) ResumeConfig {
	cfg := defaultResumeConfig()
	if e == nil || len(e.Data) == 0 || e.Deleted {
		return cfg
	}
	var raw struct {
		Resume *ResumeConfig `json:"resume"`
	}
	if err := json.Unmarshal(e.Data, &raw); err != nil || raw.Resume == nil {
		return cfg
	}
	merged := *raw.Resume
	if merged.Lookback == "" {
		merged.Lookback = cfg.Lookback
	}
	if merged.Interval == "" {
		merged.Interval = cfg.Interval
	}
	if merged.MaxAttempts <= 0 {
		merged.MaxAttempts = cfg.MaxAttempts
	}
	if merged.LeaseSeconds <= 0 {
		merged.LeaseSeconds = cfg.LeaseSeconds
	}
	return merged
}

type pendingResponse struct {
	Count int           `json:"count"`
	Tasks []pendingTask `json:"tasks"`
}

type pendingTask struct {
	TaskID       string            `json:"taskid"`
	SpanID       string            `json:"spanid"`
	ParentSpanID string            `json:"parent_spanid"`
	Tag          string            `json:"tag"`
	TargetPath   string            `json:"target_path"`
	Method       string            `json:"method"`
	Headers      map[string]string `json:"headers"`
	Body         string            `json:"body"`
	Attempts     int               `json:"attempts"`
	Status       string            `json:"status"`
}

func (s *Service) resumeWorker() string {
	host, err := os.Hostname()
	if err != nil {
		host = "worker"
	}
	return s.serviceName + "/" + host
}

// resumeLoop polls the durable work log for this service's unfinished calls.
func (s *Service) resumeLoop(ctx context.Context) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	last := time.Time{}
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			cfg, _ := s.resumeCfg.Load().(ResumeConfig)
			if !cfg.Enabled {
				continue
			}
			interval, err := time.ParseDuration(cfg.Interval)
			if err != nil || interval <= 0 {
				interval = 5 * time.Second
			}
			if time.Since(last) < interval {
				continue
			}
			last = time.Now()
			s.resumeOnce(ctx, cfg)
		}
	}
}

func (s *Service) resumeOnce(ctx context.Context, cfg ResumeConfig) {
	endpoint := strings.TrimRight(s.engineURL, "/") + "/api/v1/pending-tasks?service=" +
		neturl.QueryEscape(s.serviceName) + "&from=" + neturl.QueryEscape(cfg.Lookback) + "&limit=20"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		s.log.Printf("resume: build request failed: %v", err)
		return
	}
	resp, err := (&http.Client{Timeout: 8 * time.Second}).Do(req)
	if err != nil {
		s.log.Printf("resume: query failed: %v", err)
		return
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return
	}
	var out pendingResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		s.log.Printf("resume: decode failed: %v", err)
		return
	}
	for _, t := range out.Tasks {
		if ctx.Err() != nil {
			return
		}
		if t.Attempts >= cfg.MaxAttempts {
			s.log.Printf("resume: skip exhausted taskid=%s spanid=%s attempts=%d", t.TaskID, t.SpanID, t.Attempts)
			continue
		}
		s.resumeTask(ctx, cfg, t)
	}
}

func (s *Service) resumeTask(ctx context.Context, cfg ResumeConfig, t pendingTask) {
	worker := s.resumeWorker()
	if !s.postJSON(ctx, "/api/v1/pending-tasks/claim", map[string]any{
		"taskid": t.TaskID, "spanid": t.SpanID, "worker": worker,
		"lease_seconds": cfg.LeaseSeconds,
	}) {
		return // already claimed by another replica
	}
	status, httpStatus, lastErr := "completed", "200", ""
	path := t.TargetPath
	if path == "" {
		path = "/output/" + t.Tag
	}
	method := t.Method
	if method == "" {
		method = http.MethodPost
	}
	target := strings.TrimRight(s.selfAddr, "/") + path
	replayReq, err := http.NewRequestWithContext(ctx, method, target, bytes.NewReader([]byte(t.Body)))
	if err != nil {
		status, httpStatus, lastErr = "failed", "400", err.Error()
	} else {
		for k, v := range t.Headers {
			if skipReplayHeader(k) {
				continue
			}
			replayReq.Header.Set(k, v)
		}
		replayResp, err := (&http.Client{Timeout: 40 * time.Second}).Do(replayReq)
		if err != nil {
			status, httpStatus, lastErr = "failed", "503", err.Error()
		} else {
			_, _ = io.Copy(io.Discard, io.LimitReader(replayResp.Body, 1<<20))
			replayResp.Body.Close()
			httpStatus = fmt.Sprintf("%d", replayResp.StatusCode)
			if replayResp.StatusCode < 200 || replayResp.StatusCode >= 300 {
				status = "failed"
				lastErr = "replay returned " + replayResp.Status
			}
		}
	}
	s.postJSON(ctx, "/api/v1/pending-tasks/complete", map[string]any{
		"taskid": t.TaskID, "spanid": t.SpanID, "worker": worker,
		"status": status, "http_status": httpStatus, "last_error": lastErr,
	})
	s.log.Printf("resume: taskid=%s spanid=%s tag=%s status=%s http=%s %s",
		t.TaskID, t.SpanID, t.Tag, status, httpStatus, lastErr)
}

func skipReplayHeader(k string) bool {
	if strings.HasPrefix(k, ":") {
		return true
	}
	switch strings.ToLower(k) {
	case "content-length", "host", "connection", "accept-encoding", "transfer-encoding", "x-forwarded-for", "x-forwarded-proto":
		return true
	}
	return false
}

// postJSON returns true only on 2xx, so a contested claim is silently skipped.
func (s *Service) postJSON(ctx context.Context, path string, body any) bool {
	b, err := json.Marshal(body)
	if err != nil {
		return false
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(s.engineURL, "/")+path, bytes.NewReader(b))
	if err != nil {
		return false
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := (&http.Client{Timeout: 8 * time.Second}).Do(req)
	if err != nil {
		s.log.Printf("resume: post %s failed: %v", path, err)
		return false
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	return resp.StatusCode >= 200 && resp.StatusCode < 300
}
