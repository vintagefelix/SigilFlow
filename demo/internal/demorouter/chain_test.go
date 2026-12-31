// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package demorouter

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/vintagefelix/sigilflow/demo/internal/demosvc"
	"github.com/vintagefelix/sigilflow/internal/flowclient"
)

type recordedCall struct {
	Tag          string
	TaskID       string
	SpanID       string
	ParentSpanID string
	Body         string
}

// TestLinearTagChains starts the demo services plus the local router and
// verifies the Info Process chain end to end:
//
//	info -> infoInfo -> fusion-suggestion -> decision -+-> fusion-info (online)
//	                                                             +-> fusion-info (distribution)
//
// The last hop fans out: two calls share one tag and are separated by the
// x-fanout header condition. It checks that taskid stays constant, the four
// linear hops chain parent-spanid to the previous spanid, both fan-out calls
// share the parent span of the decision hop, and the semantic payload
// progresses through candidateInfo -> decision -> fusionInfo.
func TestLinearTagChains(t *testing.T) {
	t.Setenv("CONFIG_CENTER_URL", "")
	var mu sync.Mutex
	var calls []recordedCall

	var holder struct {
		sync.RWMutex
		handler http.Handler
	}
	routerSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(io.LimitReader(r.Body, 1<<20))
		const prefix = "/output/"
		if len(r.URL.Path) > len(prefix) {
			tag := strings.SplitN(r.URL.Path[len(prefix):], "/", 2)[0]
			mu.Lock()
			calls = append(calls, recordedCall{
				Tag:          tag,
				TaskID:       r.Header.Get(flowclient.HeaderTaskID),
				SpanID:       r.Header.Get(flowclient.HeaderSpanID),
				ParentSpanID: r.Header.Get(flowclient.HeaderParentSpanID),
				Body:         string(body),
			})
			mu.Unlock()
		}
		// Replay the body for the downstream service.
		r.Body = io.NopCloser(bytes.NewReader(body))
		r.ContentLength = int64(len(body))

		holder.RLock()
		h := holder.handler
		holder.RUnlock()
		if h == nil {
			http.Error(w, "router not ready", http.StatusServiceUnavailable)
			return
		}
		h.ServeHTTP(w, r)
	}))
	defer routerSrv.Close()

	newSvc := func(name, configKey string, newRole func(demosvc.Config) (*demosvc.Service, error), display string) *demosvc.Service {
		t.Helper()
		svc, err := newRole(demosvc.Config{ConfigKey: configKey, ProxyEndpoint: routerSrv.URL, Name: display, AutoAssess: true})
		if err != nil {
			t.Fatalf("New%s: %v", name, err)
		}
		return svc
	}

	listen := httptest.NewServer(newSvc("Listen", "listen", demosvc.NewListen, "Ingestion").Handler())
	defer listen.Close()
	algorithm := httptest.NewServer(newSvc("Info", "info", demosvc.NewAlgorithm, "Info Algorithm").Handler())
	defer algorithm.Close()
	fusion := httptest.NewServer(newSvc("Fusion", "fusion", demosvc.NewFusion, "Fusion").Handler())
	defer fusion.Close()
	info := httptest.NewServer(newSvc("Info", "info-assessment", demosvc.NewBranch, "Info Assessment").Handler())
	defer info.Close()
	distribution := httptest.NewServer(newSvc("Distribution", "branch", demosvc.NewBranch, "Distribution").Handler())
	defer distribution.Close()

	routeConfig := fmt.Sprintf(`[
  {"tag":"info","enabled":true,"targets":[{"service":%q,"port":%d,"weight":100,"rewrite":"/processInfo"}]},
  {"tag":"infoInfo","enabled":true,"targets":[{"service":%q,"port":%d,"weight":100,"rewrite":"/processInfo"}]},
  {"tag":"fusion-suggestion","enabled":true,"targets":[{"service":%q,"port":%d,"weight":100,"rewrite":"/assessSuggestion"}]},
  {"tag":"decision","enabled":true,"targets":[{"service":%q,"port":%d,"weight":100,"rewrite":"/fuseDecision"}]},
  {"tag":"fusion-info","enabled":true,"targets":[{"service":%q,"port":%d,"weight":100,"rewrite":"/publishInfo","match":[{"source":"header","name":"x-fanout","op":"eq","value":"assessment"}]},{"service":%q,"port":%d,"weight":100,"rewrite":"/distributeInfo","match":[{"source":"header","name":"x-fanout","op":"eq","value":"distribution"}]}]}
]`,
		hostPort(t, algorithm.URL), port(t, algorithm.URL),
		hostPort(t, fusion.URL), port(t, fusion.URL),
		hostPort(t, info.URL), port(t, info.URL),
		hostPort(t, fusion.URL), port(t, fusion.URL),
		hostPort(t, info.URL), port(t, info.URL),
		hostPort(t, distribution.URL), port(t, distribution.URL),
	)
	routesPath := filepath.Join(t.TempDir(), "routes.json")
	if err := os.WriteFile(routesPath, []byte(routeConfig), 0o600); err != nil {
		t.Fatal(err)
	}
	router, err := NewRouter(routesPath)
	if err != nil {
		t.Fatal(err)
	}
	holder.Lock()
	holder.handler = router.Handler()
	holder.Unlock()

	for _, tc := range []struct {
		flow     string
		ingest   string
		wantTags []string
	}{
		{
			flow:     "info",
			ingest:   `{"source":"sensor-1"}`,
			wantTags: []string{"info", "infoInfo", "fusion-suggestion", "decision", "fusion-info", "fusion-info"},
		},
	} {
		t.Run(tc.flow, func(t *testing.T) {
			mu.Lock()
			calls = nil
			mu.Unlock()

			resp, err := http.Post(listen.URL+"/ingest", "application/json", bytes.NewBufferString(tc.ingest))
			if err != nil {
				t.Fatalf("ingest: %v", err)
			}
			body, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("ingest status %d: %s", resp.StatusCode, body)
			}
			var started struct {
				Emitted map[string]string `json:"emitted"`
			}
			if err := json.Unmarshal(body, &started); err != nil {
				t.Fatalf("decode ingest response: %v", err)
			}
			taskID := started.Emitted["taskid"]
			if taskID == "" {
				t.Fatal("no taskid emitted")
			}

			mu.Lock()
			defer mu.Unlock()
			if len(calls) != len(tc.wantTags) {
				t.Fatalf("got %d calls, want %d: %+v", len(calls), len(tc.wantTags), calls)
			}
			// The first four calls are the synchronous linear chain.
			for i := 0; i < 4; i++ {
				c := calls[i]
				if c.Tag != tc.wantTags[i] {
					t.Errorf("call[%d] tag = %q, want %q", i, c.Tag, tc.wantTags[i])
				}
				if c.TaskID != taskID {
					t.Errorf("call[%d] taskid = %q, want %q", i, c.TaskID, taskID)
				}
				if c.SpanID == "" {
					t.Errorf("call[%d] missing spanid", i)
				}
				if i > 0 {
					if c.ParentSpanID != calls[i-1].SpanID {
						t.Errorf("call[%d] parent-spanid = %q, want previous spanid %q",
							i, c.ParentSpanID, calls[i-1].SpanID)
					}
					if c.SpanID == calls[i-1].SpanID {
						t.Errorf("call[%d] spanid reused: %q", i, c.SpanID)
					}
				}
			}

			// The last two calls are the parallel fan-out: same tag, distinct
			// spans, both parented by the decision hop, one per x-fanout value.
			targets := map[string]bool{}
			for i := 4; i < len(calls); i++ {
				c := calls[i]
				if c.Tag != tc.wantTags[4] {
					t.Errorf("fan-out call[%d] tag = %q, want %q", i, c.Tag, tc.wantTags[4])
				}
				if c.TaskID != taskID {
					t.Errorf("fan-out call[%d] taskid = %q, want %q", i, c.TaskID, taskID)
				}
				if c.SpanID == "" {
					t.Errorf("fan-out call[%d] missing spanid", i)
				}
				if c.ParentSpanID != calls[3].SpanID {
					t.Errorf("fan-out call[%d] parent-spanid = %q, want decision span %q",
						i, c.ParentSpanID, calls[3].SpanID)
				}
				var payload map[string]any
				if err := json.Unmarshal([]byte(c.Body), &payload); err != nil {
					t.Fatalf("decode fan-out call[%d] body: %v", i, err)
				}
				if payload["stage"] != "fusionInfo" {
					t.Errorf("fan-out call[%d] stage = %v, want fusionInfo", i, payload["stage"])
				}
				if payload["flow"] != tc.flow {
					t.Errorf("fan-out call[%d] flow = %v, want %q", i, payload["flow"], tc.flow)
				}
				if target, ok := payload["fanout_target"].(string); ok {
					targets[target] = true
				}
			}
			if !targets["assessment"] || !targets["distribution"] {
				t.Errorf("fan-out targets = %+v, want assessment + distribution", targets)
			}
			if calls[4].SpanID == calls[5].SpanID {
				t.Errorf("fan-out calls reused spanid %q", calls[4].SpanID)
			}

			// The semantic loop must be visible in the linear request bodies.
			stages := []string{"candidateInfo", "decision"}
			for i, stage := range stages {
				var payload map[string]any
				if err := json.Unmarshal([]byte(calls[i+2].Body), &payload); err != nil {
					t.Fatalf("decode call[%d] body: %v", i+2, err)
				}
				if payload["stage"] != stage {
					t.Errorf("call[%d] stage = %v, want %q", i+2, payload["stage"], stage)
				}
				if payload["flow"] != tc.flow {
					t.Errorf("call[%d] flow = %v, want %q", i+2, payload["flow"], tc.flow)
				}
			}
		})
	}
}

func hostPort(t *testing.T, rawURL string) string {
	t.Helper()
	u, err := url.Parse(rawURL)
	if err != nil {
		t.Fatal(err)
	}
	return u.Hostname()
}

func port(t *testing.T, rawURL string) int {
	t.Helper()
	u, err := url.Parse(rawURL)
	if err != nil {
		t.Fatal(err)
	}
	p, err := strconv.Atoi(u.Port())
	if err != nil {
		t.Fatal(err)
	}
	return p
}
