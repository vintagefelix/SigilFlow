// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package engine

import (
	"context"
	"crypto/subtle"
	_ "embed"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/vintagefelix/sigilflow/internal/configcenter"
	"github.com/vintagefelix/sigilflow/internal/flowagent"
	"github.com/vintagefelix/sigilflow/internal/pgstore"
	"github.com/vintagefelix/sigilflow/internal/tagpolicy"
)

//go:embed ui/index.html
var uiHTML string

//go:embed ui/config.html
var configUIHTML string

//go:embed ui/design.html
var designUIHTML string

//go:embed ui/registry.html
var registryUIHTML string

//go:embed ui/resume.html
var resumeUIHTML string

//go:embed ui/launch.html
var launchUIHTML string

//go:embed ui/service.html
var serviceUIHTML string

//go:embed ui/ops.html
var opsUIHTML string

//go:embed ui/common.css
var commonCSS string

//go:embed ui/common.js
var commonJS string

// HTTPServer exposes the read model, all embedded UIs, and a same-origin
// proxy to the config center so the management pages need no CORS setup.
// callRowStore exposes the durable call log needed to rebuild a flow that was
// recreated from a merge fact after the Kafka read model was lost.
type callRowStore interface {
	AllTaskIDs(context.Context, int) ([]string, error)
	TaskIDsSince(context.Context, time.Time, string, int) ([]pgstore.TaskIDMark, error)
	ByTask(context.Context, string, int) ([]*pgstore.Row, error)
}

type HTTPServer struct {
	store         *Store
	configAPI     http.Handler
	nacosAPI      *configcenter.NacosAPI
	replay        ReplayConfig
	pg            *pgstore.Store
	merges        mergeStore
	calls         callRowStore
	compensations compensationStore
	nodeRetry     *NodeRetryManager
	catalogClient *configcenter.Client
	workflow      *WorkflowEngine
	apiToken      string
	tenantTokens  map[string]string
	tenantHeader  string
	requireTenant bool
	tlsCertFile     string
	tlsKeyFile      string
	startedAt       time.Time
	healthChecks    []HealthCheck
	shuttingDown    atomic.Bool
	shutdownDelay   time.Duration
	shutdownTimeout time.Duration
	drainCh         chan struct{}
	drainOnce       sync.Once

	// Incremental read-model sync cursors (merge_api.go): guarded by mergeMu.
	mergeMu  sync.Mutex
	mergeCur mergeCursor
	taskCur  mergeCursor
}

// SecurityOptions configures optional API authentication, tenant isolation
// and TLS. Empty values keep the demo's open, plain-HTTP behavior.
type SecurityOptions struct {
	APIToken      string
	TenantTokens  map[string]string
	TenantHeader  string
	RequireTenant bool
	TLSCertFile   string
	TLSKeyFile    string
}

// HealthCheck is a named dependency probe evaluated by /readyz.
// Checks must respect the context deadline and should be cheap enough to run
// on every Kubernetes readiness probe.
type HealthCheck struct {
	Name  string
	Check func(context.Context) error
}

// WithHealthChecks registers dependency checks for /readyz.
func (s *HTTPServer) WithHealthChecks(checks ...HealthCheck) *HTTPServer {
	s.healthChecks = append(s.healthChecks, checks...)
	return s
}

// WithShutdownPolicy configures the pre-drain endpoint propagation delay and
// the maximum time to wait for in-flight HTTP requests on SIGTERM.
func (s *HTTPServer) WithShutdownPolicy(delay, timeout time.Duration) *HTTPServer {
	if delay >= 0 {
		s.shutdownDelay = delay
	}
	if timeout > 0 {
		s.shutdownTimeout = timeout
	}
	return s
}

// ShuttingDown reports whether the server is draining for shutdown.
// /readyz uses it to fail readiness immediately while HTTP requests continue.
func (s *HTTPServer) ShuttingDown() bool { return s.shuttingDown.Load() }

func (s *HTTPServer) beginDrain() {
	s.shuttingDown.Store(true)
	if s.drainCh != nil {
		s.drainOnce.Do(func() { close(s.drainCh) })
	}
}

// WithSecurity applies optional token auth, tenant scoping and TLS material.
func (s *HTTPServer) WithSecurity(opt SecurityOptions) *HTTPServer {
	s.apiToken = strings.TrimSpace(opt.APIToken)
	s.tenantTokens = opt.TenantTokens
	s.tenantHeader = strings.TrimSpace(opt.TenantHeader)
	if s.tenantHeader == "" {
		s.tenantHeader = "X-SigilFlow-Tenant"
	}
	s.requireTenant = opt.RequireTenant
	s.tlsCertFile = strings.TrimSpace(opt.TLSCertFile)
	s.tlsKeyFile = strings.TrimSpace(opt.TLSKeyFile)
	return s
}

func (s *HTTPServer) tenantFromRequest(r *http.Request) string {
	if s == nil || r == nil {
		return ""
	}
	header := s.tenantHeader
	if header == "" {
		header = "X-SigilFlow-Tenant"
	}
	return strings.TrimSpace(r.Header.Get(header))
}

// NewHTTPServer keeps the one-argument form for callers that do not need the
// config page's backend. configCenterURL is the base URL of configserver.
func NewHTTPServer(store *Store, configCenterURL ...string) *HTTPServer {
	s := &HTTPServer{
		store:           store,
		replay:          DefaultReplayConfig(),
		shutdownDelay:   2 * time.Second,
		shutdownTimeout: 15 * time.Second,
		drainCh:         make(chan struct{}),
	}
	if len(configCenterURL) > 0 {
		raw := strings.TrimSpace(configCenterURL[0])
		if raw != "" {
			if strings.EqualFold(strings.TrimSpace(os.Getenv("CONFIG_CENTER_BACKEND")), "nacos") {
				api := configcenter.NewNacosAPI(raw, os.Getenv("NACOS_GROUP"), os.Getenv("NACOS_TENANT"))
				s.nacosAPI = api
				s.configAPI = s.withReleaseRecording(api.Handler())
				log.Printf("config center API using Nacos backend at %s", raw)
			} else if target, err := url.Parse(raw); err == nil && target.Scheme != "" && target.Host != "" {
				proxy := httputil.NewSingleHostReverseProxy(target)
				proxy.ErrorHandler = func(w http.ResponseWriter, _ *http.Request, err error) {
					log.Printf("config center proxy error: %v", err)
					writeJSON(w, http.StatusBadGateway, map[string]string{
						"error": "config center unreachable: " + err.Error(),
					})
				}
				s.configAPI = s.withReleaseRecording(proxy)
			} else {
				log.Printf("invalid config center URL %q; config page will be read-only", raw)
			}
		}
	}
	return s
}

// WithCatalogClient shares the watched catalog entry with the per-service
// page/proxy. The client is owned and watched by main, just like the retry
// clients.
func (s *HTTPServer) WithCatalogClient(c *configcenter.Client) *HTTPServer {
	s.catalogClient = c
	return s
}

// WithWorkflow attaches the central flowchart-driven workflow engine that
// records every hop into the authoritative history and answers workflow
// query/signal/cancel requests.
func (s *HTTPServer) WithWorkflow(w *WorkflowEngine) *HTTPServer {
	s.workflow = w
	return s
}

// WorkflowEngine exposes the central engine to the Kafka consumer hook.
func (s *HTTPServer) WorkflowEngine() *WorkflowEngine { return s.workflow }

func (s *HTTPServer) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /", s.ui)
	mux.HandleFunc("GET /config", s.configUI)
	mux.HandleFunc("GET /design", s.designUI)
	mux.HandleFunc("GET /registry", s.registryUI)
	mux.HandleFunc("GET /ops", s.opsUI)
	// Aliases: keep relative links working between the HTML files when they are opened statically.
	mux.HandleFunc("GET /index.html", s.ui)
	mux.HandleFunc("GET /config.html", s.configUI)
	mux.HandleFunc("GET /design.html", s.designUI)
	mux.HandleFunc("GET /registry.html", s.registryUI)
	mux.HandleFunc("GET /ops.html", s.opsUI)
	mux.HandleFunc("GET /common.css", s.commonCSSHandler)
	mux.HandleFunc("GET /common.js", s.commonJSHandler)
	mux.HandleFunc("GET /healthz", s.livez)
	mux.HandleFunc("GET /livez", s.livez)
	mux.HandleFunc("GET /readyz", s.readyz)
	mux.HandleFunc("GET /api/v1/flows", s.listFlows)
	mux.HandleFunc("GET /api/v1/flows/{taskid}", s.getFlow)
	mux.HandleFunc("POST /api/v1/flows/merge", s.recordMerge)
	mux.HandleFunc("POST /api/v1/flows/{taskid}/replay", s.replayFlow)
	mux.HandleFunc("POST /api/v1/flows/{taskid}/cancel", s.cancelFlow)
	mux.HandleFunc("GET /api/v1/merges", s.listMerges)
	mux.HandleFunc("GET /api/v1/merges/{merge_id}", s.getMerge)
	mux.HandleFunc("GET /api/v1/replay/config", s.replayConfig)
	mux.HandleFunc("GET /api/v1/node-modes", s.nodeModesConfig)
	mux.HandleFunc("GET /api/v1/node-retries", s.nodeRetryStatus)
	mux.HandleFunc("GET /api/v1/stats", s.stats)
	mux.HandleFunc("GET /api/v1/transactions", s.listTransactions)
	mux.HandleFunc("GET /api/v1/transactions/{id}", s.getTransaction)
	mux.HandleFunc("GET /api/v1/workflows", s.listWorkflows)
	mux.HandleFunc("GET /api/v1/workflows/{id}", s.getWorkflow)
	mux.HandleFunc("GET /api/v1/workflows/{id}/history", s.getWorkflowHistory)
	mux.HandleFunc("GET /api/v1/workflows/{id}/activities", s.getWorkflowActivities)
	mux.HandleFunc("POST /api/v1/workflows/{id}/signal", s.signalWorkflow)
	mux.HandleFunc("POST /api/v1/workflows/{id}/cancel", s.cancelWorkflow)
	mux.HandleFunc("GET /api/v1/pipeline", s.pipeline)
	mux.HandleFunc("GET /api/v1/stream", s.stream)
	mux.HandleFunc("POST /api/v1/flow/complete", s.completeFlow)
	mux.HandleFunc("POST /api/v1/trace-events", s.ingestTraceEvent)
	mux.HandleFunc("GET /api/v1/pending-tasks", s.listPendingTasks)
	mux.HandleFunc("POST /api/v1/pending-tasks/claim", s.claimPendingTask)
	mux.HandleFunc("POST /api/v1/pending-tasks/complete", s.completePendingTask)
	mux.HandleFunc("GET /api/v1/pg/rows", s.pgRows)
	mux.HandleFunc("GET /api/v1/pg/stats", s.pgStats)
	mux.HandleFunc("GET /resume", s.resumeUI)
	mux.HandleFunc("GET /resume.html", s.resumeUI)
	mux.HandleFunc("GET /launch", s.launchUI)
	mux.HandleFunc("GET /launch.html", s.launchUI)
	mux.HandleFunc("POST /api/v1/demo/launch", s.launchTasks)
	mux.HandleFunc("POST /api/v1/demo/launch/stream", s.launchTasksStream)
	mux.HandleFunc("GET /api/v1/demo/stop-tags", s.stopTagOptions)
	mux.HandleFunc("POST /api/v1/demo/clear", s.clearAllTasks)
	mux.HandleFunc("POST /api/v1/demo/delete-tasks", s.deleteTasks)
	mux.HandleFunc("POST /api/v1/saga/compensate", s.sagaCompensate)
	mux.HandleFunc("GET /api/v1/compensations", s.listCompensations)
	mux.HandleFunc("POST /api/v1/timers/request", s.timerRequest)
	mux.HandleFunc("POST /api/v1/timers/cancel", s.timerCancel)
	mux.HandleFunc("GET /api/v1/timers", s.listTimers)
	mux.HandleFunc("POST /api/v1/waits/request", s.waitRequest)
	mux.HandleFunc("POST /api/v1/subflows/request", s.subflowRequest)
	mux.HandleFunc("POST /api/v1/fanout/request", s.fanoutRequest)
	mux.HandleFunc("POST /api/v1/workflows/{id}/activities/{taskId}/complete", s.waitComplete)
	mux.HandleFunc("POST /api/v1/workflows/{id}/activities/{taskId}/fail", s.waitFail)
	mux.HandleFunc("POST /api/v1/workflows/{id}/activities/{taskId}/heartbeat", s.waitHeartbeat)
	mux.HandleFunc("POST /api/v1/schedules", s.createSchedule)
	mux.HandleFunc("GET /api/v1/schedules", s.listSchedules)
	mux.HandleFunc("GET /api/v1/schedules/{id}", s.getSchedule)
	mux.HandleFunc("DELETE /api/v1/schedules/{id}", s.deleteSchedule)
	mux.HandleFunc("POST /api/v1/schedules/{id}/pause", s.pauseSchedule)
	mux.HandleFunc("POST /api/v1/schedules/{id}/resume", s.resumeSchedule)
	mux.HandleFunc("GET /service", s.serviceUI)
	mux.HandleFunc("GET /service.html", s.serviceUI)
	mux.HandleFunc("GET /service/{id}", s.serviceUI)
	mux.HandleFunc("GET /api/v1/services", s.listServices)
	mux.HandleFunc("GET /api/v1/service-page/{id}", s.servicePage)
	mux.HandleFunc("GET /api/v1/service-page/{id}/", s.servicePage)
	mux.HandleFunc("POST /api/v1/service-page/{id}/", s.servicePage)
	mux.HandleFunc("GET /api/v1/registry/slots", s.registrySlots)
	mux.HandleFunc("POST /api/v1/workflows/{id}/update", s.updateWorkflow)
	mux.HandleFunc("GET /api/v1/workflows/{id}/updates", s.listWorkflowUpdates)
	mux.HandleFunc("GET /api/v1/audit", s.listAudit)
	mux.HandleFunc("GET /metrics", s.metrics)
	mux.HandleFunc("GET /api/v1/ops/metrics", s.opsMetricsSummary)
	mux.HandleFunc("GET /api/v1/ops/sla", s.slaSummary)
	mux.HandleFunc("GET /api/v1/ops/heatmap", s.heatmapSummary)
	mux.HandleFunc("GET /api/v1/ops/releases", s.listReleases)
	mux.HandleFunc("GET /api/v1/ops/releases/diff", s.releaseDiff)
	mux.HandleFunc("POST /api/v1/ops/releases/validate", s.validateRelease)
	mux.HandleFunc("POST /api/v1/ops/releases/{id}/rollback", s.rollbackRelease)
	mux.HandleFunc("POST /api/v1/ops/releases/{id}/canary", s.canaryRelease)
	mux.HandleFunc("POST /api/v1/ops/releases/{id}/promote", s.promoteRelease)
	mux.HandleFunc("GET /api/v1/decisions", s.listDecisions)
	mux.HandleFunc("POST /api/v1/decisions/{id}/redrive", s.redriveDecision)
	mux.HandleFunc("POST /api/v1/workflows/{id}/pause", s.pauseWorkflow)
	mux.HandleFunc("POST /api/v1/workflows/{id}/resume", s.resumeWorkflow)
	mux.HandleFunc("POST /api/v1/workflows/{id}/reset", s.resetWorkflow)
	mux.HandleFunc("POST /api/v1/schedules/{id}/trigger", s.triggerSchedule)
	mux.HandleFunc("GET /api/v1/schedules/{id}/runs", s.listScheduleRuns)
	cfg := s.configHandler()
	mux.Handle("GET /api/v1/configs", cfg)
	mux.Handle("GET /api/v1/configs/", cfg)
	mux.Handle("PUT /api/v1/configs/", cfg)
	mux.Handle("DELETE /api/v1/configs/", cfg)
	if s.apiToken == "" && len(s.tenantTokens) == 0 && !s.requireTenant {
		return mux
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		isAPI := strings.HasPrefix(r.URL.Path, "/api/v1/") && r.URL.Path != "/metrics"
		token := strings.TrimSpace(strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "))
		if token == "" {
			token = strings.TrimSpace(r.Header.Get("X-Sigilflow-Token"))
		}
		if len(s.tenantTokens) > 0 && isAPI {
			tenant := s.tenantFromRequest(r)
			if tenant == "" {
				_ = s.recordDeniedAudit(r, "auth.denied")
				writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "tenant header is required: " + s.tenantHeader})
				return
			}
			want, ok := s.tenantTokens[tenant]
			if !ok || subtle.ConstantTimeCompare([]byte(token), []byte(want)) != 1 {
				_ = s.recordDeniedAudit(r, "auth.denied")
				writeJSON(w, http.StatusForbidden, map[string]string{"error": "tenant credential mismatch"})
				return
			}
		} else if s.apiToken != "" && isAPI {
			if subtle.ConstantTimeCompare([]byte(token), []byte(s.apiToken)) != 1 {
				_ = s.recordDeniedAudit(r, "auth.denied")
				writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "invalid or missing API token"})
				return
			}
		}
		if s.requireTenant && strings.HasPrefix(r.URL.Path, "/api/v1/workflows") && s.tenantFromRequest(r) == "" {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "tenant header is required: " + s.tenantHeader})
			return
		}
		mux.ServeHTTP(w, r)
	})
}

func (s *HTTPServer) recordDeniedAudit(r *http.Request, action string) error {
	if s == nil || s.pg == nil {
		return nil
	}
	return s.pg.RecordAudit(r.Context(), "", s.tenantFromRequest(r), "api", action, map[string]any{"path": r.URL.Path})
}

func (s *HTTPServer) configHandler() http.Handler {
	if s.configAPI != nil {
		return s.configAPI
	}
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{
			"error": "config center not configured; start flow-engine with -config-center-url",
		})
	})
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

// writeUI serves an embedded management page. These pages change with every
// release, so disable browser caching: a stale index.html would keep the
// previous diagram colours and status bar after a rollout.
func writeUI(w http.ResponseWriter, body string) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-cache")
	_, _ = w.Write([]byte(body))
}

func (s *HTTPServer) ui(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/" && r.URL.Path != "/index.html" {
		http.NotFound(w, r)
		return
	}
	writeUI(w, uiHTML)
}

func (s *HTTPServer) configUI(w http.ResponseWriter, _ *http.Request) {
	writeUI(w, configUIHTML)
}

func (s *HTTPServer) resumeUI(w http.ResponseWriter, _ *http.Request) {
	writeUI(w, resumeUIHTML)
}

func (s *HTTPServer) launchUI(w http.ResponseWriter, _ *http.Request) {
	writeUI(w, launchUIHTML)
}

func (s *HTTPServer) serviceUI(w http.ResponseWriter, _ *http.Request) {
	writeUI(w, serviceUIHTML)
}

// registrySlots serves the canonical producer/slot definitions so the Registry
// tag form always matches the emission points the business services resolve.
func (s *HTTPServer) registrySlots(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"services": tagpolicy.Catalog()})
}

func (s *HTTPServer) designUI(w http.ResponseWriter, _ *http.Request) {
	writeUI(w, designUIHTML)
}

func (s *HTTPServer) registryUI(w http.ResponseWriter, _ *http.Request) {
	writeUI(w, registryUIHTML)
}

func (s *HTTPServer) opsUI(w http.ResponseWriter, _ *http.Request) {
	writeUI(w, opsUIHTML)
}

// commonCSSHandler serves the one shared stylesheet that fixes the size and
// position of the top navigation bar on every management page.
func (s *HTTPServer) commonCSSHandler(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/css; charset=utf-8")
	w.Header().Set("Cache-Control", "no-cache")
	_, _ = w.Write([]byte(commonCSS))
}

func (s *HTTPServer) commonJSHandler(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/javascript; charset=utf-8")
	w.Header().Set("Cache-Control", "no-cache")
	_, _ = w.Write([]byte(commonJS))
}

// livez reports that the process itself is responsive. It deliberately does
// not check dependencies: a transient PostgreSQL or Kafka outage must not
// trigger a Kubernetes liveness restart that kills in-flight workflows.
// /healthz is kept as a compatibility alias for existing scripts and UIs.
func (s *HTTPServer) livez(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

// readyz reports whether the engine can accept traffic. It fails while draining
// or when any configured dependency is unreachable, so Kubernetes removes the
// Pod from Service endpoints without restarting the process.
func (s *HTTPServer) readyz(w http.ResponseWriter, r *http.Request) {
	if s.shuttingDown.Load() {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "draining"})
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	results := make(map[string]string, len(s.healthChecks))
	ready := true
	for _, check := range s.healthChecks {
		if err := check.Check(ctx); err != nil {
			results[check.Name] = err.Error()
			ready = false
		} else {
			results[check.Name] = "ok"
		}
	}
	if !ready {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{
			"status": "not_ready",
			"checks": results,
		})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"status": "ok", "checks": results})
}

// firstNonEmpty lets the list API accept common aliases for the same filter.
func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if v != "" {
			return v
		}
	}
	return ""
}

func (s *HTTPServer) listFlows(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	// The tracking UI paginates client side, so it needs the complete history.
	// "all" opts out of the default cap used by API clients that only want a
	// recent slice; any positive number still limits the response.
	limit := 100
	if raw := q.Get("limit"); raw == "all" {
		limit = -1
	} else if n, err := strconv.Atoi(raw); err == nil && n > 0 {
		limit = n
	}
	flows := s.store.List(limit)
	// The tracking UI only needs step metadata for the list and filters; the
	// full event log and HTTP payloads are fetched on demand for one task via
	// GET /api/v1/flows/{taskid}. compact=1 keeps large histories (1000+ tasks)
	// small enough to refresh continuously without timing out.
	if q.Get("compact") == "1" {
		flows = compactFlows(flows)
	}
	status := q.Get("status")
	flowType := normalizeFlowType(firstNonEmpty(q.Get("type"), q.Get("flow_type"), q.Get("flow")))
	group := firstNonEmpty(q.Get("group"), q.Get("group_id"))
	if status != "" || flowType != "" || group != "" {
		filtered := make([]*Flow, 0, len(flows))
		for _, f := range flows {
			if status != "" && f.Status != status {
				continue
			}
			if flowType != "" && normalizeFlowType(f.FlowType) != flowType {
				continue
			}
			// Group ids are often long batch labels; a case-insensitive
			// substring match is more useful than exact equality.
			if group != "" && !strings.Contains(strings.ToLower(f.Group), strings.ToLower(group)) {
				continue
			}
			filtered = append(filtered, f)
		}
		flows = filtered
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"pipeline": s.store.Pipeline(),
		"stats":    s.store.Stats(),
		"flows":    flows,
	})
}

func (s *HTTPServer) getFlow(w http.ResponseWriter, r *http.Request) {
	flow := s.store.Get(r.PathValue("taskid"))
	if flow == nil {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "task not found"})
		return
	}
	writeJSON(w, http.StatusOK, flow)
}

func (s *HTTPServer) stats(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, s.store.Stats())
}

func (s *HTTPServer) pipeline(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"pipeline": s.store.Pipeline()})
}

// ingestTraceEvent allows events to be posted directly in local demos without Kafka (flow-agent -sink http).
func (s *HTTPServer) ingestTraceEvent(w http.ResponseWriter, r *http.Request) {
	var event flowagent.TraceEvent
	if err := json.NewDecoder(r.Body).Decode(&event); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	if err := s.store.Apply(event); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	if s.workflow != nil {
		if err := s.workflow.EnqueueDecision(r.Context(), event); err != nil {
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{
				"error": "durable decision inbox unavailable: " + err.Error(),
			})
			return
		}
	}
	w.WriteHeader(http.StatusNoContent)
}

// completeFlow is the endpoint at the end of a flow. A flow is actually marked
// as completed by the 2xx response event with the complete tag in MQ; this
// endpoint only records the arrival so the business side can confirm delivery.
func (s *HTTPServer) completeFlow(w http.ResponseWriter, r *http.Request) {
	log.Printf("flow complete callback taskid=%s spanid=%s parent_spanid=%s",
		r.Header.Get("taskid"), r.Header.Get("spanid"), r.Header.Get("parent-spanid"))
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *HTTPServer) stream(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
	_, _ = fmt.Fprint(w, "event: ready\ndata: {}\n\n")
	flusher.Flush()

	id, ch := s.store.Hub().Subscribe()
	defer s.store.Hub().Unsubscribe(id)
	heartbeat := time.NewTicker(15 * time.Second)
	defer heartbeat.Stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case <-s.drainCh:
			return
		case msg := <-ch:
			_, _ = fmt.Fprintf(w, "event: flow\ndata: %s\n\n", msg)
			flusher.Flush()
		case <-heartbeat.C:
			_, _ = fmt.Fprint(w, ": ping\n\n")
			flusher.Flush()
		}
	}
}

// compactFlows strips the heavy per-event payloads from a list response while
// keeping step tags/timestamps/status needed by the tracking UI's list,
// filters and job bars. The original flows in the store are untouched.
func compactFlows(flows []*Flow) []*Flow {
	out := make([]*Flow, 0, len(flows))
	for _, f := range flows {
		if f == nil {
			continue
		}
		c := *f
		c.Events = nil
		if len(f.Steps) > 0 {
			c.Steps = make([]*Step, 0, len(f.Steps))
			for _, st := range f.Steps {
				if st == nil {
					continue
				}
				s := *st
				s.RequestBody = ""
				s.ResponseBody = ""
				c.Steps = append(c.Steps, &s)
			}
		}
		out = append(out, &c)
	}
	return out
}

// ListenAndServe starts the HTTP server and returns on ctx cancellation.
func (s *HTTPServer) ListenAndServe(ctx context.Context, addr string) error {
	if s.startedAt.IsZero() {
		s.startedAt = time.Now()
	}
	srv := &http.Server{
		Addr:              addr,
		Handler:           s.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
	}
	serveErr := make(chan error, 1)
	go func() {
		if s.tlsCertFile != "" && s.tlsKeyFile != "" {
			log.Printf("flow engine UI listening on https://%s", addr)
			serveErr <- srv.ListenAndServeTLS(s.tlsCertFile, s.tlsKeyFile)
			return
		}
		log.Printf("flow engine UI listening on http://%s", addr)
		serveErr <- srv.ListenAndServe()
	}()
	select {
	case <-ctx.Done():
		s.beginDrain()
		if s.shutdownDelay > 0 {
			// Give kube-proxy a moment to remove the Pod from Service endpoints
			// before we stop accepting new connections.
			<-time.After(s.shutdownDelay)
		}
		shutdownCtx, cancel := context.WithTimeout(context.Background(), s.shutdownTimeout)
		defer cancel()
		if err := srv.Shutdown(shutdownCtx); err != nil {
			log.Printf("http server drain failed: %v", err)
			return srv.Close()
		}
		<-serveErr
		return nil
	case err := <-serveErr:
		s.beginDrain()
		if err == http.ErrServerClosed {
			return nil
		}
		return err
	}
}

// listTransactions serves the transaction ledger, most recently updated first.
func (s *HTTPServer) listTransactions(w http.ResponseWriter, r *http.Request) {
	limit := 100
	if raw := r.URL.Query().Get("limit"); raw == "all" {
		limit = -1
	} else if n, err := strconv.Atoi(raw); err == nil && n > 0 {
		limit = n
	}
	writeJSON(w, http.StatusOK, s.store.ListTransactions(limit))
}

func (s *HTTPServer) getTransaction(w http.ResponseWriter, r *http.Request) {
	tx := s.store.Transaction(r.PathValue("id"))
	if tx == nil {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "transaction not found"})
		return
	}
	writeJSON(w, http.StatusOK, tx)
}
