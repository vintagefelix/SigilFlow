// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
// Package demosvc provides the shared foundation for the demo business services: HTTP server, logging, and
// config-driven output tag resolution. Each business role has its own constructor and command entry point.
//
// Tracing headers are maintained centrally by flowclient: the same taskid, a new spanid,
// and a parent-spanid equal to the spanid carried by the upstream call into this service.
package demosvc

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/vintagefelix/sigilflow/internal/configcenter"
	"github.com/vintagefelix/sigilflow/internal/flowclient"
)

// Config holds the configuration shared by all demo services.
type Config struct {
	Addr                string        // HTTP listen address, e.g. ":8080"
	ProxyEndpoint       string        // Base URL of this Pod's the /output endpoint
	Name                string        // Service name shown in logs; defaults to the role name
	ReviewStorePath     string        // File for persisting pending tasks of the review role; used only by review
	AssessmentStorePath string        // File for persisting pending assessment decisions; used only by Info Assessment
	AssessmentURL       string        // Base URL of Info Assessment; when set, Fusion creates a manual-decision to-do after emitting fusion-suggestion
	ConfigURL           string        // Config center address; when empty, reads the CONFIG_CENTER_URL environment variable
	ConfigKey           string        // This service's key in the config center
	ConfigCacheDir      string        // Local cache directory for config; used as a fallback when the center is unavailable
	ClientTimeout       time.Duration // HTTP timeout for emitting to flow-agent; 0 uses the default 5s
	AutoApprove         bool          // review auto-approve: skips the human wait and pending-task persistence; for load testing/automation only
	AutoAssess          bool          // assessment auto-select: skips the operator confirmation wait; for load testing/automation only
	ServiceName         string        // Kubernetes service name; used to query this service's unfinished calls
	EngineURL           string        // flow-engine base URL for the durable resume API
	SelfAddr            string        // this service's own HTTP address, used to replay a recorded call
	Transparent         bool          // emit destination-addressed calls intercepted by flow-bpf instead of /output/{tag}
}

// MaxInFlightEnv bounds concurrent /ingest requests. When every slot is busy
// the listener returns 429 immediately instead of growing an unbounded queue.
const MaxInFlightEnv = "SIGILFLOW_MAX_INFLIGHT"

const defaultMaxInFlight = 64

// Service is a demo business service instance. Each role registers its own endpoints via a dedicated constructor.
type Service struct {
	cfg          Config
	name         string
	client       *flowclient.Client
	reviews      *reviewStore
	assessments  *reviewStore
	afterEmit    func(ctx flowclient.Context, tag string, body []byte) error // runs after a successful downstream hop, before writing the response
	log          *log.Logger
	mux          *http.ServeMux
	config       *configcenter.Client
	registry     *configcenter.Client
	routeConfig  *configcenter.Client
	directRoutes *directRoutes
	resumeCfg    atomic.Value // ResumeConfig; hot-reloaded from this service's own Nacos config
	registryTags atomic.Value // RegistryCatalog; hot-reloaded from catalog-k8s
	stopTags     atomic.Value // StopTags; hot-reloaded from this service's own Nacos config
	mergeCfg     atomic.Value // MergeConfig; hot-reloaded by the algorithm service only
	merger       *merger      // set by the algorithm service when fan-in is available
	sagaEffects  *sagaEffects // idempotent side-effect log for order Saga steps (stock/payment/coupon)
	resilience   *resilienceTracker
	serviceName  string
	engineURL    string
	selfAddr     string
	hasRoot      bool // a MANUAL role registers its own operator page
	admission    *admissionGate
}

// admissionGate is a non-blocking concurrency limiter. It deliberately does
// not wait: an overloaded service answers 429 so the client can back off.
type admissionGate struct {
	limit    int
	inFlight atomic.Int64
}

func newAdmissionGate() *admissionGate {
	limit := defaultMaxInFlight
	if v := strings.TrimSpace(os.Getenv(MaxInFlightEnv)); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			limit = n
		}
	}
	return &admissionGate{limit: limit}
}

func (g *admissionGate) acquire() bool {
	for {
		cur := g.inFlight.Load()
		if cur >= int64(g.limit) {
			return false
		}
		if g.inFlight.CompareAndSwap(cur, cur+1) {
			return true
		}
	}
}

func (g *admissionGate) release() { g.inFlight.Add(-1) }

// newService builds the base service structure; the role's constructor supplies the endpoint registration logic.
func newService(cfg Config, defaultName string, setup func(*Service) error) (*Service, error) {
	if cfg.Addr == "" {
		cfg.Addr = ":8080"
	}
	if cfg.ProxyEndpoint == "" {
		cfg.ProxyEndpoint = flowclient.DefaultEndpoint
	}
	if cfg.ServiceName == "" {
		cfg.ServiceName = cfg.ConfigKey + "-service"
	}
	if cfg.EngineURL == "" {
		cfg.EngineURL = "http://flow-engine.default.svc.cluster.local"
	}
	if cfg.SelfAddr == "" {
		cfg.SelfAddr = "http://127.0.0.1:8080"
	}
	name := defaultName
	if cfg.Name != "" {
		name = cfg.Name
	}
	s := &Service{
		cfg:         cfg,
		name:        name,
		client:      flowclient.NewWithTimeout(cfg.ProxyEndpoint, cfg.ClientTimeout),
		log:         log.New(os.Stderr, "["+name+"] ", log.LstdFlags),
		mux:         http.NewServeMux(),
		serviceName: cfg.ServiceName,
		engineURL:   cfg.EngineURL,
		selfAddr:    cfg.SelfAddr,
		admission:    newAdmissionGate(),
		sagaEffects:  newSagaEffects(),
		resilience:   newResilienceTracker(),
		directRoutes: newDirectRoutes(),
	}
	if cfg.Transparent {
		s.client.Resolver = s.directRoutes
	}
	s.resumeCfg.Store(defaultResumeConfig())
	s.mergeCfg.Store(defaultMergeConfig())
	// Registry tag names and producer services are watched from catalog-k8s.
	s.registryTags.Store(RegistryCatalog{})
	s.stopTags.Store(StopTags{})
	s.mux.HandleFunc("GET /healthz", s.health)
	s.mux.HandleFunc("GET /config", s.configHandler)
	s.mux.HandleFunc("POST /terminated", s.terminated)
	s.mux.HandleFunc("POST /saga/branch", s.sagaBranch)
	s.mux.HandleFunc("POST /saga/undo", s.sagaUndo)
	s.mux.HandleFunc("POST /sagaCommit", s.sagaTerminal("order_confirmed"))
	s.mux.HandleFunc("POST /sagaRolledBack", s.sagaTerminal("order_compensated"))
	s.mux.HandleFunc("POST /timer/due", s.timerTerminal("timer_delivered"))

	if cfg.ConfigURL != "" || os.Getenv("CONFIG_CENTER_URL") != "" {
		hook := func(e *configcenter.Entry) {
			s.resumeCfg.Store(parseResumeConfig(e))
			mc := parseMergeConfig(e)
			s.mergeCfg.Store(mc)
			if s.merger != nil {
				s.merger.Configure(mc)
			}
			s.stopTags.Store(parseStopTags(e))
			if e != nil {
				s.log.Printf("config %s version=%d applied", cfg.ConfigKey, e.Version)
			} else {
				s.log.Printf("config %s deleted", cfg.ConfigKey)
			}
		}
		s.config = configcenter.New(configcenter.ClientConfig{
			URL:      cfg.ConfigURL,
			Key:      cfg.ConfigKey,
			CacheDir: cfg.ConfigCacheDir,
			OnChange: hook,
			Log:      s.log,
		})
		// New only performs the initial fetch and does not trigger the callback; apply it once explicitly here to ensure the startup config takes effect.
		if e := s.config.Entry(); e != nil {
			hook(e)
		}
		// The Registry (catalog-k8s) is the authoritative source for tag names
		// and their producing services.
		s.registry = configcenter.New(configcenter.ClientConfig{
			URL:      cfg.ConfigURL,
			Key:      "catalog-k8s",
			CacheDir: cfg.ConfigCacheDir,
			OnChange: func(e *configcenter.Entry) {
				s.registryTags.Store(parseRegistryCatalog(e))
			},
			Log: s.log,
		})
		if e := s.registry.Entry(); e != nil {
			s.registryTags.Store(parseRegistryCatalog(e))
		}
		if cfg.Transparent {
			s.routeConfig = configcenter.New(configcenter.ClientConfig{
				URL:      cfg.ConfigURL,
				Key:      "routes-k8s",
				CacheDir: cfg.ConfigCacheDir,
				OnChange: func(e *configcenter.Entry) {
					if err := s.directRoutes.apply(e); err != nil {
						s.log.Printf("routes-k8s ignored: %v", err)
					}
				},
				Log: s.log,
			})
			if e := s.routeConfig.Entry(); e != nil {
				_ = s.directRoutes.apply(e)
			}
		}
	}

	if setup != nil {
		if err := setup(s); err != nil {
			return nil, err
		}
	}
	// AUTO services have no human work to show, so their default page is an
	// intentionally empty placeholder. MANUAL roles (assessment/review) set
	// hasRoot and keep their own operator console at GET /.
	if !s.hasRoot {
		s.mux.HandleFunc("GET /", s.home)
	}
	// The constructor may create the coalescer; apply the config that was
	// loaded before setup ran (the Nacos hook fires earlier in newService).
	if s.merger != nil {
		s.merger.Configure(s.mergeCfg.Load().(MergeConfig))
	}
	return s, nil
}

func (s *Service) Handler() http.Handler { return s.mux }

// withAdmission protects the flow entry point from overload. A full service
// fails fast with 429 and Retry-After rather than accepting work it cannot
// finish; this is the application-level half of the overload policy, while
// the Pod-pod-local proxy sheds excess inter-service /output calls.
func (s *Service) withAdmission(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !s.admission.acquire() {
			w.Header().Set("Retry-After", "1")
			writeJSON(w, http.StatusTooManyRequests, map[string]any{
				"error":          "overloaded",
				"retry_after_ms": 1000,
				"max_in_flight":  s.admission.limit,
			})
			return
		}
		defer s.admission.release()
		next(w, r)
	}
}

func (s *Service) Run() error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if s.config != nil {
		go s.config.Watch(ctx)
	}
	if s.registry != nil {
		go s.registry.Watch(ctx)
	}
	if s.routeConfig != nil {
		go s.routeConfig.Watch(ctx)
	}
	go s.resumeLoop(ctx)
	if s.merger != nil {
		go s.merger.Run(ctx)
	}
	srv := &http.Server{Addr: s.cfg.Addr, Handler: s.Handler()}
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
	}()
	s.log.Printf("%s listening on http://%s, proxy=%s", s.name, s.cfg.Addr, s.cfg.ProxyEndpoint)
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		return err
	}
	return nil
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func readBody(r *http.Request) []byte {
	b, _ := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	return b
}

// stringField returns a string from a JSON body, decoded map or plain value.
// It is used by demo roles that branch on the "flow" field of the payload.
func stringField(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case []byte:
		var obj map[string]any
		if json.Unmarshal(x, &obj) == nil {
			return stringField(obj["flow"])
		}
	case map[string]any:
		if s, ok := x["flow"].(string); ok {
			return s
		}
	}
	return ""
}

// jsonField reads a top-level string field from a JSON body. It is used for
// optional grouping metadata supplied by the caller at ingestion.
func jsonField(body []byte, key string) string {
	var obj map[string]any
	if json.Unmarshal(body, &obj) != nil {
		return ""
	}
	s, _ := obj[key].(string)
	return s
}

// The "flow" marker is injected at the entry point and is preserved by every
// hop because emit() merges (rather than replaces) the upstream JSON body via
// WithJSONFields. The optional "group" marker follows the same path. Output
// tags are resolved from the Registry (catalog-k8s) in registry_tags.go; the
// shared tagpolicy catalog holds the built-in defaults.

func (s *Service) health(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"status":  "ok",
		"service": s.name,
	})
}

// home is the default page of an AUTO service. It is deliberately empty:
// only MANUAL roles expose an operator console. The page still identifies the
// service so a jump from the flow diagram never lands on a bare 404.
func (s *Service) home(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/" {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = fmt.Fprintf(w, `<!doctype html><html lang="en"><head><meta charset="utf-8"><title>%s</title>
<style>body{font-family:system-ui;margin:32px;color:#6b7280}code{background:#f3f4f6;padding:2px 6px;border-radius:5px}</style></head>
<body><h2>%s</h2><p>Automatic service — no operator console.</p><p>This default page is intentionally empty; only MANUAL nodes have human work to display.</p><p>API: <code>GET /healthz</code>, <code>GET /config</code></p></body></html>`, s.name, s.name)
}

// configHandler shows the config center data currently used by this service, making it easy to verify whether the config has taken effect.
func (s *Service) configHandler(w http.ResponseWriter, _ *http.Request) {
	result := map[string]any{
		"enabled":      s.config != nil,
		"service_name": s.serviceName,
		"engine_url":   s.engineURL,
		"self_addr":    s.selfAddr,
		"resume":       s.resumeCfg.Load().(ResumeConfig),
		"merge":        s.mergeCfg.Load().(MergeConfig),
		// effective_output_tags shows what would actually be emitted for each
		// endpoint and flow, including tagpolicy fallback when Registry is empty.
		"effective_output_tags": s.effectiveOutputTags(),
	}
	if s.config != nil {
		result["key"] = s.config.Key()
		if e := s.config.Entry(); e != nil {
			result["version"] = e.Version
			result["data"] = e.Data
			result["updated_at"] = e.UpdatedAt
		}
		if err := s.config.LastError(); err != nil {
			result["last_error"] = err.Error()
		}
	}
	writeJSON(w, http.StatusOK, result)
}

// flowclientFromRequest extracts the tracing context from the request; when missing, flowclient generates a new flow starting point.
func flowclientFromRequest(r *http.Request) flowclient.Context {
	return flowclient.FromRequest(r)
}

// callDownstream performs one tag emission and returns the new span, the
// downstream HTTP status and any error. It deliberately does not write an HTTP
// response, so a service can issue several calls concurrently (fan-out) and
// combine their results into a single response.
func (s *Service) callDownstream(ctx flowclient.Context, tag string, body []byte, extra http.Header) (string, int, error) {
	body = flowclient.WithJSONFields(body, map[string]any{
		"service":    s.name,
		"output_tag": tag,
		"mock": map[string]any{
			"case_no":  "SIM-" + ctx.TaskID,
			"amount":   128.5,
			"currency": "CNY",
			"region":   "cn-east-1",
			"items": []map[string]any{
				{"sku": "SKU-1001", "qty": 1},
				{"sku": "SKU-1002", "qty": 2},
			},
			"note": "simulated payload emitted by " + s.name + " for " + tag,
		},
	})
	newSpan, resp, err := s.client.OutputWithSpan(ctx, tag, body, extra)
	if err != nil {
		return "", 0, err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	s.log.Printf("%s -> /output/%s taskid=%s parent_spanid=%s spanid=%s downstream=%d",
		s.name, tag, ctx.TaskID, ctx.SpanID, newSpan, resp.StatusCode)
	return newSpan, resp.StatusCode, nil
}

// emit is the core of this demo: it uses the spanid from upstream as the parent-spanid of the next emission.
// Each hop also adds a small simulated JSON payload so the downstream call and the tracing page contain
// realistic business data, not just tracing headers.
func (s *Service) emit(w http.ResponseWriter, r *http.Request, ctx flowclient.Context, tag string, body []byte, extra http.Header) {
	// A caller that cannot change the payload may pass the per-task stop marker
	// as a header. Promote it into the body so the marker survives later hops
	// (and a manually confirmed assessment) without relying on header copying.
	if stop := strings.TrimSpace(r.Header.Get(StopAtHeader)); stop != "" {
		body = flowclient.WithJSONFields(body, map[string]any{StopAtField: stop})
	}
	// A configured or per-task stop point ends the chain here. The terminal tag
	// is still recorded as a call so the engine can mark the task Terminated.
	// Terminal handlers pass TerminatedTag directly; they still need the stop
	// metadata so the diagram can name the service that ended the flow.
	stop := ""
	if tag != TerminatedTag {
		stop = s.stopAt(r, body)
		if stop != "" {
			if extra == nil {
				extra = make(http.Header)
			}
			extra.Set("stop-at", stop)
			tag = TerminatedTag
		}
	} else {
		stop = s.stopAt(r, body)
	}
	if tag == TerminatedTag && stop != "" {
		reason := ""
		// Only the launch page's own reason is trustworthy: a marker for a
		// later node must not be reported as the reason for an earlier stop.
		if jsonField(body, StopAtField) == stop {
			reason = strings.TrimSpace(jsonField(body, StopReasonField))
		}
		if reason == "" {
			reason = "service stop policy matched " + stop
		}
		body = flowclient.WithJSONFields(body, map[string]any{
			"stop_tag":    stop,
			"stop_reason": reason,
		})
	}
	newSpan, status, err := s.callDownstream(ctx, tag, body, extra)
	if err != nil {
		s.log.Printf("output %s failed: %v", tag, err)
		writeJSON(w, http.StatusBadGateway, map[string]string{"error": err.Error()})
		return
	}
	// A 429 is an overload signal, not a failed business call. Pass it through
	// so the engine sees the real status and excludes it from retries; turning
	// it into 502 would make shedding amplify traffic.
	if status == http.StatusTooManyRequests {
		w.Header().Set("Retry-After", "1")
		writeJSON(w, http.StatusTooManyRequests, map[string]any{
			"error": "overloaded", "downstream_status": status,
		})
		return
	}
	if status >= 200 && status < 300 && s.afterEmit != nil {
		if err := s.afterEmit(ctx, tag, body); err != nil {
			s.log.Printf("post-emit hook failed tag=%s: %v", tag, err)
			writeJSON(w, http.StatusBadGateway, map[string]string{"error": err.Error()})
			return
		}
	}
	code := http.StatusOK
	if status < 200 || status >= 300 {
		code = http.StatusBadGateway
	}
	writeJSON(w, code, map[string]any{
		"service": s.name,
		"received": map[string]string{
			"taskid":        ctx.TaskID,
			"spanid":        ctx.SpanID,
			"parent_spanid": r.Header.Get(flowclient.HeaderParentSpanID),
		},
		"emitted": map[string]string{
			"tag":           tag,
			"taskid":        ctx.TaskID,
			"spanid":        newSpan,
			"parent_spanid": ctx.SpanID,
		},
		"downstream_status": status,
	})
}

// terminated is the sink for the reserved terminal tag. Every service has it,
// so the route can point at any one of them; it never emits another tag.
func (s *Service) terminated(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"service": s.name,
		"status":  "terminated",
		"tag":     TerminatedTag,
	})
}
