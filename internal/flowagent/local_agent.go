// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package flowagent

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/segmentio/kafka-go"

	"github.com/vintagefelix/sigilflow/internal/configcenter"
)

// TraceEvent is an event that the pod-local proxy submits synchronously to the collector.
// Headers carries the complete request header set so a downstream service can
// replay the exact call after a crash. TargetService/TargetPath are resolved
// from the route table by the collector, because the proxy only knows the tag.
type TraceEvent struct {
	Phase         string            `json:"phase"`
	Tag           string            `json:"tag"`
	TaskID        string            `json:"taskid"`
	SpanID        string            `json:"spanid"`
	ParentSpanID  string            `json:"parent_spanid"`
	Method        string            `json:"method"`
	Path          string            `json:"path"`
	Status        string            `json:"status"`
	Body          string            `json:"body"`
	Pod           string            `json:"pod"`
	Timestamp     time.Time         `json:"timestamp"`
	Headers       map[string]string `json:"headers,omitempty"`
	BodyTruncated bool              `json:"body_truncated,omitempty"`
	SourceService string            `json:"source_service,omitempty"`
	TargetService string            `json:"target_service,omitempty"`
	TargetPath    string            `json:"target_path,omitempty"`
}

// CallRecorder is the durable work log. It is implemented by pgstore.Store;
// keeping it as an interface avoids a scheduler -> pgstore import cycle.
type CallRecorder interface {
	Record(ctx context.Context, e TraceEvent) error
}

// EventSink writes trace events to MQ or another backend.
type EventSink interface {
	Publish(ctx context.Context, e TraceEvent) error
	Close() error
}

// LogSink is for local debugging: it prints events to standard output.
type LogSink struct{}

func (LogSink) Publish(_ context.Context, e TraceEvent) error {
	b, err := json.Marshal(e)
	if err != nil {
		return err
	}
	log.Printf("trace-event %s", b)
	return nil
}

func (LogSink) Close() error { return nil }

// HTTPSink forwards events to an HTTP endpoint (for example an MQ gateway or a tracing service).
type HTTPSink struct {
	URL    string
	Client *http.Client
}

func (s *HTTPSink) Publish(ctx context.Context, e TraceEvent) error {
	b, err := json.Marshal(e)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.URL, bytes.NewReader(b))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := s.Client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		return fmt.Errorf("sink returned %s", resp.Status)
	}
	return nil
}

func (s *HTTPSink) Close() error { return nil }

// KafkaSink writes events to Kafka, partitioning by taskid to keep a single flow ordered.
type KafkaSink struct {
	writer *kafka.Writer
}

func NewKafkaSink(brokers []string, topic string) *KafkaSink {
	return &KafkaSink{
		writer: &kafka.Writer{
			Addr:     kafka.TCP(brokers...),
			Topic:    topic,
			Balancer: &kafka.LeastBytes{},
			Async:    true,
		},
	}
}

func (s *KafkaSink) Publish(ctx context.Context, e TraceEvent) error {
	b, err := json.Marshal(e)
	if err != nil {
		return err
	}
	return s.writer.WriteMessages(ctx, kafka.Message{
		Key:   []byte(e.TaskID),
		Value: b,
	})
}

func (s *KafkaSink) Close() error { return s.writer.Close() }

type LocalAgentConfig struct {
	ProxyAddr       string // pod-local /output/{tag} L7 proxy; defaults to 127.0.0.1:10000
	CollectorAddr   string
	RoutesPath      string // file-based fallback routes
	Sink            EventSink
	Recorder        CallRecorder // optional durable work log (PostgreSQL)
	PollInterval    time.Duration
	PodName         string
	ServiceName     string // service name of this Pod; defaults to PodName
	ConfigURL       string // config center URL; when empty, read CONFIG_CENTER_URL
	ConfigKey       string // key of the route config in the config center, defaults to routes
	ConfigCacheDir  string // local cache directory for config
	Transparent     bool   // accept destination-addressed requests redirected by eBPF (no explicit /output/{tag} needed)
	OrigDstMapPath  string // pinned flow-bpf IPv4 original-destination map (socket cookie -> IP:port)
	OrigDstMap6Path string // pinned flow-bpf IPv6 original-destination map (socket cookie -> IPv6:port)
}

// LocalAgent runs inside the business Pod: it serves the pod-local /output/{tag}
// L7 router, and receives header/body events from that router, writing them to MQ
// with an async Kafka writer.
type LocalAgent struct {
	cfg         LocalAgentConfig
	config      *configcenter.Client
	mu          sync.Mutex
	version     uint64
	lastSum     string
	routes      []*Route // last applied route table
	bodyFields  []string // body fields promoted to x-flow-body-* headers
	serviceName string
	metricsOnce sync.Once
	metrics     *ProxyMetrics
	health      *TargetHealth
	otel        *OTelExporter
	spanStarts  sync.Map
}

// SetOTel enables optional OTLP/HTTP span export for completed hops.
func (a *LocalAgent) SetOTel(e *OTelExporter) { a.otel = e }

func (a *LocalAgent) proxyMetrics() *ProxyMetrics {
	a.metricsOnce.Do(func() {
		if a.metrics == nil {
			a.metrics = NewProxyMetrics()
		}
	})
	return a.metrics
}

func NewLocalAgent(cfg LocalAgentConfig) (*LocalAgent, error) {
	if cfg.ProxyAddr == "" {
		cfg.ProxyAddr = DefaultProxyAddr
	}
	if cfg.CollectorAddr == "" {
		cfg.CollectorAddr = "127.0.0.1:18081"
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 5 * time.Second
	}
	if cfg.Sink == nil {
		cfg.Sink = LogSink{}
	}
	if cfg.ConfigKey == "" {
		cfg.ConfigKey = "routes"
	}
	if cfg.ServiceName == "" {
		cfg.ServiceName = cfg.PodName
	}
	a := &LocalAgent{
		cfg:         cfg,
		serviceName: cfg.ServiceName,
		health:      NewTargetHealth(healthThreshold, healthCooldown),
	}
	if cfg.ConfigURL != "" || os.Getenv("CONFIG_CENTER_URL") != "" {
		a.config = configcenter.New(configcenter.ClientConfig{
			URL:      cfg.ConfigURL,
			Key:      cfg.ConfigKey,
			CacheDir: cfg.ConfigCacheDir,
			Log:      log.Default(),
		})
	}
	if err := a.reload(); err != nil {
		return nil, err
	}
	return a, nil
}

func (a *LocalAgent) reload() error {
	var sum string
	var routes []*Route
	var err error
	if a.config != nil && a.config.Enabled() {
		if e := a.config.Entry(); e != nil {
			sum = fmt.Sprintf("cfg-%d", e.Version)
			_, routes, err = parseRoutes(e.Data, "config key "+a.cfg.ConfigKey)
		} else if a.cfg.RoutesPath != "" {
			// The config center temporarily has no data: keep the file-based fallback so the pod-local router is not blocked.
			sum, routes, err = loadRoutesFile(a.cfg.RoutesPath)
		} else {
			err = fmt.Errorf("config key %q has no data and no fallback routes path", a.cfg.ConfigKey)
		}
	} else {
		sum, routes, err = loadRoutesFile(a.cfg.RoutesPath)
	}
	if err != nil {
		return err
	}

	a.mu.Lock()
	defer a.mu.Unlock()
	if sum == a.lastSum {
		return nil
	}
	a.version++
	fieldSet := map[string]bool{}
	for _, rt := range routes {
		if rt == nil {
			continue
		}
		for _, t := range rt.Targets {
			for _, m := range t.Match {
				if strings.EqualFold(m.Source, "body") {
					fieldSet[m.Name] = true
				}
			}
		}
	}
	fields := make([]string, 0, len(fieldSet))
	for f := range fieldSet {
		fields = append(fields, f)
	}
	sort.Strings(fields)
	a.routes = routes
	a.bodyFields = fields
	a.lastSum = sum
	log.Printf("local agent applied routes %s (%d tags, %d body fields)", fmt.Sprintf("local-v%d", a.version), len(routes), len(fields))
	return nil
}

func (a *LocalAgent) getBodyFields() []string {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.bodyFields
}

func loadRoutesFile(path string) (string, []*Route, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return "", nil, fmt.Errorf("read routes %s: %w", path, err)
	}
	return parseRoutes(b, path)
}

func parseRoutes(b []byte, source string) (string, []*Route, error) {
	sum := sha256.Sum256(b)
	var routes []*Route
	if err := json.Unmarshal(b, &routes); err != nil {
		return "", nil, fmt.Errorf("decode routes %s: %w", source, err)
	}
	for _, r := range routes {
		if err := Validate(r); err != nil {
			return "", nil, err
		}
		applyRouteDefaults(r)
	}
	return hex.EncodeToString(sum[:]), routes, nil
}

func (a *LocalAgent) collectorHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	var e TraceEvent
	if err := json.NewDecoder(r.Body).Decode(&e); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if e.Timestamp.IsZero() {
		e.Timestamp = time.Now()
	}
	spanKey := e.TaskID + "|" + e.SpanID
	if e.Phase == "request" {
		a.spanStarts.Store(spanKey, e.Timestamp)
	} else if e.Phase == "response" && a.otel != nil {
		if raw, ok := a.spanStarts.LoadAndDelete(spanKey); ok {
			a.otel.ExportSpan(e, raw.(time.Time), e.Timestamp)
		}
	}
	e.Pod = a.cfg.PodName
	e.SourceService = a.serviceName
	if svc, path := a.resolveTarget(e); svc != "" {
		e.TargetService = svc
		e.TargetPath = path
	}
	// Defense in depth: mask configured fields/headers even if a producer
	// posted directly to the collector instead of through the flow-agent proxy.
	e.Body, e.Headers = ApplyRedaction(e.Body, e.Headers)
	// The durable work log is written synchronously inside the collector: the
	// the pod-local proxy already calls this endpoint synchronously,
	// so a failed downstream still leaves a replayable request row behind.
	if a.cfg.Recorder != nil {
		// Use a bounded background context: the caller may cancel the request once
		// the business response is produced, but the durable record must still
		// be committed.
		recCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		err := a.cfg.Recorder.Record(recCtx, e)
		cancel()
		if err != nil {
			// The work log is best-effort from the business path's point of
			// view: a database outage must not stop the Kafka trace copy or
			// the orchestration chain.
			log.Printf("durable record failed taskid=%s spanid=%s: %v", e.TaskID, e.SpanID, err)
			a.proxyMetrics().IncRecordErrors()
		}
	}
	// Use a bounded background context for the MQ copy as well. the caller may
	// cancel the synchronous report as soon as the fast terminal response
	// arrives; a per-task termination must still reach the engine.
	pubCtx, pubCancel := context.WithTimeout(context.Background(), 3*time.Second)
	err := a.cfg.Sink.Publish(pubCtx, e)
	pubCancel()
	if err != nil {
		a.proxyMetrics().IncSinkErrors()
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (a *LocalAgent) Run(ctx context.Context) error {
	if a.config != nil {
		go a.config.Watch(ctx)
	}
	errCh := make(chan error, 2)

	collectorMux := http.NewServeMux()
	collectorMux.HandleFunc("POST /api/v1/trace-events", a.collectorHandler)
	collectorMux.HandleFunc("GET /metrics", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		_, _ = w.Write([]byte(a.proxyMetrics().Prometheus()))
	})
	collector := &http.Server{Addr: a.cfg.CollectorAddr, Handler: collectorMux}

	proxy := newProxyRuntime(a)
	proxyMux := http.NewServeMux()
	proxyMux.HandleFunc("/", proxy.serve)
	proxyServer := &http.Server{
		Addr:    a.cfg.ProxyAddr,
		Handler: proxyMux,
		ConnContext: func(ctx context.Context, c net.Conn) context.Context {
			return ContextWithConn(ctx, c)
		},
	}

	go func() {
		<-ctx.Done()
		_ = collector.Shutdown(context.Background())
		_ = proxyServer.Shutdown(context.Background())
	}()
	go func() {
		log.Printf("trace collector listening on %s", a.cfg.CollectorAddr)
		if err := collector.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			errCh <- fmt.Errorf("serve collector: %w", err)
			return
		}
		errCh <- nil
	}()
	go func() {
		log.Printf("pod-local /output proxy listening on %s", a.cfg.ProxyAddr)
		if err := proxyServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			errCh <- fmt.Errorf("serve /output proxy: %w", err)
			return
		}
		errCh <- nil
	}()

	ticker := time.NewTicker(a.cfg.PollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			_ = a.cfg.Sink.Close()
			return nil
		case err := <-errCh:
			_ = a.cfg.Sink.Close()
			return err
		case <-ticker.C:
			if err := a.reload(); err != nil {
				log.Printf("reload routes failed: %v", err)
			}
		}
	}
}
