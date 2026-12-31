// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package joinagent

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/vintagefelix/sigilflow/internal/flowagent"
	"github.com/vintagefelix/sigilflow/internal/flowclient"
	"github.com/segmentio/kafka-go"
)

const BranchesHeader = "x-flow-branches"

var branchPattern = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,63}$`)

// Emitter sends a resolved join action into the pod-local proxy as a tag.
type Emitter interface {
	Emit(Action) error
}

// FlowEmitter is the production emitter: it uses the same flowclient as the
// business services, so taskid stays constant and parent-spanid points at
// the span that completed the join.
type FlowEmitter struct {
	client *flowclient.Client
	log    *log.Logger
}

func NewFlowEmitter(proxyEndpoint string) *FlowEmitter {
	return NewFlowEmitterWithTimeout(proxyEndpoint, 0)
}

// NewFlowEmitterWithTimeout lets the caller specify the HTTP timeout for the synchronous emit after a join,
// 0 means use the flowclient default.
func NewFlowEmitterWithTimeout(proxyEndpoint string, timeout time.Duration) *FlowEmitter {
	return &FlowEmitter{
		client: flowclient.NewWithTimeout(proxyEndpoint, timeout),
		log:    log.New(os.Stderr, "[joinagent] ", log.LstdFlags),
	}
}

func (e *FlowEmitter) Emit(a Action) error {
	ctx := flowclient.Context{TaskID: a.TaskID, SpanID: a.SpanID}
	if ctx.SpanID == "" {
		ctx.SpanID = flowclient.NewID()
	}
	body := flowclient.WithJSONFields(a.Body, map[string]any{
		"service":    "joinagent",
		"output_tag": a.Tag,
		"mock": map[string]any{
			"case_no":  "SIM-" + a.TaskID,
			"scenario": "join-result",
			"note":     "simulated payload emitted by joinagent for " + a.Tag,
		},
	})
	span, resp, err := e.client.OutputWithSpan(ctx, a.Tag, body, nil)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	e.log.Printf("resolved taskid=%s -> /output/%s parent_spanid=%s spanid=%s downstream=%d",
		a.TaskID, a.Tag, ctx.SpanID, span, resp.StatusCode)
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("emit %s: downstream status %d", a.Tag, resp.StatusCode)
	}
	return nil
}

// Agent wires the state machine to HTTP, Kafka and the tag emitter.
type Agent struct {
	store       *Store
	emitter     Emitter
	client      *flowclient.Client
	log         *log.Logger
	maxBranches int
}

func NewAgent(store *Store, emitter Emitter, proxyEndpoint string) *Agent {
	return &Agent{
		store:       store,
		emitter:     emitter,
		client:      flowclient.New(proxyEndpoint),
		log:         log.New(os.Stderr, "[joinagent] ", log.LstdFlags),
		maxBranches: 32,
	}
}

func (a *Agent) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", a.health)
	mux.HandleFunc("POST /fanout", a.fanout)
	mux.HandleFunc("POST /api/v1/trace-events", a.ingest)
	mux.HandleFunc("GET /api/v1/joins", a.listJoins)
	mux.HandleFunc("GET /api/v1/joins/{taskid}", a.getJoin)
	mux.HandleFunc("POST /noop", a.noop)
	return mux
}

func (a *Agent) health(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"status": "ok", "config": a.store.Config()})
}

// noop is a sink for *-done tags: real flow-agent still reports the request and
// response events, which is all the join agent needs to observe completion.
func (a *Agent) noop(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok", "taskid": r.Header.Get(flowclient.HeaderTaskID)})
}

func (a *Agent) ingest(w http.ResponseWriter, r *http.Request) {
	var e flowagent.TraceEvent
	if err := json.NewDecoder(r.Body).Decode(&e); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	if err := a.HandleEvent(r.Context(), e); err != nil {
		writeJSON(w, http.StatusBadGateway, map[string]string{"error": err.Error()})
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// HandleEvent folds one event and emits any resulting action. Kafka uses it
// too; only a nil error commits the message.
func (a *Agent) HandleEvent(_ context.Context, e flowagent.TraceEvent) error {
	actions, err := a.store.Apply(e)
	if err != nil {
		// Malformed events are skipped, not retried forever.
		a.log.Printf("skip event: %v", err)
		return nil
	}
	for _, action := range actions {
		if err := a.emitter.Emit(action); err != nil {
			return err
		}
	}
	return nil
}

// fanout registers the join before dispatching branches, then calls every
// branch through the pod-local proxy with the same taskid and the fanout span
// as parent. Branches are dispatched concurrently.
func (a *Agent) fanout(w http.ResponseWriter, r *http.Request) {
	ctx := flowclient.FromRequest(r)
	body, _ := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	branches, err := resolveBranches(r.Header.Get(BranchesHeader), body, a.store.Config().FlowBranches, a.maxBranches)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	if err := a.store.Register(ctx.TaskID, ctx.SpanID, branches); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}

	type result struct {
		branch string
		span   string
		status int
		err    error
	}
	results := make(chan result, len(branches))
	var wg sync.WaitGroup
	for _, branch := range branches {
		wg.Add(1)
		go func(tag string) {
			defer wg.Done()
			callBody := flowclient.WithJSONFields(body, map[string]any{
				"service":    "joinagent",
				"output_tag": tag,
				"mock": map[string]any{
					"case_no":  "SIM-" + ctx.TaskID,
					"scenario": "fanout-branch",
					"branch":   tag,
					"note":     "simulated payload emitted by joinagent for " + tag,
				},
			})
			span, resp, err := a.client.OutputWithSpan(ctx, tag, callBody, nil)
			if err != nil {
				results <- result{branch: tag, err: err}
				return
			}
			defer resp.Body.Close()
			_, _ = io.Copy(io.Discard, resp.Body)
			results <- result{branch: tag, span: span, status: resp.StatusCode}
		}(branch)
	}
	go func() {
		wg.Wait()
		close(results)
	}()

	dispatched := make(map[string]any, len(branches))
	hasError := false
	for res := range results {
		if res.err != nil {
			hasError = true
			dispatched[res.branch] = map[string]string{"error": res.err.Error()}
			a.log.Printf("fanout branch %s failed: %v", res.branch, res.err)
			continue
		}
		dispatched[res.branch] = map[string]any{"spanid": res.span, "status": res.status}
		a.log.Printf("fanout taskid=%s branch=%s parent_spanid=%s spanid=%s status=%d",
			ctx.TaskID, res.branch, ctx.SpanID, res.span, res.status)
	}

	code := http.StatusOK
	if hasError {
		code = http.StatusMultiStatus
	}
	writeJSON(w, code, map[string]any{
		"taskid":        ctx.TaskID,
		"fanout_spanid": ctx.SpanID,
		"dispatched":    dispatched,
		"waiting_for":   branches,
	})
}

func (a *Agent) listJoins(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"joins": a.store.List()})
}

func (a *Agent) getJoin(w http.ResponseWriter, r *http.Request) {
	join := a.store.Get(r.PathValue("taskid"))
	if join == nil {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "join not found"})
		return
	}
	writeJSON(w, http.StatusOK, join)
}

// parseBranches accepts "x-flow-branches: b1,b2,b3" or a JSON body of the
// form {"branches":["b1","b2","b3"]}. Header takes precedence.
func parseBranches(header string, body []byte, max int) ([]string, error) {
	var raw []string
	if strings.TrimSpace(header) != "" {
		for _, part := range strings.Split(header, ",") {
			raw = append(raw, strings.TrimSpace(part))
		}
	} else if len(strings.TrimSpace(string(body))) > 0 {
		var payload struct {
			Branches []string `json:"branches"`
		}
		if err := json.Unmarshal(body, &payload); err != nil {
			return nil, fmt.Errorf("decode branches: %w", err)
		}
		raw = payload.Branches
	}
	return normalizeBranches(raw, max)
}

// resolveBranches also understands a top-level "flow" field in the request
// body. The configured map then supplies that flow's branch tags, so a single
// /fanout route can serve several logical flows distinguished by body content.
func resolveBranches(header string, body []byte, flowBranches map[string][]string, max int) ([]string, error) {
	if strings.TrimSpace(header) != "" {
		return parseBranches(header, nil, max)
	}
	var payload struct {
		Branches []string `json:"branches"`
		Flow     string   `json:"flow"`
	}
	if len(strings.TrimSpace(string(body))) == 0 {
		return nil, fmt.Errorf("no branches: set %s header, a JSON body with branches, or a configured flow", BranchesHeader)
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		return nil, fmt.Errorf("decode branches: %w", err)
	}
	if len(payload.Branches) > 0 {
		return normalizeBranches(payload.Branches, max)
	}
	if branches, ok := flowBranches[strings.TrimSpace(payload.Flow)]; ok {
		return normalizeBranches(branches, max)
	}
	return nil, fmt.Errorf("no branches for flow %q: set %s header or configure -flow-branches", payload.Flow, BranchesHeader)
}

func normalizeBranches(raw []string, max int) ([]string, error) {
	if len(raw) == 0 {
		return nil, fmt.Errorf("no branches: set %s header or a JSON body with branches", BranchesHeader)
	}
	out := make([]string, 0, len(raw))
	seen := make(map[string]bool, len(raw))
	for _, b := range raw {
		b = strings.TrimSpace(b)
		if !branchPattern.MatchString(b) {
			return nil, fmt.Errorf("invalid branch tag %q", b)
		}
		if seen[b] {
			continue
		}
		seen[b] = true
		out = append(out, b)
	}
	if max > 0 && len(out) > max {
		return nil, fmt.Errorf("too many branches: %d (max %d)", len(out), max)
	}
	return out, nil
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

// Run starts the HTTP server, the timeout ticker and (optionally) the Kafka
// consumer. It blocks until ctx is cancelled.
func (a *Agent) Run(ctx context.Context, addr string, kafkaCfg *KafkaConfig) error {
	errCh := make(chan error, 3)
	server := &http.Server{Addr: addr, Handler: a.Handler()}
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = server.Shutdown(shutdownCtx)
	}()
	go func() {
		a.log.Printf("join agent listening on http://%s", addr)
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			errCh <- fmt.Errorf("serve http: %w", err)
		}
	}()

	go func() {
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				for _, action := range a.store.Advance(time.Now()) {
					if err := a.emitter.Emit(action); err != nil {
						a.log.Printf("emit timeout action failed: %v", err)
					}
				}
			}
		}
	}()

	if kafkaCfg != nil {
		go func() { errCh <- a.consumeKafka(ctx, *kafkaCfg) }()
	}

	select {
	case <-ctx.Done():
		return a.store.Flush()
	case err := <-errCh:
		_ = a.store.Flush()
		return err
	}
}

// KafkaConfig describes the MQ intake. The join agent uses its own consumer
// group so it sees every event without affecting the engine's view.
type KafkaConfig struct {
	Brokers     []string
	Topic       string
	GroupID     string
	StartOffset int64
}

func (a *Agent) consumeKafka(ctx context.Context, cfg KafkaConfig) error {
	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers:               cfg.Brokers,
		Topic:                 cfg.Topic,
		GroupID:               cfg.GroupID,
		StartOffset:           cfg.StartOffset,
		CommitInterval:        time.Second,
		MaxWait:               2 * time.Second,
		MinBytes:              1,
		MaxBytes:              10 * 1024 * 1024,
		WatchPartitionChanges: true,
	})
	defer r.Close()
	a.log.Printf("kafka consumer started: topic=%s group=%s brokers=%v", cfg.Topic, cfg.GroupID, cfg.Brokers)
	for {
		m, err := r.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			a.log.Printf("kafka fetch error: %v", err)
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(2 * time.Second):
			}
			continue
		}
		var e flowagent.TraceEvent
		if err := json.Unmarshal(m.Value, &e); err != nil {
			a.log.Printf("skip malformed event: %v", err)
		} else if err := a.HandleEvent(ctx, e); err != nil {
			a.log.Printf("handle event failed; message will be retried: %v", err)
			continue // do not commit
		}
		if err := r.CommitMessages(ctx, m); err != nil && ctx.Err() == nil {
			a.log.Printf("kafka commit error: %v", err)
		}
	}
}
