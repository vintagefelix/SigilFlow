// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package flowagent

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math/rand"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	// DefaultProxyAddr is the pod-local /output/{tag} entry served by flow-agent.
	// Business services keep calling http://127.0.0.1:10000/output/{tag} unchanged.
	DefaultProxyAddr = "127.0.0.1:10000"
	// OutputPrefix is the zero-intrusion tag contract.
	OutputPrefix = "/output/"
	// MaxCapturedBodyBytes bounds captured and forwarded payloads (1 MiB by default).
	MaxCapturedBodyBytes = 1024 * 1024
	// DefaultLocalRateLimitPerSecond is the per-Pod overload gate for /output calls.
	DefaultLocalRateLimitPerSecond = 200
	// BodyHeaderPrefix is the prefix used to promote body JSON fields to internal headers,
	// preventing client-forged headers from satisfying route conditions.
	BodyHeaderPrefix = "x-flow-body-"
)

var localRateLimitPerSecond = DefaultLocalRateLimitPerSecond

// SetLocalRateLimitPerSecond tunes the Pod-local overload gate.
func SetLocalRateLimitPerSecond(n int) { localRateLimitPerSecond = n }

// LocalRateLimitPerSecond returns the currently configured refill rate.
func LocalRateLimitPerSecond() int { return localRateLimitPerSecond }

// tokenBucket is the pod-local overload gate in front of /output/{tag}.
type tokenBucket struct {
	mu       sync.Mutex
	rate     float64 // tokens per second
	capacity float64
	tokens   float64
	last     time.Time
}

func newTokenBucket(perSecond int) *tokenBucket {
	if perSecond <= 0 {
		return nil
	}
	return &tokenBucket{
		rate:     float64(perSecond),
		capacity: float64(perSecond),
		tokens:   float64(perSecond),
		last:     time.Now(),
	}
}

func (b *tokenBucket) allow() bool {
	if b == nil {
		return true
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	now := time.Now()
	if elapsed := now.Sub(b.last).Seconds(); elapsed > 0 {
		b.tokens += elapsed * b.rate
		if b.tokens > b.capacity {
			b.tokens = b.capacity
		}
		b.last = now
	}
	if b.tokens < 1 {
		return false
	}
	b.tokens--
	return true
}

// proxyRuntime holds the request-path state of the pod-local L7 router.
type proxyRuntime struct {
	agent   *LocalAgent
	client  *http.Client
	limiter *tokenBucket
	trace   *http.Client
	origDst OrigDstLookup
}

func newProxyRuntime(agent *LocalAgent) *proxyRuntime {
	p := &proxyRuntime{
		agent:   agent,
		client:  &http.Client{},
		limiter: newTokenBucket(LocalRateLimitPerSecond()),
		trace:   &http.Client{Timeout: time.Second},
	}
	if agent.cfg.Transparent {
		p.origDst = openOrigDstLookup(agent.cfg.OrigDstMapPath, agent.cfg.OrigDstMap6Path)
	}
	return p
}

// serve implements the pod-local /output/{tag} contract, and in transparent
// mode also accepts destination-addressed requests redirected by flow-bpf:
//  1. Resolve the tag against the hot-reloaded route table (conditions, then weights).
//  2. Rewrite the path, apply timeout/retries, and forward to the selected target.
//  3. Report request and response TraceEvents synchronously to the in-Pod collector.
func (p *proxyRuntime) serve(w http.ResponseWriter, r *http.Request) {
	tag := ""
	suffix := ""
	if strings.HasPrefix(r.URL.Path, OutputPrefix) {
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		rest := strings.TrimPrefix(r.URL.Path, OutputPrefix)
		tag = strings.Split(rest, "/")[0]
		suffix = strings.TrimPrefix(rest, tag)
		if tag == "" {
			http.NotFound(w, r)
			return
		}
	} else if p.agent.cfg.Transparent {
		var ok bool
		tag, suffix, ok = p.resolveTransparent(r)
		if !ok {
			http.NotFound(w, r)
			return
		}
	} else {
		http.NotFound(w, r)
		return
	}
	if !p.limiter.allow() {
		p.agent.proxyMetrics().IncRateLimited()
		http.Error(w, "local output rate limit exceeded", http.StatusTooManyRequests)
		return
	}

	// Transparent requests whose route cannot be resolved are forwarded to
	// their original destination while still emitting trace events.
	if tag == "passthrough" {
		p.servePassthrough(w, r)
		return
	}
	p.serveTag(w, r, tag, suffix)
}

func (p *proxyRuntime) serveTag(w http.ResponseWriter, r *http.Request, tag, suffix string) {
	route, ok := p.agent.lookupRoute(tag)
	if !ok || len(route.Targets) == 0 {
		p.agent.proxyMetrics().IncRouteMiss()
		http.Error(w, "unknown tag: "+tag, http.StatusNotFound)
		return
	}

	rawBody, truncated := readCappedBody(r.Body)
	headers := headerMap(r.Header)
	// A caller must not be able to forge a dispatch decision.
	sanitizeDecisionHeaders(headers)
	bodyFields := p.agent.getBodyFields()
	for _, field := range bodyFields {
		key := BodyHeaderPrefix + field
		delete(headers, key)
		if v := extractBodyField(rawBody, field); v != "" {
			headers[key] = v
		}
	}
	// Resolve the target before reporting so the dispatch decision becomes part
	// of the trace event. The analysis-driven Selector only ranks capabilities;
	// the physical service:port still comes from this route table.
	target, decision, err := p.agent.selectTarget(route, headers, rawBody,
		func(t Target) bool { return p.agent.isTargetHealthy(targetHealthKey(tag, t)) })
	var forwardedDecision map[string]string
	if decision != nil {
		forwardedDecision = decisionHeaders(*decision)
		for k, v := range forwardedDecision {
			headers[k] = v
		}
		log.Printf("selector tag=%s contract=%s %s", tag, route.Selector.Contract, formatDecision(decision))
	}
	// Apply header/body redaction only to the captured telemetry; the forwarded
	// request keeps the exact original payload.
	capturedBody, capturedHeaders := ApplyRedaction(string(rawBody), headers)
	event := TraceEvent{
		Phase:         "request",
		Tag:           tag,
		TaskID:        lookupHeader(headers, "taskid"),
		SpanID:        lookupHeader(headers, "spanid"),
		ParentSpanID:  lookupHeader(headers, "parent-spanid"),
		Method:        r.Method,
		Path:          r.URL.Path,
		Body:          capturedBody,
		Headers:       capturedHeaders,
		BodyTruncated: truncated,
		Pod:           p.agent.cfg.PodName,
		SourceService: p.agent.serviceName,
		Timestamp:     time.Now(),
	}
	p.report(event)
	if err != nil {
		p.agent.proxyMetrics().IncRouteMiss()
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}
	targetPath := target.Rewrite + suffix
	if targetPath == "" {
		targetPath = "/"
	}
	dst := &url.URL{
		Scheme:   "http",
		Host:     target.Service + ":" + strconv.Itoa(int(target.Port)),
		Path:     targetPath,
		RawQuery: r.URL.RawQuery,
	}

	timeout := time.Duration(route.TimeoutMS) * time.Millisecond
	if timeout <= 0 {
		timeout = time.Duration(defaultTimeoutMS) * time.Millisecond
	}
	attempts := int(route.Retries)
	if attempts < 0 {
		attempts = 0
	}
	retries := attempts + 1
	targetLabel := target.Service + ":" + strconv.Itoa(int(target.Port))
	healthKey := targetHealthKey(tag, target)
	var resp *http.Response
	var doErr error
	for i := 0; i < retries; i++ {
		start := time.Now()
		ctx, cancel := context.WithTimeout(r.Context(), timeout)
		outReq, buildErr := http.NewRequestWithContext(ctx, r.Method, dst.String(), bytes.NewReader(rawBody))
		if buildErr != nil {
			cancel()
			doErr = buildErr
			p.agent.proxyMetrics().Observe(tag, targetLabel, 0, time.Since(start), true)
			p.agent.recordTargetFailure(healthKey)
			break
		}
		for k, values := range r.Header {
			lower := strings.ToLower(k)
			// Never trust client-supplied body-derived headers, decision headers
			// or the incoming tag; only the proxy's own route match may populate
			// these namespaces.
			if strings.HasPrefix(lower, BodyHeaderPrefix) || strings.HasPrefix(lower, decisionHeaderPrefix) ||
				lower == "x-flow-tag" || lower == SelectorHintHeader {
				continue
			}
			for _, v := range values {
				outReq.Header.Add(k, v)
			}
		}
		for k, v := range headers {
			if strings.HasPrefix(k, BodyHeaderPrefix) {
				outReq.Header.Set(k, v)
			}
		}
		for k, v := range forwardedDecision {
			outReq.Header.Set(k, v)
		}
		outReq.Header.Set("x-flow-tag", tag)
		outReq.Host = dst.Host
		if p.agent.otel != nil {
			p.agent.otel.inject(outReq.Header, event.TaskID, event.SpanID)
		}
		resp, doErr = p.client.Do(outReq)
		cancel()
		status := 0
		if resp != nil {
			status = resp.StatusCode
		}
		p.agent.proxyMetrics().Observe(tag, targetLabel, status, time.Since(start), doErr != nil)
		if doErr == nil && status < 500 {
			p.agent.recordTargetSuccess(healthKey)
			break
		}
		p.agent.recordTargetFailure(healthKey)
		if i+1 < retries {
			if resp != nil {
				resp.Body.Close()
				resp = nil
			}
			p.agent.proxyMetrics().IncRetries()
			log.Printf("retry %d/%d tag=%s target=%s err=%v", i+1, retries, tag, dst.Host, doErr)
		}
	}
	event.TargetService = shortService(target.Service)
	event.TargetPath = targetPath
	if doErr != nil || resp == nil {
		msg := "upstream request failed"
		if doErr != nil {
			msg = doErr.Error()
		}
		p.report(responseEvent(event, http.StatusBadGateway))
		http.Error(w, msg, http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()
	respBody, respTruncated := readCappedBody(resp.Body)
	respCaptured, _ := ApplyRedaction(string(respBody), capturedHeaders)
	p.report(responseEvent(event, resp.StatusCode, respCaptured, respTruncated))

	for k, values := range resp.Header {
		for _, v := range values {
			w.Header().Add(k, v)
		}
	}
	w.WriteHeader(resp.StatusCode)
	_, _ = w.Write(respBody)
}

func responseEvent(ev TraceEvent, status int, body ...any) TraceEvent {
	out := ev
	out.Phase = "response"
	out.Status = strconv.Itoa(status)
	if len(body) > 0 {
		if s, ok := body[0].(string); ok {
			out.Body = s
		}
	}
	if len(body) > 1 {
		if b, ok := body[1].(bool); ok {
			out.BodyTruncated = out.BodyTruncated || b
		}
	}
	return out
}

func (p *proxyRuntime) report(e TraceEvent) {
	if e.Timestamp.IsZero() {
		e.Timestamp = time.Now()
	}
	b, err := json.Marshal(e)
	if err != nil {
		log.Printf("marshal trace event: %v", err)
		return
	}
	addr := p.agent.cfg.CollectorAddr
	if !strings.HasPrefix(addr, "http://") && !strings.HasPrefix(addr, "https://") {
		addr = "http://" + addr
	}
	url := strings.TrimRight(addr, "/") + "/api/v1/trace-events"
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(b))
	if err != nil {
		return
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := p.trace.Do(req)
	if err != nil {
		p.agent.proxyMetrics().IncCollectorErrors()
		return
	}
	resp.Body.Close()
	if resp.StatusCode >= 300 {
		p.agent.proxyMetrics().IncCollectorErrors()
	}
}

func readCappedBody(r io.Reader) ([]byte, bool) {
	if r == nil {
		return nil, false
	}
	b, err := io.ReadAll(io.LimitReader(r, MaxCapturedBodyBytes+1))
	if err != nil {
		return b, false
	}
	if len(b) > MaxCapturedBodyBytes {
		return b[:MaxCapturedBodyBytes], true
	}
	return b, false
}

func headerMap(h http.Header) map[string]string {
	out := make(map[string]string, len(h))
	for k, values := range h {
		key := strings.ToLower(k)
		if prev, ok := out[key]; ok {
			out[key] = prev + "," + strings.Join(values, ",")
		} else {
			out[key] = strings.Join(values, ",")
		}
	}
	return out
}

func extractBodyField(body []byte, field string) string {
	if len(body) == 0 || field == "" {
		return ""
	}
	re, err := compileBodyFieldPattern(field)
	if err != nil {
		return ""
	}
	m := re.FindSubmatch(body)
	if len(m) < 3 {
		return ""
	}
	if len(m[1]) > 0 {
		return string(m[1])
	}
	return string(m[2])
}

var errAllTargetsUnhealthy = errors.New("all targets temporarily unhealthy")

func pickTarget(route *Route, headers map[string]string, healthy func(Target) bool) (Target, error) {
	ok := func(t Target) bool {
		return healthy == nil || healthy(t)
	}
	conditional, matched, fallback := false, -1, -1
	for i, t := range route.Targets {
		if len(t.Match) == 0 {
			if fallback < 0 && ok(t) {
				fallback = i
			}
			continue
		}
		conditional = true
		if matched < 0 && ok(t) && matchesAll(t.Match, headers) {
			matched = i
		}
	}
	if conditional {
		if matched >= 0 {
			return route.Targets[matched], nil
		}
		if fallback >= 0 {
			return route.Targets[fallback], nil
		}
		if healthy != nil {
			return Target{}, errAllTargetsUnhealthy
		}
		return Target{}, fmt.Errorf("no matching target for tag: %s", route.Tag)
	}
	var total uint32
	for _, t := range route.Targets {
		if ok(t) {
			total += t.Weight
		}
	}
	if total == 0 {
		if healthy != nil {
			return Target{}, errAllTargetsUnhealthy
		}
		return route.Targets[0], nil
	}
	n := uint32(rand.Int63n(int64(total)))
	var acc uint32
	for _, t := range route.Targets {
		if !ok(t) {
			continue
		}
		acc += t.Weight
		if n < acc {
			return t, nil
		}
	}
	return route.Targets[len(route.Targets)-1], nil
}

func (a *LocalAgent) lookupRoute(tag string) (*Route, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, r := range a.routes {
		if r != nil && r.Tag == tag && r.Enabled {
			return r, true
		}
	}
	return nil, false
}

var bodyFieldPatterns sync.Map

// compileBodyFieldPattern extracts a top-level string or number field from a JSON body,
// used for body-based route conditions.
func compileBodyFieldPattern(field string) (*regexp.Regexp, error) {
	if cached, ok := bodyFieldPatterns.Load(field); ok {
		return cached.(*regexp.Regexp), nil
	}
	q := regexp.QuoteMeta(field)
	re, err := regexp.Compile(`"` + q + `"\s*:\s*(?:"((?:[^"\\]|\\.)*)"|(-?[0-9]+(?:\.[0-9]+)?))`)
	if err != nil {
		return nil, err
	}
	bodyFieldPatterns.Store(field, re)
	return re, nil
}
