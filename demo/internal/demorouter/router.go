// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
// Package demorouter is a pod-local proxy stand-in for testing that routes /output/{tag} to demo business services.
// Use the flow-agent proxy for real deployments.
package demorouter

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"math/rand"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

// routerMatch is the local subset of flowagent.MatchCondition: only header
// equality is needed to reproduce the fan-out conditions used by the K8s demo.
type routerMatch struct {
	Source string `json:"source"`
	Name   string `json:"name"`
	Op     string `json:"op"`
	Value  string `json:"value"`
}

func (m routerMatch) matches(h http.Header) bool {
	if m.Name == "" || (m.Source != "" && m.Source != "header") {
		return false
	}
	got := h.Get(m.Name)
	switch m.Op {
	case "", "eq":
		return got == m.Value
	case "ne":
		return got != m.Value
	default:
		return false
	}
}

// routerTarget matches the targets field in the config center routes document.
type routerTarget struct {
	Service string        `json:"service"`
	Port    uint32        `json:"port"`
	Weight  uint32        `json:"weight"`
	Rewrite string        `json:"rewrite"`
	Match   []routerMatch `json:"match,omitempty"`
}

// routerRoute matches the fields in demo/configs/samples/jspace-routes.json.
type routerRoute struct {
	Tag     string         `json:"tag"`
	Enabled bool           `json:"enabled"`
	Targets []routerTarget `json:"targets"`
}

// Router is a minimal pod-local proxy stand-in for testing: it looks up the route by /output/{tag},
// applies rewrite to change the path, and forwards all headers to the downstream unchanged.
// It does not generate tracing events; in real environments the flow-agent proxy handles that.
type Router struct {
	routes     map[string]routerRoute
	client     *http.Client
	log        *log.Logger
	collectors []string
	traceHTTP  *http.Client
}

func NewRouter(path string) (*Router, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read routes: %w", err)
	}
	var list []routerRoute
	if err := json.Unmarshal(b, &list); err != nil {
		return nil, fmt.Errorf("parse routes: %w", err)
	}
	r := &Router{
		routes:    make(map[string]routerRoute, len(list)),
		client:    &http.Client{Timeout: 10 * time.Second},
		log:       log.New(os.Stderr, "[router] ", log.LstdFlags),
		traceHTTP: &http.Client{Timeout: time.Second},
	}
	for _, route := range list {
		if route.Enabled {
			r.routes[route.Tag] = route
		}
	}
	return r, nil
}

func (rt *Router) Handler() http.Handler {
	return http.HandlerFunc(rt.serve)
}

// SetCollector enables local tracing event reporting to the URL of the in-Pod collector.
// In real deployments, flow-agent proxy does the same thing.
func (rt *Router) SetCollector(url string) {
	if strings.TrimSpace(url) == "" {
		return
	}
	rt.collectors = append(rt.collectors, url)
}

// SetCollectors supports delivering the same event to multiple consumers at once, for example flow-engine and
// joinagent's separate collectors. Real flow-agent achieves this with multiple MQ consumer groups.
func (rt *Router) SetCollectors(urls []string) {
	rt.collectors = nil
	for _, u := range urls {
		rt.SetCollector(u)
	}
}

func (rt *Router) report(phase, tag, path, method, status, body string, h http.Header) {
	if len(rt.collectors) == 0 {
		return
	}
	payload := fmt.Sprintf(
		`{"phase":%q,"tag":%q,"taskid":%q,"spanid":%q,"parent_spanid":%q,"method":%q,"path":%q,"status":%q,"body":%q}`,
		phase, tag, h.Get("taskid"), h.Get("spanid"), h.Get("parent-spanid"), method, path, status, body,
	)
	for _, collector := range rt.collectors {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, collector, strings.NewReader(payload))
		if err == nil {
			req.Header.Set("content-type", "application/json")
			var resp *http.Response
			resp, err = rt.traceHTTP.Do(req)
			if err == nil {
				resp.Body.Close()
			}
		}
		cancel()
	}
}

func (rt *Router) serve(w http.ResponseWriter, r *http.Request) {
	const prefix = "/output/"
	if !strings.HasPrefix(r.URL.Path, prefix) {
		http.NotFound(w, r)
		return
	}
	rest := strings.TrimPrefix(r.URL.Path, prefix)
	tag := strings.Split(rest, "/")[0]
	route, ok := rt.routes[tag]
	if !ok {
		http.Error(w, "unknown tag: "+tag, http.StatusNotFound)
		return
	}
	if len(route.Targets) == 0 {
		http.Error(w, "no target for tag: "+tag, http.StatusNotFound)
		return
	}

	idx := pickTarget(route.Targets, r.Header)
	if idx < 0 {
		http.Error(w, "no matching target for tag: "+tag, http.StatusNotFound)
		return
	}
	target := route.Targets[idx]

	matchedPrefix := prefix + tag
	targetPath := target.Rewrite + strings.TrimPrefix(r.URL.Path, matchedPrefix)
	if targetPath == "" {
		targetPath = "/"
	}
	dst := &url.URL{
		Scheme:   "http",
		Host:     target.Service + ":" + strconv.Itoa(int(target.Port)),
		Path:     targetPath,
		RawQuery: r.URL.RawQuery,
	}

	reqBody, _ := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	rt.report("request", tag, r.URL.Path, r.Method, "", string(reqBody), r.Header)

	outReq, err := http.NewRequestWithContext(r.Context(), r.Method, dst.String(), bytes.NewReader(reqBody))
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	for k, values := range r.Header {
		for _, v := range values {
			outReq.Header.Add(k, v)
		}
	}
	outReq.Host = dst.Host

	rt.log.Printf("%s -> %s%s taskid=%s spanid=%s parent=%s",
		tag, dst.Host, dst.Path,
		r.Header.Get("taskid"), r.Header.Get("spanid"), r.Header.Get("parent-spanid"))

	resp, err := rt.client.Do(outReq)
	if err != nil {
		rt.log.Printf("upstream error: %v", err)
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()
	respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	rt.report("response", tag, r.URL.Path, r.Method, strconv.Itoa(resp.StatusCode), string(respBody), r.Header)

	for k, values := range resp.Header {
		for _, v := range values {
			w.Header().Add(k, v)
		}
	}
	w.WriteHeader(resp.StatusCode)
	_, _ = w.Write(respBody)
}

// pickTarget mirrors the scheduler's route matching: conditional targets are
// checked in config order (first match wins), an unconditional target acts as
// the fallback, and purely weighted routes keep the original random selection.
func pickTarget(targets []routerTarget, h http.Header) int {
	conditional, fallback := false, -1
	for i, t := range targets {
		if len(t.Match) == 0 {
			if fallback < 0 {
				fallback = i
			}
			continue
		}
		conditional = true
		ok := true
		for _, m := range t.Match {
			if !m.matches(h) {
				ok = false
				break
			}
		}
		if ok {
			return i
		}
	}
	if conditional {
		return fallback
	}
	var total uint32
	for _, t := range targets {
		total += t.Weight
	}
	if total == 0 {
		return 0
	}
	n := uint32(rand.Int63n(int64(total)))
	var acc uint32
	for i, t := range targets {
		acc += t.Weight
		if n < acc {
			return i
		}
	}
	return len(targets) - 1
}
