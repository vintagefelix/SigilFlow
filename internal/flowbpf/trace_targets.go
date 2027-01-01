// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package flowbpf

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"sort"
	"strings"
	"sync"

	"github.com/vintagefelix/sigilflow/internal/configcenter"
)

// TraceService is one downstream (service, port) address referenced by an
// enabled routes-k8s entry. Only these destinations need flow tracing.
type TraceService struct {
	Service string
	Port    uint32
}

type routeConfigEntry struct {
	Tag     string `json:"tag"`
	Enabled bool   `json:"enabled"`
	Targets []struct {
		Service string `json:"service"`
		Port    uint32 `json:"port"`
	} `json:"targets"`
}

// ParseTraceServices extracts the distinct downstream service addresses from
// the routes-k8s configuration. Weights, conditions and rewrites stay in
// flow-agent; eBPF only needs the L4 destination set.
func ParseTraceServices(data []byte) ([]TraceService, error) {
	if len(data) == 0 {
		return nil, nil
	}
	var entries []routeConfigEntry
	if err := json.Unmarshal(data, &entries); err != nil {
		return nil, fmt.Errorf("parse routes-k8s: %w", err)
	}
	seen := map[TraceService]bool{}
	var out []TraceService
	for _, e := range entries {
		if !e.Enabled || e.Tag == "" {
			continue
		}
		for _, t := range e.Targets {
			if strings.TrimSpace(t.Service) == "" {
				continue
			}
			port := t.Port
			if port == 0 {
				port = 80
			}
			s := TraceService{Service: strings.TrimSuffix(strings.TrimSpace(t.Service), "."), Port: port}
			if !seen[s] {
				seen[s] = true
				out = append(out, s)
			}
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Service != out[j].Service {
			return out[i].Service < out[j].Service
		}
		return out[i].Port < out[j].Port
	})
	return out, nil
}

func defaultLookupIP(ctx context.Context, host string) ([]net.IP, error) {
	if ip := net.ParseIP(host).To4(); ip != nil {
		return []net.IP{ip}, nil
	}
	addrs, err := net.DefaultResolver.LookupIPAddr(ctx, host)
	if err != nil {
		return nil, err
	}
	ips := make([]net.IP, 0, len(addrs))
	for _, a := range addrs {
		ips = append(ips, a.IP)
	}
	return ips, nil
}

// TraceResolver watches routes-k8s in the config center and resolves the
// referenced service names into L4 destinations so the guard can redirect only
// the connections that need flow tracing.
//
// The name -> IP mapping comes from the Kubernetes Service API when available
// (authoritative, covers headless Services and ClusterIP changes), with DNS as
// a fallback for ExternalName / out-of-cluster names. Resolution is repeated
// on every refresh so Service recreation and headless endpoint churn are
// picked up; the last good set is retained on transient failures.
type TraceResolver struct {
	client     *configcenter.Client
	lookup     func(context.Context, string) ([]net.IP, error)
	svcResolve ServiceResolver

	mu       sync.Mutex
	services []TraceService
	cache    map[string][]ServiceTarget
}

// NewTraceResolver creates a resolver for the routes-k8s config key.
func NewTraceResolver(cfg configcenter.ClientConfig) *TraceResolver {
	r := &TraceResolver{
		lookup: defaultLookupIP,
		cache:  map[string][]ServiceTarget{},
	}
	cfg.Key = "routes-k8s"
	cfg.OnChange = func(e *configcenter.Entry) { r.applyEntry(e) }
	r.client = configcenter.New(cfg)
	r.applyEntry(r.client.Entry())
	return r
}

// SetServiceResolver installs the Kubernetes Service API as the authoritative
// name -> L4 destination source. DNS is still used when it reports no match.
func (r *TraceResolver) SetServiceResolver(s ServiceResolver) { r.svcResolve = s }

// Source reports which name-to-IP mechanism is active.
func (r *TraceResolver) Source() string {
	if r.svcResolve != nil {
		return "kubernetes"
	}
	return "dns"
}

// Services returns the currently configured (service, port) pairs.
func (r *TraceResolver) Services() []TraceService {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]TraceService(nil), r.services...)
}

// Watch blocks, hot-reloading routes-k8s until ctx is cancelled.
func (r *TraceResolver) Watch(ctx context.Context) { r.client.Watch(ctx) }

func (r *TraceResolver) applyEntry(e *configcenter.Entry) {
	var services []TraceService
	var err error
	if e != nil && len(e.Data) > 0 {
		services, err = ParseTraceServices(e.Data)
		if err != nil {
			// Keep the previous set on malformed config rather than emptying
			// the trace map and letting traced calls go direct.
			return
		}
	}
	r.mu.Lock()
	r.services = services
	r.mu.Unlock()
}

// Targets resolves the currently configured services into {IP, port} policy
// keys. Every configured service is re-resolved on each call; on failure the
// last good set is reused so a transient DNS/API outage never empties the map.
func (r *TraceResolver) Targets(ctx context.Context) ([]PolicyKey, error) {
	r.mu.Lock()
	services := append([]TraceService(nil), r.services...)
	cache := make(map[string][]ServiceTarget, len(r.cache))
	for k, v := range r.cache {
		cache[k] = append([]ServiceTarget(nil), v...)
	}
	r.mu.Unlock()
	if len(services) == 0 {
		if err := r.client.Refresh(ctx); err == nil {
			r.applyEntry(r.client.Entry())
			r.mu.Lock()
			services = append([]TraceService(nil), r.services...)
			r.mu.Unlock()
		}
	}

	seen := map[PolicyKey]bool{}
	var out []PolicyKey
	var unresolved []string
	for _, s := range services {
		targets := r.resolveService(ctx, s.Service)
		if len(targets) > 0 {
			cache[s.Service] = targets
		} else {
			targets = cache[s.Service]
		}
		if len(targets) == 0 {
			unresolved = append(unresolved, s.Service)
			continue
		}
		for _, t := range targets {
			port := t.Port
			if port == 0 {
				port = uint16(s.Port)
			}
			k := PolicyKey{IP: t.IP, Port: NetworkPort(port)}
			if !seen[k] {
				seen[k] = true
				out = append(out, k)
			}
		}
	}
	r.mu.Lock()
	r.cache = cache
	r.mu.Unlock()
	sort.Slice(out, func(i, j int) bool {
		if out[i].IP != out[j].IP {
			return out[i].IP < out[j].IP
		}
		return out[i].Port < out[j].Port
	})
	if len(out) == 0 && len(unresolved) > 0 {
		return nil, fmt.Errorf("no trace targets resolved (%d unresolved services)", len(unresolved))
	}
	return out, nil
}

// resolveService prefers the Kubernetes Service API and falls back to DNS.
func (r *TraceResolver) resolveService(ctx context.Context, service string) []ServiceTarget {
	if r.svcResolve != nil {
		if targets, err := r.svcResolve.Resolve(ctx, service); err == nil && len(targets) > 0 {
			return targets
		}
	}
	ips, err := r.lookup(ctx, service)
	if err != nil {
		return nil
	}
	var out []ServiceTarget
	seen := map[uint32]bool{}
	for _, candidate := range ips {
		v4 := candidate.To4()
		if v4 == nil {
			continue
		}
		ip, _ := IPv4(v4.String())
		if ip == 0 || seen[ip] {
			continue
		}
		seen[ip] = true
		out = append(out, ServiceTarget{IP: ip})
	}
	return out
}
