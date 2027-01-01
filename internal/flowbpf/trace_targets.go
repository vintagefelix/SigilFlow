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
	"time"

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
// on every refresh and immediately after a Kube watch event, so Service
// recreation and headless endpoint churn are picked up; the last good set is
// retained on transient failures, and retired destinations linger for one
// grace window to cover stale application DNS caches.
type TraceResolver struct {
	client     *configcenter.Client
	lookup     func(context.Context, string) ([]net.IP, error)
	svcResolve ServiceResolver

	mu       sync.Mutex
	services []TraceService
	cache    map[string][]ServiceTarget

	// grace keeps a destination that disappeared from the Kube snapshot in the
	// trace maps for a short while, so an application with a stale DNS answer
	// still gets redirected instead of silently going direct.
	grace      time.Duration
	active4    map[PolicyKey]bool
	active6    map[PolicyKey6]bool
	retired4   map[PolicyKey]time.Time
	retired6   map[PolicyKey6]time.Time
	effective4 map[PolicyKey]bool
	effective6 map[PolicyKey6]bool
	changes    uint64
	lastChange time.Time
}

const defaultTargetGrace = 30 * time.Second

// NewTraceResolver creates a resolver for the routes-k8s config key.
func NewTraceResolver(cfg configcenter.ClientConfig) *TraceResolver {
	r := &TraceResolver{
		lookup:     defaultLookupIP,
		cache:      map[string][]ServiceTarget{},
		grace:      defaultTargetGrace,
		active4:    map[PolicyKey]bool{},
		active6:    map[PolicyKey6]bool{},
		retired4:   map[PolicyKey]time.Time{},
		retired6:   map[PolicyKey6]time.Time{},
		effective4: map[PolicyKey]bool{},
		effective6: map[PolicyKey6]bool{},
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

// SetGrace sets how long a destination that vanished from the Kube snapshot
// stays in the trace maps. Zero disables the overlap window.
func (r *TraceResolver) SetGrace(d time.Duration) {
	if d < 0 {
		d = 0
	}
	r.mu.Lock()
	r.grace = d
	r.mu.Unlock()
}

// Grace reports the current overlap window for retired destinations.
func (r *TraceResolver) Grace() time.Duration {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.grace
}

// TargetChanges counts how many times the effective IPv4/IPv6 trace set changed.
func (r *TraceResolver) TargetChanges() uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.changes
}

// LastTargetChange reports when the effective trace set last changed.
func (r *TraceResolver) LastTargetChange() time.Time {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.lastChange
}

// RetiredTargets returns the number of destinations currently kept alive by
// the grace window after they disappeared from the Kube snapshot.
func (r *TraceResolver) RetiredTargets() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.retired4) + len(r.retired6)
}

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

// TraceDestinations is the complete L4 trace set, split by address family.
type TraceDestinations struct {
	V4 []PolicyKey
	V6 []PolicyKey6
}

// Targets returns only the IPv4 trace destinations (compatibility helper).
func (r *TraceResolver) Targets(ctx context.Context) ([]PolicyKey, error) {
	d, err := r.Resolve(ctx)
	return d.V4, err
}

// Resolve produces the IPv4 and IPv6 trace sets. Every configured service is
// re-resolved on each call; on failure the last good set is reused so a
// transient DNS/API outage never empties the maps.
func (r *TraceResolver) Resolve(ctx context.Context) (TraceDestinations, error) {
	r.mu.Lock()
	r.ensureState()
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

	out := TraceDestinations{}
	seen4 := map[PolicyKey]bool{}
	seen6 := map[PolicyKey6]bool{}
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
			if t.V6 {
				k := PolicyKey6{IP6: t.IP6, Port: NetworkPort(port)}
				if !seen6[k] {
					seen6[k] = true
					out.V6 = append(out.V6, k)
				}
				continue
			}
			k := PolicyKey{IP: t.IP, Port: NetworkPort(port)}
			if !seen4[k] {
				seen4[k] = true
				out.V4 = append(out.V4, k)
			}
		}
	}
	// Reconcile the freshly resolved L4 set against the previous one. A
	// vanished destination is kept for one grace window so applications with
	// a cached DNS answer (or an in-flight reconnect to the old ClusterIP)
	// still go through the sidecar; a reappearing destination leaves the
	// retired set immediately.
	r.mu.Lock()
	r.ensureState()
	r.cache = cache
	now := time.Now()
	current4 := make(map[PolicyKey]bool, len(out.V4))
	for _, k := range out.V4 {
		current4[k] = true
	}
	current6 := make(map[PolicyKey6]bool, len(out.V6))
	for _, k := range out.V6 {
		current6[k] = true
	}
	for k := range r.active4 {
		if !current4[k] {
			if _, ok := r.retired4[k]; !ok {
				r.retired4[k] = now
			}
		}
	}
	for k := range r.active6 {
		if !current6[k] {
			if _, ok := r.retired6[k]; !ok {
				r.retired6[k] = now
			}
		}
	}
	for k := range current4 {
		delete(r.retired4, k)
	}
	for k := range current6 {
		delete(r.retired6, k)
	}
	for k, at := range r.retired4 {
		if r.grace == 0 || now.Sub(at) >= r.grace {
			delete(r.retired4, k)
		}
	}
	for k, at := range r.retired6 {
		if r.grace == 0 || now.Sub(at) >= r.grace {
			delete(r.retired6, k)
		}
	}
	effective4 := make(map[PolicyKey]bool, len(current4)+len(r.retired4))
	for k := range current4 {
		effective4[k] = true
	}
	for k := range r.retired4 {
		effective4[k] = true
	}
	effective6 := make(map[PolicyKey6]bool, len(current6)+len(r.retired6))
	for k := range current6 {
		effective6[k] = true
	}
	for k := range r.retired6 {
		effective6[k] = true
	}
	if !sameSet4(r.effective4, effective4) || !sameSet6(r.effective6, effective6) {
		r.changes++
		r.lastChange = now
	}
	r.active4, r.active6 = current4, current6
	r.effective4, r.effective6 = effective4, effective6
	for k := range effective4 {
		if !current4[k] {
			out.V4 = append(out.V4, k)
		}
	}
	for k := range effective6 {
		if !current6[k] {
			out.V6 = append(out.V6, k)
		}
	}
	r.mu.Unlock()
	sort.Slice(out.V4, func(i, j int) bool {
		if out.V4[i].IP != out.V4[j].IP {
			return out.V4[i].IP < out.V4[j].IP
		}
		return out.V4[i].Port < out.V4[j].Port
	})
	sort.Slice(out.V6, func(i, j int) bool {
		if c := strings.Compare(string(out.V6[i].IP6[:]), string(out.V6[j].IP6[:])); c != 0 {
			return c < 0
		}
		return out.V6[i].Port < out.V6[j].Port
	})
	if len(out.V4) == 0 && len(out.V6) == 0 && len(unresolved) > 0 {
		return out, fmt.Errorf("no trace targets resolved (%d unresolved services)", len(unresolved))
	}
	return out, nil
}

// ensureState initialises churn-tracking maps for resolvers built with a
// struct literal (tests, embedding code) instead of NewTraceResolver.
// Callers must hold r.mu.
func (r *TraceResolver) ensureState() {
	if r.cache == nil {
		r.cache = map[string][]ServiceTarget{}
	}
	if r.active4 == nil {
		r.active4 = map[PolicyKey]bool{}
	}
	if r.active6 == nil {
		r.active6 = map[PolicyKey6]bool{}
	}
	if r.retired4 == nil {
		r.retired4 = map[PolicyKey]time.Time{}
	}
	if r.retired6 == nil {
		r.retired6 = map[PolicyKey6]time.Time{}
	}
	if r.effective4 == nil {
		r.effective4 = map[PolicyKey]bool{}
	}
	if r.effective6 == nil {
		r.effective6 = map[PolicyKey6]bool{}
	}
}

func sameSet4(a, b map[PolicyKey]bool) bool {
	if len(a) != len(b) {
		return false
	}
	for k := range a {
		if !b[k] {
			return false
		}
	}
	return true
}

func sameSet6(a, b map[PolicyKey6]bool) bool {
	if len(a) != len(b) {
		return false
	}
	for k := range a {
		if !b[k] {
			return false
		}
	}
	return true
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
	seen := map[string]bool{}
	for _, candidate := range ips {
		t, ok := ipToTarget(candidate, 0)
		if !ok {
			continue
		}
		key := string(t.IP6[:])
		if !t.V6 {
			key = fmt.Sprintf("%d", t.IP)
		}
		if seen[key] {
			continue
		}
		seen[key] = true
		out = append(out, t)
	}
	return out
}
