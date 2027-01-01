// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package flowbpf

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

// churnAPI serves a Service list whose ClusterIP can change, plus a long-lived
// watch stream that emits one event per change. Both watch paths block after
// emitting so the watch loop does not spin in a reconnect cycle.
type churnAPI struct {
	mu        sync.Mutex
	clusterIP string
	failEPS   bool
	events    chan string
}

func (f *churnAPI) handler(t *testing.T) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		clusterIP, failEPS := f.clusterIP, f.failEPS
		f.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Query().Get("watch") == "true" {
			select {
			case ev := <-f.events:
				_, _ = fmt.Fprintf(w, "{\"type\":%q,\"object\":{}}\n", ev)
				w.(http.Flusher).Flush()
			case <-r.Context().Done():
				return
			}
			<-r.Context().Done()
			return
		}
		switch r.URL.Path {
		case "/api/v1/services":
			_, _ = fmt.Fprintf(w, `{"items":[
			  {"metadata":{"name":"info-service","namespace":"default"},"spec":{"clusterIP":%q,"clusterIPs":[%q],"type":"ClusterIP"}},
			  {"metadata":{"name":"headless-svc","namespace":"default"},"spec":{"clusterIP":"None","clusterIPs":["None"],"type":"ClusterIP"}}
			]}`, clusterIP, clusterIP)
		case "/apis/discovery.k8s.io/v1/namespaces/default/endpointslices":
			if failEPS {
				http.Error(w, "endpointslice unavailable", http.StatusServiceUnavailable)
				return
			}
			_, _ = fmt.Fprint(w, `{"items":[{"endpoints":[{"addresses":["10.1.2.3"]},{"addresses":["10.1.2.4"]}],"ports":[{"port":9090}]}]}`)
		default:
			http.NotFound(w, r)
		}
	})
}

func (f *churnAPI) setIP(ip string) {
	f.mu.Lock()
	f.clusterIP = ip
	f.mu.Unlock()
}

func (f *churnAPI) emit(ev string) {
	f.events <- ev
}

func newChurnKube(t *testing.T, ttl time.Duration) (*KubeServiceResolver, *churnAPI, *httptest.Server) {
	t.Helper()
	f := &churnAPI{clusterIP: "10.107.206.135", events: make(chan string, 4)}
	srv := httptest.NewServer(f.handler(t))
	kube := &KubeServiceResolver{
		namespace: "default", client: srv.Client(), cacheTTL: ttl,
		services: map[string][]ServiceTarget{}, changes: make(chan struct{}, 1),
	}
	kube.SetAPI(srv.URL, "", nil)
	return kube, f, srv
}

// A Service recreation emits a watch event; the snapshot must be invalidated
// immediately so the next Resolve reloads the new ClusterIP instead of waiting
// for the cache TTL.
func TestKubeWatchInvalidatesSnapshot(t *testing.T) {
	kube, f, srv := newChurnKube(t, time.Hour)
	defer srv.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	first, err := kube.Resolve(ctx, "info-service")
	if err != nil {
		t.Fatalf("initial resolve: %v", err)
	}
	old, _ := IPv4("10.107.206.135")
	if len(first) != 1 || first[0].IP != old {
		t.Fatalf("initial targets = %+v", first)
	}
	if kube.SnapshotAge() < 0 {
		t.Fatal("expected a fresh snapshot after the first Resolve")
	}

	go kube.Watch(ctx)
	f.setIP("10.107.206.200")
	f.emit("MODIFIED")
	select {
	case <-kube.Changes():
	case <-time.After(3 * time.Second):
		t.Fatal("watch event did not signal Changes()")
	}
	if kube.WatchEvents() == 0 {
		t.Fatal("watch event was not counted")
	}
	if kube.SnapshotAge() != -1 {
		t.Fatalf("snapshot was not invalidated, age = %v", kube.SnapshotAge())
	}

	second, err := kube.Resolve(ctx, "info-service")
	if err != nil {
		t.Fatalf("resolve after watch event: %v", err)
	}
	changed, _ := IPv4("10.107.206.200")
	if len(second) != 1 || second[0].IP != changed {
		t.Fatalf("targets after Service recreation = %+v, want new ClusterIP", second)
	}
}

// A failed EndpointSlice query must not drop a headless Service's Pod IPs from
// the snapshot (a partial refresh keeps the last good per-service targets).
func TestPartialRefreshKeepsHeadlessTargets(t *testing.T) {
	kube, f, srv := newChurnKube(t, 0)
	defer srv.Close()
	ctx := context.Background()
	if err := kube.Refresh(ctx); err != nil {
		t.Fatalf("initial refresh: %v", err)
	}
	before, err := kube.Resolve(ctx, "headless-svc")
	if err != nil || len(before) != 2 {
		t.Fatalf("headless targets = %+v, %v", before, err)
	}
	f.mu.Lock()
	f.failEPS = true
	f.mu.Unlock()
	if err := kube.Refresh(ctx); err == nil {
		// Refresh itself succeeds (the Service list is fine), but it records a
		// partial-snapshot error and requests an early retry.
		t.Log("refresh succeeded with a partial snapshot")
	}
	after, err := kube.Resolve(ctx, "headless-svc")
	if err != nil || len(after) != 2 {
		t.Fatalf("headless targets after EndpointSlice failure = %+v, %v", after, err)
	}
	if kube.SnapshotAge() != -1 {
		t.Fatal("partial snapshot should force a retry on the next Resolve")
	}
}

// When a destination disappears it stays in the effective set for one grace
// window, covering applications that still hold the old DNS answer.
func TestTraceResolverGraceWindow(t *testing.T) {
	ip1, _ := IPv4("10.107.206.135")
	ip2, _ := IPv4("10.107.206.200")
	kube := &KubeServiceResolver{
		namespace: "default", cacheTTL: time.Hour,
		services: map[string][]ServiceTarget{"default/svc": {{IP: ip1}}},
		cachedAt: time.Now(), changes: make(chan struct{}, 1),
	}
	r := &TraceResolver{
		cache: map[string][]ServiceTarget{}, svcResolve: kube, grace: time.Hour,
		lookup: func(context.Context, string) ([]net.IP, error) { return nil, fmt.Errorf("no dns") },
	}
	r.services = []TraceService{{Service: "svc", Port: 8080}}
	ctx := context.Background()
	first, err := r.Resolve(ctx)
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	k1 := PolicyKey{IP: ip1, Port: NetworkPort(8080)}
	if len(first.V4) != 1 || first.V4[0] != k1 {
		t.Fatalf("first V4 = %+v", first.V4)
	}

	// Simulate a fresh Kube snapshot with a new ClusterIP for the Service.
	kube.mu.Lock()
	kube.services["default/svc"] = []ServiceTarget{{IP: ip2}}
	kube.cachedAt = time.Now()
	kube.mu.Unlock()
	second, err := r.Resolve(ctx)
	if err != nil {
		t.Fatalf("Resolve after IP change: %v", err)
	}
	k2 := PolicyKey{IP: ip2, Port: NetworkPort(8080)}
	has := func(d TraceDestinations, k PolicyKey) bool {
		for _, v := range d.V4 {
			if v == k {
				return true
			}
		}
		return false
	}
	if !has(second, k1) || !has(second, k2) {
		t.Fatalf("grace window should keep both old and new IP, got %+v", second.V4)
	}
	if r.RetiredTargets() != 1 {
		t.Fatalf("RetiredTargets() = %d, want 1", r.RetiredTargets())
	}
	if r.TargetChanges() == 0 || r.LastTargetChange().IsZero() {
		t.Fatal("target set change was not recorded")
	}

	r.SetGrace(0)
	third, err := r.Resolve(ctx)
	if err != nil {
		t.Fatalf("Resolve after grace disabled: %v", err)
	}
	if has(third, k1) || !has(third, k2) {
		t.Fatalf("retired IP should be gone once grace is disabled, got %+v", third.V4)
	}
	if r.RetiredTargets() != 0 {
		t.Fatalf("RetiredTargets() = %d, want 0", r.RetiredTargets())
	}
}

func TestInvalidateSignalsOnce(t *testing.T) {
	kube := &KubeServiceResolver{changes: make(chan struct{}, 1)}
	kube.Invalidate()
	kube.Invalidate()
	select {
	case <-kube.Changes():
	default:
		t.Fatal("Invalidate did not signal Changes()")
	}
	select {
	case <-kube.Changes():
		t.Fatal("bursts should coalesce into a single signal")
	default:
	}
}
