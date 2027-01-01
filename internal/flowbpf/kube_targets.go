// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package flowbpf

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strings"
	"sync"
	"time"
)

// ErrServiceNotFound is returned when a name is not a Kubernetes Service in
// this cluster (ExternalName services returned by DNS, raw IPs, names from a
// different cluster). Callers should fall back to DNS resolution.
var ErrServiceNotFound = errors.New("kubernetes service not found")

// ServiceTarget is one L4 destination of a Kubernetes Service. Port == 0 means
// "use the service port from routes-k8s"; a non-zero Port is the endpoint
// (targetPort) learned from an EndpointSlice for a headless Service. V6 selects
// IP6 (network-order 16 bytes) instead of IP (bpf_sock_addr.user_ip4 layout).
type ServiceTarget struct {
	IP   uint32
	IP6  [16]byte
	V6   bool
	Port uint16
}

func ipToTarget(ip net.IP, port uint16) (ServiceTarget, bool) {
	if v4 := ip.To4(); v4 != nil {
		v, _ := IPv4(v4.String())
		return ServiceTarget{IP: v, Port: port}, true
	}
	if v6 := ip.To16(); v6 != nil {
		var t ServiceTarget
		copy(t.IP6[:], v6)
		t.V6, t.Port = true, port
		return t, true
	}
	return ServiceTarget{}, false
}

// ServiceResolver turns the service names used by application code into the
// numeric L4 destinations that cgroup/connect4 can match on.
type ServiceResolver interface {
	Resolve(ctx context.Context, service string) ([]ServiceTarget, error)
}

// KubeServiceResolver resolves names from the Kubernetes API instead of DNS.
// This is the authoritative source for "service name -> ClusterIP": it cannot
// diverge from the address the application resolved via its own resolv.conf,
// and it also covers headless Services (Pod IPs from EndpointSlices).
type KubeServiceResolver struct {
	base      string
	token     string
	namespace string
	client    *http.Client

	watchClient *http.Client

	mu             sync.Mutex
	services       map[string][]ServiceTarget
	cachedAt       time.Time
	cacheTTL       time.Duration
	lastError      error
	watchEvents    uint64
	lastWatchEvent time.Time
	changes        chan struct{}
}

// NewKubeServiceResolver builds a resolver from the standard in-cluster
// service account credentials.
func NewKubeServiceResolver(useInCluster bool) (*KubeServiceResolver, error) {
	r := &KubeServiceResolver{
		namespace:   "default",
		client:      &http.Client{Timeout: 5 * time.Second},
		watchClient: &http.Client{}, // streaming watch must not have a request timeout
		cacheTTL:    10 * time.Second,
		services:    map[string][]ServiceTarget{},
		changes:     make(chan struct{}, 1),
	}
	if !useInCluster {
		return r, nil
	}
	host, port := os.Getenv("KUBERNETES_SERVICE_HOST"), os.Getenv("KUBERNETES_SERVICE_PORT")
	if host == "" {
		return nil, fmt.Errorf("KUBERNETES_SERVICE_HOST is unset")
	}
	if port == "" {
		port = "443"
	}
	r.base = "https://" + host + ":" + port
	token, err := os.ReadFile("/var/run/secrets/kubernetes.io/serviceaccount/token")
	if err != nil {
		return nil, fmt.Errorf("read service account token: %w", err)
	}
	r.token = strings.TrimSpace(string(token))
	ca, err := os.ReadFile("/var/run/secrets/kubernetes.io/serviceaccount/ca.crt")
	if err != nil {
		return nil, fmt.Errorf("read service account CA: %w", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(ca) {
		return nil, fmt.Errorf("service account CA is invalid")
	}
	transport := &http.Transport{TLSClientConfig: &tls.Config{RootCAs: pool}}
	r.client.Transport = transport
	r.watchClient.Transport = transport
	if ns, err := os.ReadFile("/var/run/secrets/kubernetes.io/serviceaccount/namespace"); err == nil {
		if v := strings.TrimSpace(string(ns)); v != "" {
			r.namespace = v
		}
	}
	return r, nil
}

// SetAPI configures a custom API endpoint (used in tests and for out-of-cluster runs).
func (r *KubeServiceResolver) SetAPI(base, token string, client *http.Client) {
	r.base = strings.TrimRight(base, "/")
	r.token = token
	if client != nil {
		r.client = client
		r.watchClient.Transport = client.Transport
	}
}

// Changes is signalled whenever the Kubernetes watch observes a Service or
// EndpointSlice change, i.e. whenever a service name -> IP mapping may have
// moved. The channel is buffered with size 1 so bursts coalesce naturally.
func (r *KubeServiceResolver) Changes() <-chan struct{} { return r.changes }

// Invalidate forces the next Resolve to reload the API snapshot immediately.
func (r *KubeServiceResolver) Invalidate() {
	r.mu.Lock()
	r.cachedAt = time.Time{}
	r.mu.Unlock()
	select {
	case r.changes <- struct{}{}:
	default:
	}
}

// WatchEvents counts the Service/EndpointSlice watch events observed.
func (r *KubeServiceResolver) WatchEvents() uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.watchEvents
}

// LastWatchEvent reports when the watch last signalled a change.
func (r *KubeServiceResolver) LastWatchEvent() time.Time {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.lastWatchEvent
}

// SnapshotAge reports how old the authoritative name -> IP snapshot is.
func (r *KubeServiceResolver) SnapshotAge() time.Duration {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.cachedAt.IsZero() {
		return -1
	}
	return time.Since(r.cachedAt)
}

func (r *KubeServiceResolver) noteWatchEvent() {
	r.mu.Lock()
	r.watchEvents++
	r.lastWatchEvent = time.Now()
	r.cachedAt = time.Time{}
	r.mu.Unlock()
	select {
	case r.changes <- struct{}{}:
	default:
	}
}

func (r *KubeServiceResolver) get(ctx context.Context, path string, out any) error {
	if r.base == "" {
		return fmt.Errorf("kubernetes API is not configured")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, r.base+path, nil)
	if err != nil {
		return err
	}
	if r.token != "" {
		req.Header.Set("Authorization", "Bearer "+r.token)
	}
	resp, err := r.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("GET %s: HTTP %d", path, resp.StatusCode)
	}
	return json.NewDecoder(resp.Body).Decode(out)
}

type kubeServiceList struct {
	Items []struct {
		Metadata struct {
			Name      string `json:"name"`
			Namespace string `json:"namespace"`
		} `json:"metadata"`
		Spec struct {
			ClusterIP  string   `json:"clusterIP"`
			ClusterIPs []string `json:"clusterIPs"`
			Type       string   `json:"type"`
			External   string   `json:"externalName"`
		} `json:"spec"`
	} `json:"items"`
}

type kubeEndpointSliceList struct {
	Items []struct {
		Endpoints []struct {
			Addresses []string `json:"addresses"`
		} `json:"endpoints"`
		Ports []struct {
			Port *int32 `json:"port"`
		} `json:"ports"`
	} `json:"items"`
}

// NormalizeServiceKey converts a routes-k8s service name (FQDN, ns-qualified
// short name, bare short name, or raw IP) into a cluster-local "ns/name" key.
// A raw IP yields "" because it is already an L4 destination.
func NormalizeServiceKey(service, defaultNamespace string) string {
	s := strings.TrimSuffix(strings.ToLower(strings.TrimSpace(service)), ".")
	if s == "" {
		return ""
	}
	if net.ParseIP(s) != nil {
		return ""
	}
	ns := defaultNamespace
	if ns == "" {
		ns = "default"
	}
	parts := strings.Split(s, ".")
	switch {
	case strings.HasSuffix(s, ".svc.cluster.local") && len(parts) >= 5:
		// name.namespace.svc.cluster.local
		return parts[1] + "/" + parts[0]
	case strings.HasSuffix(s, ".svc.cluster") && len(parts) >= 4:
		return parts[1] + "/" + parts[0]
	case strings.HasSuffix(s, ".svc") && len(parts) >= 2:
		return ns + "/" + parts[0]
	case len(parts) == 2:
		// name.namespace (Kubernetes search-path form)
		return parts[1] + "/" + parts[0]
	default:
		return ns + "/" + parts[0]
	}
}

// Refresh reloads the Service/EndpointSlice snapshot. A failed refresh keeps
// the previous snapshot so a transient API outage cannot empty the trace set.
func (r *KubeServiceResolver) Refresh(ctx context.Context) error {
	var list kubeServiceList
	if err := r.get(ctx, "/api/v1/services", &list); err != nil {
		r.mu.Lock()
		r.lastError = err
		r.mu.Unlock()
		return err
	}
	r.mu.Lock()
	previous := make(map[string][]ServiceTarget, len(r.services))
	for k, v := range r.services {
		previous[k] = append([]ServiceTarget(nil), v...)
	}
	r.mu.Unlock()
	out := make(map[string][]ServiceTarget, len(list.Items))
	partial := false
	for _, svc := range list.Items {
		key := svc.Metadata.Namespace + "/" + svc.Metadata.Name
		ips := svc.Spec.ClusterIPs
		if len(ips) == 0 {
			ips = []string{svc.Spec.ClusterIP}
		}
		if svc.Spec.Type == "ExternalName" {
			continue // no in-cluster L4 address; DNS fallback handles it
		}
		var targets []ServiceTarget
		for _, raw := range ips {
			if raw == "" || raw == "None" {
				continue
			}
			if t, ok := ipToTarget(net.ParseIP(raw), 0); ok {
				targets = append(targets, t)
			}
		}
		if svc.Spec.ClusterIP == "None" {
			// Headless Service: DNS returns Pod IPs, so read EndpointSlices
			// (and the endpoint/target port) instead of a ClusterIP.
			targets = r.endpointTargets(ctx, svc.Metadata.Namespace, svc.Metadata.Name)
			if len(targets) == 0 {
				// A failed EndpointSlice query must not silently drop a
				// headless Service from the snapshot: keep its last good IPs.
				targets = previous[key]
				partial = true
			}
		}
		if len(targets) > 0 {
			out[key] = targets
		}
	}
	if len(out) == 0 && len(previous) > 0 {
		err := fmt.Errorf("service snapshot empty; keeping %d last good services", len(previous))
		r.mu.Lock()
		r.lastError = err
		r.cachedAt = time.Time{} // retry on the next Resolve
		r.mu.Unlock()
		return err
	}
	r.mu.Lock()
	r.services = out
	if partial {
		// Retry the incomplete headless lookups on the next Resolve, but keep
		// the snapshot we just built so the IPv4/IPv6 trace maps stay usable.
		r.cachedAt = time.Time{}
		r.lastError = fmt.Errorf("partial service snapshot (EndpointSlice lookup failed)")
	} else {
		r.cachedAt = time.Now()
		r.lastError = nil
	}
	r.mu.Unlock()
	return nil
}

func (r *KubeServiceResolver) endpointTargets(ctx context.Context, namespace, name string) []ServiceTarget {
	var list kubeEndpointSliceList
	path := "/apis/discovery.k8s.io/v1/namespaces/" + namespace +
		"/endpointslices?labelSelector=" + url.QueryEscape("kubernetes.io/service-name="+name)
	if err := r.get(ctx, path, &list); err != nil {
		return nil
	}
	var port uint16
	for _, slice := range list.Items {
		for _, p := range slice.Ports {
			if p.Port != nil && *p.Port > 0 && *p.Port < 65536 && port == 0 {
				port = uint16(*p.Port)
			}
		}
	}
	var out []ServiceTarget
	for _, slice := range list.Items {
		for _, ep := range slice.Endpoints {
			for _, addr := range ep.Addresses {
				if t, ok := ipToTarget(net.ParseIP(addr), port); ok {
					out = append(out, t)
				}
			}
		}
	}
	return out
}

// Resolve returns all L4 destinations of the named Service. The snapshot is
// refreshed at most once per cacheTTL so the periodic guard refresh stays cheap.
func (r *KubeServiceResolver) Resolve(ctx context.Context, service string) ([]ServiceTarget, error) {
	key := NormalizeServiceKey(service, r.namespace)
	if key == "" {
		return nil, ErrServiceNotFound
	}
	r.mu.Lock()
	fresh := time.Since(r.cachedAt) < r.cacheTTL
	r.mu.Unlock()
	if !fresh {
		if err := r.Refresh(ctx); err != nil {
			// Fall through to the last good snapshot below.
			_ = err
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	targets, ok := r.services[key]
	if !ok || len(targets) == 0 {
		return nil, ErrServiceNotFound
	}
	return append([]ServiceTarget(nil), targets...), nil
}

// Services returns the currently known "ns/name" keys, sorted.
func (r *KubeServiceResolver) Services() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]string, 0, len(r.services))
	for k := range r.services {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// Watch streams Service and EndpointSlice events until ctx is cancelled. Any
// ADDED/MODIFIED/DELETED event invalidates the cached snapshot and signals
// Changes, so a Service recreation (new ClusterIP) or a headless Pod restart
// (new endpoint IP) is picked up without waiting for the cache TTL. The
// existing polling TTL remains as a safety net for missed watch events.
func (r *KubeServiceResolver) Watch(ctx context.Context) {
	r.mu.Lock()
	if r.changes == nil {
		r.changes = make(chan struct{}, 1)
	}
	if r.watchClient == nil {
		r.watchClient = &http.Client{Transport: r.client.Transport}
	}
	r.mu.Unlock()
	paths := []string{
		"/api/v1/services?watch=true&allowWatchBookmarks=true&timeoutSeconds=300",
		"/apis/discovery.k8s.io/v1/endpointslices?watch=true&allowWatchBookmarks=true&timeoutSeconds=300",
	}
	var wg sync.WaitGroup
	for _, path := range paths {
		wg.Add(1)
		go func(p string) {
			defer wg.Done()
			r.watchLoop(ctx, p)
		}(path)
	}
	wg.Wait()
}

func (r *KubeServiceResolver) watchLoop(ctx context.Context, path string) {
	backoff := time.Second
	for ctx.Err() == nil {
		err := r.watchOnce(ctx, path)
		if ctx.Err() != nil {
			return
		}
		if err != nil && !errors.Is(err, io.EOF) {
			log.Printf("kubernetes watch %s: %v (retry in %s)", path, err, backoff)
		} else {
			backoff = time.Second
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		if backoff < 10*time.Second {
			backoff *= 2
		}
	}
}

func (r *KubeServiceResolver) watchOnce(ctx context.Context, path string) error {
	if r.base == "" {
		return fmt.Errorf("kubernetes API is not configured")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, r.base+path, nil)
	if err != nil {
		return err
	}
	if r.token != "" {
		req.Header.Set("Authorization", "Bearer "+r.token)
	}
	resp, err := r.watchClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("GET %s: HTTP %d", path, resp.StatusCode)
	}
	dec := json.NewDecoder(resp.Body)
	for {
		var ev struct {
			Type string `json:"type"`
		}
		if err := dec.Decode(&ev); err != nil {
			return err
		}
		if ev.Type == "" || ev.Type == "BOOKMARK" {
			continue
		}
		r.noteWatchEvent()
	}
}
