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
// (targetPort) learned from an EndpointSlice for a headless Service.
type ServiceTarget struct {
	IP   uint32
	Port uint16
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

	mu        sync.Mutex
	services  map[string][]ServiceTarget
	cachedAt  time.Time
	cacheTTL  time.Duration
	lastError error
}

// NewKubeServiceResolver builds a resolver from the standard in-cluster
// service account credentials.
func NewKubeServiceResolver(useInCluster bool) (*KubeServiceResolver, error) {
	r := &KubeServiceResolver{
		namespace: "default",
		client:    &http.Client{Timeout: 5 * time.Second},
		cacheTTL:  10 * time.Second,
		services:  map[string][]ServiceTarget{},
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
	r.client.Transport = &http.Transport{TLSClientConfig: &tls.Config{RootCAs: pool}}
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
	out := make(map[string][]ServiceTarget, len(list.Items))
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
			if v4 := net.ParseIP(raw).To4(); v4 != nil {
				ip, _ := IPv4(v4.String())
				targets = append(targets, ServiceTarget{IP: ip})
			}
		}
		if svc.Spec.ClusterIP == "None" {
			// Headless Service: DNS returns Pod IPs, so read EndpointSlices
			// (and the endpoint/target port) instead of a ClusterIP.
			targets = r.endpointTargets(ctx, svc.Metadata.Namespace, svc.Metadata.Name)
		}
		if len(targets) > 0 {
			out[key] = targets
		}
	}
	r.mu.Lock()
	r.services = out
	r.cachedAt = time.Now()
	r.lastError = nil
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
				ip, _ := IPv4(addr)
				if ip == 0 {
					continue
				}
				out = append(out, ServiceTarget{IP: ip, Port: port})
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
