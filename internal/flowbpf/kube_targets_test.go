// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package flowbpf

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
)

func TestNormalizeServiceKey(t *testing.T) {
	cases := map[string]string{
		"info-service.default.svc.cluster.local":  "default/info-service",
		"INFO-SERVICE.DEFAULT.SVC.CLUSTER.LOCAL.": "default/info-service",
		"info-service.default.svc.cluster":        "default/info-service",
		"info-service.default.svc":                "prod/info-service",
		"info-service.default":                    "default/info-service",
		"info-service":                            "prod/info-service",
		"10.107.206.135":                          "",
		"":                                        "",
	}
	for in, want := range cases {
		if got := NormalizeServiceKey(in, "prod"); got != want {
			t.Errorf("NormalizeServiceKey(%q) = %q, want %q", in, got, want)
		}
	}
}

// fakeKubeAPI serves a Service list plus EndpointSlices for a headless Service.
type fakeKubeAPI struct {
	mu        sync.Mutex
	clusterIP string
}

func (f *fakeKubeAPI) handler(t *testing.T) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		clusterIP := f.clusterIP
		f.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/v1/services":
			_, _ = fmt.Fprintf(w, `{"items":[
			  {"metadata":{"name":"info-service","namespace":"default"},"spec":{"clusterIP":%q,"clusterIPs":[%q],"type":"ClusterIP"}},
			  {"metadata":{"name":"headless-svc","namespace":"default"},"spec":{"clusterIP":"None","clusterIPs":["None"],"type":"ClusterIP"}},
			  {"metadata":{"name":"external-svc","namespace":"default"},"spec":{"clusterIP":"","type":"ExternalName","externalName":"example.com"}}
			]}`, clusterIP, clusterIP)
		case "/apis/discovery.k8s.io/v1/namespaces/default/endpointslices":
			if r.URL.Query().Get("labelSelector") != "kubernetes.io/service-name=headless-svc" {
				_, _ = fmt.Fprint(w, `{"items":[]}`)
				return
			}
			_, _ = fmt.Fprint(w, `{"items":[{"endpoints":[{"addresses":["10.1.2.3"]},{"addresses":["10.1.2.4"]}],"ports":[{"port":9090}]}]}`)
		default:
			http.NotFound(w, r)
		}
	})
}

func TestKubeServiceResolver(t *testing.T) {
	f := &fakeKubeAPI{clusterIP: "10.107.206.135"}
	srv := httptest.NewServer(f.handler(t))
	defer srv.Close()
	r := &KubeServiceResolver{namespace: "default", client: srv.Client(), cacheTTL: 0, services: map[string][]ServiceTarget{}}
	r.SetAPI(srv.URL, "", nil)

	info, err := r.Resolve(context.Background(), "info-service.default.svc.cluster.local")
	if err != nil || len(info) != 1 || info[0].Port != 0 {
		t.Fatalf("ClusterIP resolve = %+v, %v", info, err)
	}
	wantIP, _ := IPv4("10.107.206.135")
	if info[0].IP != wantIP {
		t.Fatalf("ClusterIP = %x, want %x", info[0].IP, wantIP)
	}

	headless, err := r.Resolve(context.Background(), "headless-svc.default")
	if err != nil || len(headless) != 2 {
		t.Fatalf("headless resolve = %+v, %v", headless, err)
	}
	for _, target := range headless {
		if target.Port != 9090 {
			t.Fatalf("headless target port = %d, want endpoint port 9090", target.Port)
		}
	}

	if _, err := r.Resolve(context.Background(), "external-svc"); !errors.Is(err, ErrServiceNotFound) {
		t.Fatalf("ExternalName should fall back to DNS, got %v", err)
	}
	got := r.Services()
	if len(got) != 2 || got[0] != "default/headless-svc" || got[1] != "default/info-service" {
		t.Fatalf("Services() = %v", got)
	}
}

func TestTraceResolverUsesKubeAPIAndRefreshes(t *testing.T) {
	f := &fakeKubeAPI{clusterIP: "10.107.206.135"}
	srv := httptest.NewServer(f.handler(t))
	defer srv.Close()
	kube := &KubeServiceResolver{namespace: "default", client: srv.Client(), cacheTTL: 0, services: map[string][]ServiceTarget{}}
	kube.SetAPI(srv.URL, "", nil)

	r := &TraceResolver{cache: map[string][]ServiceTarget{}, svcResolve: kube}
	r.lookup = func(_ context.Context, host string) ([]net.IP, error) {
		if host == "external-svc" {
			return []net.IP{net.ParseIP("203.0.113.5")}, nil
		}
		// Multiple A records must all be covered, not just the first.
		if host == "multi-svc.default.svc.cluster.local" {
			return []net.IP{net.ParseIP("10.9.9.1"), net.ParseIP("10.9.9.2")}, nil
		}
		return nil, &net.DNSError{Err: "no such host", Name: host, IsNotFound: true}
	}
	r.services = []TraceService{
		{Service: "info-service.default.svc.cluster.local", Port: 8080},
		{Service: "headless-svc.default", Port: 8080},
		{Service: "external-svc", Port: 80},
		{Service: "multi-svc.default.svc.cluster.local", Port: 8080},
	}
	if r.Source() != "kubernetes" {
		t.Fatal("expected Kubernetes Service API source")
	}

	got, err := r.Targets(context.Background())
	if err != nil {
		t.Fatalf("Targets: %v", err)
	}
	// 1 ClusterIP + 2 headless endpoints + 1 ExternalName + 2 DNS A records.
	if len(got) != 6 {
		t.Fatalf("got %d targets %+v, want 6", len(got), got)
	}
	assertHas := func(ip string, port uint16) {
		v, _ := IPv4(ip)
		k := PolicyKey{IP: v, Port: NetworkPort(port)}
		for _, g := range got {
			if g == k {
				return
			}
		}
		t.Fatalf("missing target %s:%d in %+v", ip, port, got)
	}
	assertHas("10.107.206.135", 8080)
	assertHas("10.1.2.3", 9090)
	assertHas("10.1.2.4", 9090)
	assertHas("203.0.113.5", 80)
	assertHas("10.9.9.1", 8080)
	assertHas("10.9.9.2", 8080)

	// A recreated Service (new ClusterIP) must replace the stale target.
	f.mu.Lock()
	f.clusterIP = "10.107.206.200"
	f.mu.Unlock()
	got, err = r.Targets(context.Background())
	if err != nil {
		t.Fatalf("Targets after refresh: %v", err)
	}
	assertHas = func(ip string, port uint16) {
		v, _ := IPv4(ip)
		k := PolicyKey{IP: v, Port: NetworkPort(port)}
		for _, g := range got {
			if g == k {
				return
			}
		}
		t.Fatalf("missing target %s:%d in %+v", ip, port, got)
	}
	assertHas("10.107.206.200", 8080)
	old, _ := IPv4("10.107.206.135")
	for _, g := range got {
		if g.IP == old {
			t.Fatalf("stale ClusterIP still present after refresh: %+v", got)
		}
	}

	// An API outage must retain the last good set instead of emptying the map.
	srv.Close()
	got, err = r.Targets(context.Background())
	if err != nil {
		t.Fatalf("Targets during API outage: %v", err)
	}
	assertHas("10.107.206.200", 8080)
}

func TestTraceResolverDualStack(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/v1/services":
			_, _ = fmt.Fprint(w, `{"items":[
			  {"metadata":{"name":"dual-svc","namespace":"default"},"spec":{"clusterIP":"10.107.206.135","clusterIPs":["10.107.206.135","fd00:10:244::5"],"type":"ClusterIP"}},
			  {"metadata":{"name":"headless-svc","namespace":"default"},"spec":{"clusterIP":"None","clusterIPs":["None"],"type":"ClusterIP"}}
			]}`)
		case "/apis/discovery.k8s.io/v1/namespaces/default/endpointslices":
			_, _ = fmt.Fprint(w, `{"items":[{"endpoints":[{"addresses":["10.1.2.3"]},{"addresses":["fd00:10:244::99"]}],"ports":[{"port":9090}]}]}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	kube := &KubeServiceResolver{namespace: "default", client: srv.Client(), cacheTTL: 0, services: map[string][]ServiceTarget{}}
	kube.SetAPI(srv.URL, "", nil)
	r := &TraceResolver{cache: map[string][]ServiceTarget{}, svcResolve: kube}
	r.services = []TraceService{
		{Service: "dual-svc.default.svc.cluster.local", Port: 8080},
		{Service: "headless-svc.default", Port: 8080},
	}
	d, err := r.Resolve(context.Background())
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if len(d.V4) != 2 || len(d.V6) != 2 {
		t.Fatalf("V4=%+v V6=%+v, want 2 each", d.V4, d.V6)
	}
	v6A, _ := IPv6("fd00:10:244::5")
	v6B, _ := IPv6("fd00:10:244::99")
	want := map[PolicyKey6]bool{
		{IP6: v6A, Port: NetworkPort(8080)}: true,
		{IP6: v6B, Port: NetworkPort(9090)}: true,
	}
	for _, k := range d.V6 {
		if !want[k] {
			t.Fatalf("unexpected IPv6 trace target %+v", k)
		}
		delete(want, k)
	}
	if len(want) != 0 {
		t.Fatalf("missing IPv6 trace targets: %+v", want)
	}
}
