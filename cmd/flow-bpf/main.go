// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
// flow-bpf is an optional node-level agent that attaches the cgroup/connect4
// eBPF guard to the Kubernetes pods cgroup. It enforces (or observes) that
// business containers in Pods with a flow-agent sidecar reach downstream
// services through the pod-local proxy. In selective mode only destinations
// derived from routes-k8s are redirected; other connects go out directly.
// It exports per-Pod attribution metrics. It is not required for the
// /output/{tag} data plane: the Go
// flow-agent proxy works everywhere, including macOS Docker Desktop's Linux VM.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/vintagefelix/sigilflow/internal/configcenter"
	"github.com/vintagefelix/sigilflow/internal/flowbpf"
)

const (
	minKernelMajor = 5
	minKernelMinor = 10
)

// CheckLinuxSupport validates the kernel and cgroup requirements before
// loading the guard. Returns a human-readable reason when unsupported.
func CheckLinuxSupport() error {
	raw, err := os.ReadFile("/proc/sys/kernel/osrelease")
	if err != nil {
		return fmt.Errorf("read kernel version: %w", err)
	}
	release := strings.TrimSpace(string(raw))
	parts := strings.Split(release, ".")
	if len(parts) < 2 {
		return fmt.Errorf("unrecognized kernel release %q", release)
	}
	major, err1 := strconv.Atoi(parts[0])
	minor, err2 := strconv.Atoi(parts[1])
	if err1 != nil || err2 != nil {
		return fmt.Errorf("unrecognized kernel release %q", release)
	}
	if major < minKernelMajor || (major == minKernelMajor && minor < minKernelMinor) {
		return fmt.Errorf("kernel %s is older than 5.10; eBPF guard requires Linux >= 5.10", release)
	}
	if _, err := os.Stat("/sys/fs/cgroup/cgroup.controllers"); err != nil {
		return fmt.Errorf("cgroup v2 is required: %w", err)
	}
	if _, err := os.Stat("/sys/fs/bpf"); err != nil {
		return fmt.Errorf("bpffs must be mounted at /sys/fs/bpf: %w", err)
	}
	return nil
}

func parsePorts(raw string) ([]flowbpf.PolicyKey, error) {
	var out []flowbpf.PolicyKey
	for _, item := range strings.Split(raw, ",") {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		if ipStr, portStr, ok := strings.Cut(item, ":"); ok {
			ip, err := flowbpf.IPv4(ipStr)
			if err != nil {
				return nil, err
			}
			port, err := strconv.ParseUint(portStr, 10, 16)
			if err != nil {
				return nil, fmt.Errorf("invalid port %q: %w", portStr, err)
			}
			out = append(out, flowbpf.PolicyKey{IP: ip, Port: flowbpf.NetworkPort(uint16(port))})
			continue
		}
		port, err := strconv.ParseUint(item, 10, 16)
		if err != nil {
			return nil, fmt.Errorf("invalid port %q: %w", item, err)
		}
		out = append(out, flowbpf.PolicyKey{Port: flowbpf.NetworkPort(uint16(port))})
	}
	return out, nil
}

// parseIPv4 is kept for compatibility with callers in this package.
func parseIPv4(s string) uint32 {
	ip, err := flowbpf.IPv4(s)
	if err != nil {
		return 0
	}
	return ip
}

func escapeLabel(s string) string {
	r := strings.NewReplacer("\\", "\\\\", "\"", "\\\"", "\n", "\\n")
	return r.Replace(s)
}

func renderPrometheus(s flowbpf.Stats, subjects map[flowbpf.SubjectKey]uint64, resolver *flowbpf.CgroupResolver) string {
	var b strings.Builder
	b.WriteString("# HELP sigilflow_bpf_connects_total TCP connect() decisions by the cgroup/connect4 guard.\n")
	b.WriteString("# TYPE sigilflow_bpf_connects_total counter\n")
	fmt.Fprintf(&b, "sigilflow_bpf_connects_total{result=\"allowed\"} %d\n", s.Allowed)
	fmt.Fprintf(&b, "sigilflow_bpf_connects_total{result=\"missed\"} %d\n", s.Missed)
	fmt.Fprintf(&b, "sigilflow_bpf_connects_total{result=\"bypass\"} %d\n", s.Bypass)
	fmt.Fprintf(&b, "sigilflow_bpf_connects_total{result=\"direct\"} %d\n", s.Direct)
	b.WriteString("# HELP sigilflow_bpf_pod_connects_total TCP connect() decisions attributed to a Pod container.\n")
	b.WriteString("# TYPE sigilflow_bpf_pod_connects_total counter\n")
	type line struct {
		key string
		val uint64
	}
	lines := make([]line, 0, len(subjects))
	for k, v := range subjects {
		ns, pod, container, extra := "unknown", "unknown", "", ""
		if k.Comm != "" {
			extra = fmt.Sprintf(",comm=\"%s\"", escapeLabel(k.Comm))
		} else {
			extra = fmt.Sprintf(",cgroup_id=\"%d\"", k.CgroupID)
		}
		if resolver != nil {
			info, ok := flowbpf.PodInfo{}, false
			if k.Comm != "" {
				info, ok = resolver.LookupByComm(k.Comm)
			}
			if !ok && k.CgroupID > 0 {
				info, ok = resolver.Lookup(k.CgroupID)
			}
			if ok && info.Label() != "" {
				ns, pod, container = info.Namespace, info.Pod, info.Container
				extra = ""
			}
		}
		result := "allowed"
		switch k.Result {
		case flowbpf.StatMissed:
			result = "missed"
		case flowbpf.StatBypass:
			result = "bypass"
		case flowbpf.StatDirect:
			result = "direct"
		}
		label := fmt.Sprintf("namespace=\"%s\",pod=\"%s\",container=\"%s\",result=\"%s\"%s",
			escapeLabel(ns), escapeLabel(pod), escapeLabel(container), result, extra)
		lines = append(lines, line{label, v})
	}
	sort.Slice(lines, func(i, j int) bool { return lines[i].key < lines[j].key })
	for _, l := range lines {
		fmt.Fprintf(&b, "sigilflow_bpf_pod_connects_total{%s} %d\n", l.key, l.val)
	}
	return b.String()
}

type eventView struct {
	Namespace string `json:"namespace,omitempty"`
	Pod       string `json:"pod,omitempty"`
	Container string `json:"container,omitempty"`
	Comm      string `json:"comm,omitempty"`
	CgroupID  uint64 `json:"cgroup_id"`
	DestIP    string `json:"dest_ip"`
	DestPort  uint16 `json:"dest_port"`
	Result    string `json:"result"`
}

func formatDestIP(ip uint32) string {
	// user_ip4 is network byte order in memory on little-endian hosts.
	b := []byte{byte(ip), byte(ip >> 8), byte(ip >> 16), byte(ip >> 24)}
	return net.IP(b).String()
}

func formatDestPort(p uint32) uint16 {
	return uint16(p>>8) | uint16(p&0xff)<<8
}

func main() {
	cgroup := flag.String("cgroup", "", "cgroup v2 path covering the Pods on this node (auto-detected when empty)")
	enforce := flag.Bool("enforce", false, "enforce the allowlist (false = observe only)")
	allow := flag.String("allow-ports", "53,80,443,5432,8080,8848,9092,10000,18081,18090,30190", "comma-separated global TCP ports or IP:port pairs to allow")
	appAllow := flag.String("app-allow-ports", "53,8848,18070,9092", "comma-separated TCP ports or IP:port pairs allowed for managed app containers")
	redirect := flag.Bool("redirect", false, "transparently rewrite managed-app bypass connects to the local proxy and record original destinations")
	selective := flag.Bool("selective", false, "redirect only destinations derived from routes-k8s; other managed-app connects go direct")
	configURL := flag.String("config-center-url", "", "config center base URL serving routes-k8s (required by -selective)")
	configBackend := flag.String("config-backend", "", "config center backend: builtin/http or nacos (defaults to CONFIG_CENTER_BACKEND or builtin)")
	origDstMap := flag.String("orig-dst-map", "/sys/fs/bpf/sigilflow/orig_dst", "bpffs path to pin the socket-cookie original-destination map when -redirect is set")
	cgroupRoot := flag.String("cgroup-root", "/sys/fs/cgroup", "host cgroup v2 root used for cgroup ID to Pod resolution")
	hostProc := flag.String("host-proc", "/host/proc", "host /proc mount used to read container process comms")
	attr := flag.Bool("pod-attribution", true, "resolve cgroup IDs / comms to namespace/pod/container via the Kubernetes API")
	refresh := flag.Duration("refresh", 5*time.Second, "cgroup and Pod mapping refresh interval")
	health := flag.String("health", ":18082", "HTTP health address")
	flag.Parse()

	if err := CheckLinuxSupport(); err != nil {
		log.Printf("eBPF guard unavailable: %v", err)
		log.Printf("the Go flow-agent proxy still provides the full /output/{tag} data plane")
		return
	}
	cgroupPath := *cgroup
	if cgroupPath == "" {
		for _, candidate := range []string{
			"/sys/fs/cgroup/kubepods.slice",
			"/sys/fs/cgroup/kubepods",
			"/sys/fs/cgroup",
		} {
			if _, err := os.Stat(candidate); err == nil {
				cgroupPath = candidate
				break
			}
		}
	}
	if cgroupPath == "" {
		log.Fatal("could not find a cgroup v2 root; set -cgroup explicitly")
	}
	policy, err := parsePorts(*allow)
	if err != nil {
		log.Fatalf("invalid -allow-ports: %v", err)
	}
	appPolicy, err := parsePorts(*appAllow)
	if err != nil {
		log.Fatalf("invalid -app-allow-ports: %v", err)
	}
	// Managed app containers must always be able to reach their pod-local proxy.
	appPolicy = append(appPolicy,
		flowbpf.PolicyKey{IP: flowbpf.ProxyIP4, Port: flowbpf.ProxyPort},
	)
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	var resolver *flowbpf.CgroupResolver
	var initialCgroups []uint64
	var initialComms [][]byte
	if *attr {
		var err error
		resolver, err = flowbpf.NewCgroupResolver(*cgroupRoot, true)
		if err != nil {
			log.Printf("Pod attribution disabled: %v", err)
			resolver = nil
		} else {
			resolver.SetHostProc(*hostProc)
			if err := resolver.Refresh(); err != nil {
				log.Printf("initial cgroup/Pod mapping: %v", err)
			}
			initialCgroups = resolver.ManagedCgroupIDs()
			initialComms = resolver.ManagedComms()
		}
	}

	// Resolve the trace destination set before attaching the program so the
	// guard never starts with an empty map and silently lets traced calls
	// bypass the sidecar.
	var traceResolver *flowbpf.TraceResolver
	var initialTargets []flowbpf.PolicyKey
	if *selective {
		if *configURL == "" {
			log.Fatal("-selective requires -config-center-url (the routes-k8s source)")
		}
		traceResolver = flowbpf.NewTraceResolver(configcenter.ClientConfig{
			URL:         *configURL,
			BackendKind: *configBackend,
		})
		if kubeResolver, err := flowbpf.NewKubeServiceResolver(true); err != nil {
			log.Printf("Kubernetes Service resolution unavailable, falling back to DNS: %v", err)
		} else {
			traceResolver.SetServiceResolver(kubeResolver)
			log.Printf("using Kubernetes Service API for service name -> ClusterIP resolution")
		}
		go traceResolver.Watch(ctx)
		var err error
		initialTargets, err = traceResolver.Targets(ctx)
		if err != nil {
			log.Printf("initial trace targets unavailable: %v", err)
			initialTargets = nil
		}
	}

	opts := flowbpf.Options{
		Enforce: *enforce, Redirect: *redirect, Selective: *selective,
		TraceTargets: initialTargets,
	}
	guard, err := flowbpf.AttachWithOptions(cgroupPath, opts, policy, appPolicy, initialCgroups, initialComms)
	if err != nil {
		log.Fatalf("attach eBPF guard: %v", err)
	}
	defer guard.Close()
	if *redirect && *origDstMap != "" {
		if err := guard.PinOrigDst(*origDstMap); err != nil {
			log.Fatalf("pin original destination map: %v", err)
		}
		log.Printf("pinned original destination map to %s", *origDstMap)
	}
	log.Printf("attached cgroup/connect4 guard to %s (enforce=%v redirect=%v selective=%v trace_targets=%d global=%s app=%s)",
		cgroupPath, *enforce, *redirect, *selective, len(initialTargets), *allow, *appAllow)

	var eventMu sync.Mutex
	var recent []eventView
	refreshManaged := func() {
		if traceResolver != nil {
			targets, err := traceResolver.Targets(ctx)
			if err != nil {
				log.Printf("resolve trace targets: %v", err)
			} else if err := guard.SetTraceTargets(targets); err != nil {
				log.Printf("update trace targets: %v", err)
			}
		}
		if resolver == nil {
			return
		}
		if err := resolver.Refresh(); err != nil {
			log.Printf("refresh cgroup/Pod mapping: %v", err)
			return
		}
		ids := resolver.ManagedCgroupIDs()
		if err := guard.SetManagedCgroups(ids); err != nil {
			log.Printf("update managed cgroups: %v", err)
		}
		comms := resolver.ManagedComms()
		if err := guard.SetManagedComms(comms); err != nil {
			log.Printf("update managed comms: %v", err)
		}
		events, err := guard.ReadBypassEvents(128)
		if err == nil && len(events) > 0 {
			views := make([]eventView, 0, len(events))
			for _, e := range events {
				v := eventView{
					Comm:     e.Comm,
					CgroupID: e.CgroupID,
					DestIP:   formatDestIP(e.IP),
					DestPort: formatDestPort(e.Port),
					Result:   "bypass",
				}
				info, ok := resolver.LookupByComm(e.Comm)
				if !ok {
					info, ok = resolver.Lookup(e.CgroupID)
				}
				if ok {
					v.Namespace, v.Pod, v.Container = info.Namespace, info.Pod, info.Container
				}
				views = append(views, v)
			}
			eventMu.Lock()
			recent = append(views, recent...)
			if len(recent) > 100 {
				recent = recent[:100]
			}
			eventMu.Unlock()
		} else if err != nil {
			log.Printf("read bypass events: %v", err)
		}
	}
	refreshManaged()
	go func() {
		t := time.NewTicker(*refresh)
		defer t.Stop()
		for range t.C {
			refreshManaged()
		}
	}()

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		stats, err := guard.Stats()
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		targets, err := guard.TraceTargets()
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"status":"ok","guard":"cgroup/connect4","allowed":%d,"missed":%d,"bypass":%d,"direct":%d,"enforce":%v,"redirect":%v,"selective":%v,"trace_targets":%d}`,
			stats.Allowed, stats.Missed, stats.Bypass, stats.Direct, *enforce, *redirect, *selective, len(targets))
	})
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, _ *http.Request) {
		stats, err := guard.Stats()
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		subjects, err := guard.SubjectStats()
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		_, _ = w.Write([]byte(renderPrometheus(stats, subjects, resolver)))
	})
	mux.HandleFunc("GET /debug", func(w http.ResponseWriter, _ *http.Request) {
		comms, err := guard.ManagedComms()
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		targets, err := guard.TraceTargets()
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		source, svcs := "dns", []string{}
		if traceResolver != nil {
			source = traceResolver.Source()
			for _, s := range traceResolver.Services() {
				svcs = append(svcs, fmt.Sprintf("%s:%d", s.Service, s.Port))
			}
			sort.Strings(svcs)
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"managed_comms": comms, "trace_targets": len(targets),
			"trace_source": source, "trace_services": svcs,
		})
	})
	mux.HandleFunc("GET /targets", func(w http.ResponseWriter, _ *http.Request) {
		targets, err := guard.TraceTargets()
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		out := make([]map[string]any, 0, len(targets))
		for _, k := range targets {
			out = append(out, map[string]any{
				"dest_ip": formatDestIP(k.IP), "dest_port": formatDestPort(k.Port),
			})
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(out)
	})
	mux.HandleFunc("GET /events", func(w http.ResponseWriter, _ *http.Request) {
		eventMu.Lock()
		out := append([]eventView(nil), recent...)
		eventMu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(out)
	})
	srv := &http.Server{Addr: *health, Handler: mux}
	go func() {
		<-ctx.Done()
		_ = srv.Shutdown(context.Background())
	}()
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatalf("serve health: %v", err)
	}
}
