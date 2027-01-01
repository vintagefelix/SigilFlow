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

// staticTargets is the operator-supplied L4 trace set, kept separate from the
// routes-k8s set so it is never dropped when a Service disappears.
type staticTargets struct {
	v4 []flowbpf.PolicyKey
	v6 []flowbpf.PolicyKey6
}

func (s staticTargets) empty() bool { return len(s.v4) == 0 && len(s.v6) == 0 }

// parseStaticTraceTargets parses "IP:port" and "[IPv6]:port" entries. IPv6
// addresses must be bracketed (net.SplitHostPort), which keeps the port from
// being mistaken for the last hextet.
func parseStaticTraceTargets(raw string) (staticTargets, error) {
	var out staticTargets
	seen4 := map[flowbpf.PolicyKey]bool{}
	seen6 := map[flowbpf.PolicyKey6]bool{}
	for _, item := range strings.Split(raw, ",") {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		host, portStr, err := net.SplitHostPort(item)
		if err != nil {
			return out, fmt.Errorf("invalid trace target %q (want IP:port or [IPv6]:port): %w", item, err)
		}
		port, err := strconv.ParseUint(portStr, 10, 16)
		if err != nil || port == 0 {
			return out, fmt.Errorf("invalid trace target port in %q", item)
		}
		ip := net.ParseIP(host)
		if ip == nil {
			return out, fmt.Errorf("invalid trace target IP %q", host)
		}
		np := flowbpf.NetworkPort(uint16(port))
		if v4 := ip.To4(); v4 != nil {
			v, _ := flowbpf.IPv4(v4.String())
			k := flowbpf.PolicyKey{IP: v, Port: np}
			if !seen4[k] {
				seen4[k] = true
				out.v4 = append(out.v4, k)
			}
			continue
		}
		k := flowbpf.PolicyKey6{Port: np}
		copy(k.IP6[:], ip.To16())
		if !seen6[k] {
			seen6[k] = true
			out.v6 = append(out.v6, k)
		}
	}
	return out, nil
}

// mergeStaticTargets adds operator-pinned destinations to a resolved snapshot.
func mergeStaticTargets(d flowbpf.TraceDestinations, s staticTargets) flowbpf.TraceDestinations {
	seen4 := make(map[flowbpf.PolicyKey]bool, len(d.V4))
	for _, k := range d.V4 {
		seen4[k] = true
	}
	seen6 := make(map[flowbpf.PolicyKey6]bool, len(d.V6))
	for _, k := range d.V6 {
		seen6[k] = true
	}
	for _, k := range s.v4 {
		if !seen4[k] {
			seen4[k] = true
			d.V4 = append(d.V4, k)
		}
	}
	for _, k := range s.v6 {
		if !seen6[k] {
			seen6[k] = true
			d.V6 = append(d.V6, k)
		}
	}
	return d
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

// renderChurnMetrics exposes how the service IP -> BPF map reconciliation is
// behaving: how often the trace set changed, whether the Kubernetes watch is
// delivering events, and how fresh the authoritative snapshot is.
func renderChurnMetrics(trace *flowbpf.TraceResolver, kube *flowbpf.KubeServiceResolver) string {
	var b strings.Builder
	if trace != nil {
		fmt.Fprintf(&b, "# HELP sigilflow_bpf_trace_target_changes_total Effective IPv4/IPv6 trace target set changes.\n"+
			"# TYPE sigilflow_bpf_trace_target_changes_total counter\n"+
			"sigilflow_bpf_trace_target_changes_total %d\n", trace.TargetChanges())
		fmt.Fprintf(&b, "# HELP sigilflow_bpf_trace_target_grace_seconds Seconds a retired destination stays in the trace maps.\n"+
			"# TYPE sigilflow_bpf_trace_target_grace_seconds gauge\n"+
			"sigilflow_bpf_trace_target_grace_seconds %g\n", trace.Grace().Seconds())
		fmt.Fprintf(&b, "# HELP sigilflow_bpf_trace_target_retired Destinations kept alive by the grace window.\n"+
			"# TYPE sigilflow_bpf_trace_target_retired gauge\n"+
			"sigilflow_bpf_trace_target_retired %d\n", trace.RetiredTargets())
	}
	if kube != nil {
		fmt.Fprintf(&b, "# HELP sigilflow_bpf_kube_watch_events_total Service/EndpointSlice watch events observed.\n"+
			"# TYPE sigilflow_bpf_kube_watch_events_total counter\n"+
			"sigilflow_bpf_kube_watch_events_total %d\n", kube.WatchEvents())
		fmt.Fprintf(&b, "# HELP sigilflow_bpf_kube_snapshot_age_seconds Age of the Kube Service/EndpointSlice snapshot.\n"+
			"# TYPE sigilflow_bpf_kube_snapshot_age_seconds gauge\n"+
			"sigilflow_bpf_kube_snapshot_age_seconds %g\n", kube.SnapshotAge().Seconds())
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
	Family    string `json:"family,omitempty"`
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
	extraTargets := flag.String("extra-trace-targets", "", "comma-separated static L4 trace destinations (IP:port or [IPv6]:port) added to the routes-k8s set")
	targetGrace := flag.Duration("target-grace", 30*time.Second, "how long a destination that vanished from the Kube snapshot stays redirected, covering stale application DNS caches")
	configURL := flag.String("config-center-url", "", "config center base URL serving routes-k8s (required by -selective)")
	configBackend := flag.String("config-backend", "", "config center backend: builtin/http or nacos (defaults to CONFIG_CENTER_BACKEND or builtin)")
	origDstMap := flag.String("orig-dst-map", "/sys/fs/bpf/sigilflow/orig_dst", "bpffs path to pin the socket-cookie original-destination map when -redirect is set")
	origDstMap6 := flag.String("orig-dst-map6", "/sys/fs/bpf/sigilflow/orig_dst6", "bpffs path to pin the IPv6 socket-cookie original-destination map (cgroup/connect6)")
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
	statics, err := parseStaticTraceTargets(*extraTargets)
	if err != nil {
		log.Fatalf("invalid -extra-trace-targets: %v", err)
	}
	if !statics.empty() && !*selective {
		log.Printf("warning: -extra-trace-targets has no effect without -selective")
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
	var kubeResolver *flowbpf.KubeServiceResolver
	var changes <-chan struct{}
	var initialTargets []flowbpf.PolicyKey
	var initialTargets6 []flowbpf.PolicyKey6
	if *selective {
		if *configURL == "" {
			log.Fatal("-selective requires -config-center-url (the routes-k8s source)")
		}
		traceResolver = flowbpf.NewTraceResolver(configcenter.ClientConfig{
			URL:         *configURL,
			BackendKind: *configBackend,
		})
		traceResolver.SetGrace(*targetGrace)
		var err error
		kubeResolver, err = flowbpf.NewKubeServiceResolver(true)
		if err != nil {
			log.Printf("Kubernetes Service resolution unavailable, falling back to DNS: %v", err)
		} else {
			traceResolver.SetServiceResolver(kubeResolver)
			changes = kubeResolver.Changes()
			go kubeResolver.Watch(ctx)
			log.Printf("using Kubernetes Service API + watch for service name -> L4 destination resolution")
		}
		go traceResolver.Watch(ctx)
		var dests flowbpf.TraceDestinations
		dests, err = traceResolver.Resolve(ctx)
		if err != nil {
			log.Printf("initial trace targets unavailable: %v", err)
		}
		dests = mergeStaticTargets(dests, statics)
		initialTargets, initialTargets6 = dests.V4, dests.V6
	}

	opts := flowbpf.Options{
		Enforce: *enforce, Redirect: *redirect, Selective: *selective,
		TraceTargets: initialTargets, TraceTargets6: initialTargets6,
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
		if err := guard.PinOrigDst6(*origDstMap6); err != nil {
			log.Fatalf("pin IPv6 original destination map: %v", err)
		}
		log.Printf("pinned IPv6 original destination map to %s", *origDstMap6)
	}
	log.Printf("attached cgroup/connect4+connect6 guard to %s (enforce=%v redirect=%v selective=%v trace_targets=%d/%d trace_grace=%s connect6=%v global=%s app=%s)",
		cgroupPath, *enforce, *redirect, *selective, len(initialTargets), len(initialTargets6), *targetGrace, guard.Connect6(), *allow, *appAllow)

	var eventMu sync.Mutex
	var recent []eventView
	var refreshMu sync.Mutex
	refreshManaged := func() {
		refreshMu.Lock()
		defer refreshMu.Unlock()
		if traceResolver != nil {
			var dests flowbpf.TraceDestinations
			dests, err := traceResolver.Resolve(ctx)
			if err != nil {
				log.Printf("resolve trace targets: %v", err)
			}
			dests = mergeStaticTargets(dests, statics)
			// Never empty the BPF maps on a transient resolution failure:
			// the guard's current set is the last known good one.
			if len(dests.V4) == 0 && len(dests.V6) == 0 {
				log.Printf("keeping last good trace targets (no destinations resolved)")
			} else {
				if err := guard.SetTraceTargets(dests.V4); err != nil {
					log.Printf("update trace targets: %v", err)
				}
				if err := guard.SetTraceTargets6(dests.V6); err != nil {
					log.Printf("update IPv6 trace targets: %v", err)
				}
			}
		}
		if resolver != nil {
			if err := resolver.Refresh(); err != nil {
				log.Printf("refresh cgroup/Pod mapping: %v", err)
			} else {
				ids := resolver.ManagedCgroupIDs()
				if err := guard.SetManagedCgroups(ids); err != nil {
					log.Printf("update managed cgroups: %v", err)
				}
				comms := resolver.ManagedComms()
				if err := guard.SetManagedComms(comms); err != nil {
					log.Printf("update managed comms: %v", err)
				}
			}
		}
		// Drain the ringbuf on every refresh even when Pod attribution is off;
		// otherwise a full ringbuf silently stops emitting further events.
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
				if e.Family == flowbpf.Family6 && len(e.IP6) > 0 {
					v.DestIP, v.Family = net.IP(e.IP6).String(), "ipv6"
				} else {
					v.Family = "ipv4"
				}
				if resolver != nil {
					info, ok := resolver.LookupByComm(e.Comm)
					if !ok {
						info, ok = resolver.Lookup(e.CgroupID)
					}
					if ok {
						v.Namespace, v.Pod, v.Container = info.Namespace, info.Pod, info.Container
					}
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
		for {
			select {
			case <-t.C:
				refreshManaged()
			case <-ctx.Done():
				return
			}
		}
	}()
	// A Service recreation or headless Pod restart changes the numeric
	// destination that connect4/connect6 must match. The watch invalidates the
	// Kube snapshot; react to it immediately (debounced, so a burst of
	// EndpointSlice events causes a single reconcile) instead of waiting for
	// the next refresh tick or the cache TTL.
	if changes != nil {
		go func() {
			var timer *time.Timer
			var fire <-chan time.Time
			for {
				select {
				case <-changes:
					if timer == nil {
						timer = time.NewTimer(200 * time.Millisecond)
					} else {
						if !timer.Stop() {
							select {
							case <-timer.C:
							default:
							}
						}
						timer.Reset(200 * time.Millisecond)
					}
					fire = timer.C
				case <-fire:
					fire = nil
					refreshManaged()
					log.Printf("refreshed trace targets after Kubernetes watch event")
				case <-ctx.Done():
					if timer != nil {
						timer.Stop()
					}
					return
				}
			}
		}()
	}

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
		targets6, err := guard.TraceTargets6()
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		changes, watchEvents := uint64(0), uint64(0)
		if traceResolver != nil {
			changes = traceResolver.TargetChanges()
		}
		if kubeResolver != nil {
			watchEvents = kubeResolver.WatchEvents()
		}
		_, _ = fmt.Fprintf(w, `{"status":"ok","guard":"cgroup/connect4+connect6","allowed":%d,"missed":%d,"bypass":%d,"direct":%d,"enforce":%v,"redirect":%v,"selective":%v,"connect6":%v,"trace_targets":%d,"trace_targets6":%d,"trace_target_changes":%d,"kube_watch_events":%d}`,
			stats.Allowed, stats.Missed, stats.Bypass, stats.Direct, *enforce, *redirect, *selective,
			guard.Connect6(), len(targets), len(targets6), changes, watchEvents)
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
		_, _ = w.Write([]byte(renderPrometheus(stats, subjects, resolver) + renderChurnMetrics(traceResolver, kubeResolver)))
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
		targets6, _ := guard.TraceTargets6()
		debug := map[string]any{
			"managed_comms": comms, "trace_targets": len(targets), "trace_targets6": len(targets6),
			"trace_source": source, "trace_services": svcs, "connect6": guard.Connect6(),
		}
		if traceResolver != nil {
			debug["target_changes"] = traceResolver.TargetChanges()
			debug["target_grace_seconds"] = traceResolver.Grace().Seconds()
			debug["retired_targets"] = traceResolver.RetiredTargets()
			if !traceResolver.LastTargetChange().IsZero() {
				debug["target_changes_at"] = traceResolver.LastTargetChange().Format(time.RFC3339Nano)
			}
		}
		if kubeResolver != nil {
			debug["kube_watch_events"] = kubeResolver.WatchEvents()
			debug["kube_snapshot_age_seconds"] = kubeResolver.SnapshotAge().Seconds()
			if !kubeResolver.LastWatchEvent().IsZero() {
				debug["last_kube_watch_event"] = kubeResolver.LastWatchEvent().Format(time.RFC3339Nano)
			}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(debug)
	})
	mux.HandleFunc("GET /targets", func(w http.ResponseWriter, _ *http.Request) {
		targets, err := guard.TraceTargets()
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		targets6, err := guard.TraceTargets6()
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		out := make([]map[string]any, 0, len(targets)+len(targets6))
		for _, k := range targets {
			out = append(out, map[string]any{
				"family": "ipv4", "dest_ip": formatDestIP(k.IP), "dest_port": formatDestPort(k.Port),
			})
		}
		for _, k := range targets6 {
			out = append(out, map[string]any{
				"family": "ipv6", "dest_ip": net.IP(k.IP6[:]).String(), "dest_port": formatDestPort(k.Port),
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
