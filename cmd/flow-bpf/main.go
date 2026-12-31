// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
// flow-bpf is an optional node-level agent that attaches the cgroup/connect4
// eBPF guard to the Kubernetes pods cgroup. It is not required for the
// /output/{tag} data plane: the Go flow-agent proxy works everywhere,
// including macOS Docker Desktop's Linux VM.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"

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
			ip := parseIPv4(ipStr)
			if ip == 0 {
				return nil, fmt.Errorf("invalid IPv4 %q", ipStr)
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

func parseIPv4(s string) uint32 {
	parts := strings.Split(s, ".")
	if len(parts) != 4 {
		return 0
	}
	var ip uint32
	for _, p := range parts {
		n, err := strconv.ParseUint(p, 10, 8)
		if err != nil {
			return 0
		}
		ip = ip<<8 | uint32(n)
	}
	return ip
}

func renderPrometheus(s flowbpf.Stats) string {
	return fmt.Sprintf(
		"# HELP sigilflow_bpf_connects_total TCP connect() decisions by the cgroup/connect4 guard.\n"+
			"# TYPE sigilflow_bpf_connects_total counter\n"+
			"sigilflow_bpf_connects_total{result=\"allowed\"} %d\n"+
			"sigilflow_bpf_connects_total{result=\"missed\"} %d\n",
		s.Allowed, s.Missed)
}

func main() {
	cgroup := flag.String("cgroup", "", "cgroup v2 path covering the Pods on this node (auto-detected when empty)")
	enforce := flag.Bool("enforce", false, "enforce the allowlist (false = observe only)")
	allow := flag.String("allow-ports", "53,80,443,5432,8080,8848,9092,10000,18081,18090,30190", "comma-separated TCP ports or IP:port pairs to allow")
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
	guard, err := flowbpf.Attach(cgroupPath, *enforce, policy)
	if err != nil {
		log.Fatalf("attach eBPF guard: %v", err)
	}
	defer guard.Close()
	log.Printf("attached cgroup/connect4 guard to %s (enforce=%v, ports=%s)", cgroupPath, *enforce, *allow)

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		stats, err := guard.Stats()
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"status":"ok","guard":"cgroup/connect4","allowed":%d,"missed":%d}`,
			stats.Allowed, stats.Missed)
	})
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, _ *http.Request) {
		stats, err := guard.Stats()
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		_, _ = w.Write([]byte(renderPrometheus(stats)))
	})
	srv := &http.Server{Addr: *health, Handler: mux}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	go func() {
		<-ctx.Done()
		_ = srv.Shutdown(context.Background())
	}()
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatalf("serve health: %v", err)
	}
}
