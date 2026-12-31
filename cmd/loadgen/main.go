// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
// loadgen is the load injector for the flow entry: it sends requests to listen's /ingest at a target QPS,
// each request carries a unique taskid, used to verify orchestration forwarding, header propagation and the trace event chain.
//
// It only injects and does not draw conclusions: to check whether a flow completed, also see the engine's /api/v1/stats and UI.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/vintagefelix/sigilflow/internal/loadgen"
)

type repeatHeader struct{ h http.Header }

func (r *repeatHeader) String() string { return fmt.Sprint(r.h) }

func (r *repeatHeader) Set(v string) error {
	k, val, ok := strings.Cut(v, ":")
	if !ok || strings.TrimSpace(k) == "" {
		return fmt.Errorf("header must be key:value, got %q", v)
	}
	r.h.Add(strings.TrimSpace(k), strings.TrimSpace(val))
	return nil
}

func main() {
	target := flag.String("target", "http://127.0.0.1:18081/ingest", "flow entry URL (listen /ingest)")
	qps := flag.Int("qps", 100, "target requests per second")
	duration := flag.Duration("duration", 10*time.Second, "how long to inject")
	concurrency := flag.Int("concurrency", 0, "max in-flight requests; 0 = auto (2*qps, capped at 512)")
	timeout := flag.Duration("timeout", 30*time.Second, "per-request timeout (must cover the whole synchronous chain)")
	prefix := flag.String("prefix", "", "optional taskid prefix; default is a pure datetime+random taskid")
	body := flag.String("body", "", "request body; default is a small JSON payload")
	asJSON := flag.Bool("json", false, "emit a machine-readable JSON report")
	var hdr repeatHeader
	hdr.h = make(http.Header)
	flag.Var(&hdr, "H", "extra header key:value (repeatable, e.g. -H 'level:high')")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	cfg := loadgen.Config{
		Target:      *target,
		QPS:         *qps,
		Duration:    *duration,
		Concurrency: *concurrency,
		Timeout:     *timeout,
		Prefix:      *prefix,
		Body:        *body,
		Headers:     hdr.h,
	}
	normalized, err := cfg.Normalize()
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("Injecting %s  qps=%d duration=%s concurrency=%d planned requests=%d\n",
		normalized.Target, normalized.QPS, normalized.Duration,
		normalized.Concurrency, normalized.Total())
	fmt.Println("Ctrl+C can stop early; afterwards check the engine's /api/v1/stats to verify the number of completed flows.")

	stats, err := loadgen.Run(ctx, cfg)
	if err != nil {
		log.Fatal(err)
	}

	if *asJSON {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		if err := enc.Encode(stats); err != nil {
			log.Fatal(err)
		}
		return
	}
	fmt.Println("---- Load test results (entry-point view only, not the downstream flow completion rate) ----")
	loadgen.WriteReport(os.Stdout, stats)
}
