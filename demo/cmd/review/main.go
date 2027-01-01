// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
// review is the manual-review demo business service: it stores pending tasks and emits r3plus or complete after a decision.
package main

import (
	"flag"
	"log"
	"time"

	"github.com/vintagefelix/sigilflow/demo/internal/demosvc"
)

func main() {
	addr := flag.String("addr", ":8080", "HTTP listen address")
	proxy := flag.String("proxy", "http://127.0.0.1:10000", "base URL of the pod-local /output proxy endpoint")
	transparent := flag.Bool("transparent", false, "emit destination-addressed calls intercepted by flow-bpf instead of /output/{tag}")
	store := flag.String("review-store", "", "optional JSON file to persist review tasks")
	name := flag.String("name", "", "display name in logs")
	configURL := flag.String("config-url", "", "config center base URL (falls back to CONFIG_CENTER_URL)")
	configKey := flag.String("config-key", "review", "config key in the config center")
	configCache := flag.String("config-cache", "", "local directory for cached config")
	clientTimeout := flag.Duration("client-timeout", 5*time.Second, "HTTP timeout for emitting tags to pod-local proxy")
	autoApprove := flag.Bool("auto-approve", false, "auto-approve every review (load testing only; skips human wait and pending-task persistence)")
	flag.Parse()

	svc, err := demosvc.NewReview(demosvc.Config{
		Addr:            *addr,
		ProxyEndpoint:   *proxy,
		Transparent:     *transparent,
		ReviewStorePath: *store,
		Name:            *name,
		ConfigURL:       *configURL,
		ConfigKey:       *configKey,
		ConfigCacheDir:  *configCache,
		ClientTimeout:   *clientTimeout,
		AutoApprove:     *autoApprove,
	})
	if err != nil {
		log.Fatal(err)
	}
	if err := svc.Run(); err != nil {
		log.Fatal(err)
	}
}
