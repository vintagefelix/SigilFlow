// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
// fusion is the fusion demo business service: /processInfo emits
// fusion-suggestion, and /fuseDecision emits fusion-info.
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
	name := flag.String("name", "", "display name in logs")
	configURL := flag.String("config-url", "", "config center base URL (falls back to CONFIG_CENTER_URL)")
	configKey := flag.String("config-key", "fusion", "config key in the config center")
	configCache := flag.String("config-cache", "", "local directory for cached config")
	clientTimeout := flag.Duration("client-timeout", 5*time.Second, "HTTP timeout for emitting tags to pod-local proxy")
	assessmentURL := flag.String("assessment-url", "", "base URL of Info Assessment (enables manual-decision todo creation)")
	flag.Parse()

	svc, err := demosvc.NewFusion(demosvc.Config{
		Addr:           *addr,
		ProxyEndpoint:  *proxy,
		Transparent:    *transparent,
		Name:           *name,
		ConfigURL:      *configURL,
		ConfigKey:      *configKey,
		ConfigCacheDir: *configCache,
		ClientTimeout:  *clientTimeout,
		AssessmentURL:  *assessmentURL,
	})
	if err != nil {
		log.Fatal(err)
	}
	if err := svc.Run(); err != nil {
		log.Fatal(err)
	}
}
