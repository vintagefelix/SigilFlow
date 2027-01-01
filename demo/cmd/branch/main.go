// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
// branch is the Info Assessment / Distribution demo service. By default
// /assessSuggestion buffers candidateInfo and waits for operator confirmation;
// -auto-assess restores automatic selection for load tests.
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
	configKey := flag.String("config-key", "branch", "config key in the config center")
	configCache := flag.String("config-cache", "", "local directory for cached config")
	clientTimeout := flag.Duration("client-timeout", 5*time.Second, "HTTP timeout for emitting tags to pod-local proxy")
	assessmentStore := flag.String("assessment-store", "", "file for persisting pending assessment decisions")
	engineURL := flag.String("engine-url", "", "base URL of flow-engine for completing durable wait activities")
	autoAssess := flag.Bool("auto-assess", false, "automatically select the highest-scoring candidate; for load testing only")
	flag.Parse()

	svc, err := demosvc.NewBranch(demosvc.Config{
		Addr:                *addr,
		ProxyEndpoint:       *proxy,
		Transparent:         *transparent,
		Name:                *name,
		ConfigURL:           *configURL,
		ConfigKey:           *configKey,
		ConfigCacheDir:      *configCache,
		ClientTimeout:       *clientTimeout,
		AssessmentStorePath: *assessmentStore,
		EngineURL:           *engineURL,
		AutoAssess:          *autoAssess,
	})
	if err != nil {
		log.Fatal(err)
	}
	if err := svc.Run(); err != nil {
		log.Fatal(err)
	}
}
