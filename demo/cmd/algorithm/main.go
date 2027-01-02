// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
// algorithm is the algorithm demo business service: POST /processInfo processes input and emits infoInfo.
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
	service := flag.String("service", "", "Kubernetes service name used to resolve this instance's Registry emission slots")
	configURL := flag.String("config-url", "", "config center base URL (falls back to CONFIG_CENTER_URL)")
	configKey := flag.String("config-key", "algorithm", "config key in the config center")
	configCache := flag.String("config-cache", "", "local directory for cached config")
	clientTimeout := flag.Duration("client-timeout", 5*time.Second, "HTTP timeout for emitting tags to pod-local proxy")
	flag.Parse()

	svc, err := demosvc.NewAlgorithm(demosvc.Config{
		Addr:           *addr,
		ProxyEndpoint:  *proxy,
		Transparent:    *transparent,
		Name:           *name,
		ServiceName:    *service,
		ConfigURL:      *configURL,
		ConfigKey:      *configKey,
		ConfigCacheDir: *configCache,
		ClientTimeout:  *clientTimeout,
	})
	if err != nil {
		log.Fatal(err)
	}
	if err := svc.Run(); err != nil {
		log.Fatal(err)
	}
}
