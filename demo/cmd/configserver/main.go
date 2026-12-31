// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
// configserver is a lightweight config management service: business services and flow-agent read configs over HTTP,
// with versioning, long polling, and local caching; it is not a flow orchestration component and takes no part in runtime scheduling decisions.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/vintagefelix/sigilflow/internal/configcenter"
)

func main() {
	addr := flag.String("addr", ":18070", "HTTP listen address")
	state := flag.String("state", "", "optional JSON file for persisting configs")
	seed := flag.String("seed", "", "optional JSON file with initial configs, e.g. demo/configs/k8s/configcenter-seed.json")
	wait := flag.Duration("wait", 30*time.Second, "default long-poll timeout")
	flag.Parse()

	srv, err := configcenter.NewServer(configcenter.ServerConfig{
		StatePath:   *state,
		WaitTimeout: *wait,
	})
	if err != nil {
		log.Fatal(err)
	}
	if *seed != "" {
		b, err := os.ReadFile(*seed)
		if err != nil {
			log.Fatalf("read seed: %v", err)
		}
		var initial map[string]json.RawMessage
		if err := json.Unmarshal(b, &initial); err != nil {
			log.Fatalf("parse seed: %v", err)
		}
		if err := srv.Seed(initial); err != nil {
			log.Fatalf("seed config: %v", err)
		}
	}

	httpServer := &http.Server{Addr: *addr, Handler: srv.Handler()}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = httpServer.Shutdown(shutdownCtx)
	}()
	log.Printf("config center listening on http://%s", *addr)
	if err := httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatal(err)
	}
}
