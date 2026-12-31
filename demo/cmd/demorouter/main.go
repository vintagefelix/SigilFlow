// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
// demorouter is a pod-local proxy stand-in for testing: it reads routes.json and rewrites /output/{tag}
// and forwards it to downstream business services. Use the flow-agent proxy for real deployments.
package main

import (
	"flag"
	"log"
	"net/http"
	"strings"

	"github.com/vintagefelix/sigilflow/demo/internal/demorouter"
)

func main() {
	routes := flag.String("routes", "demo/configs/local/demo-routes.json", "JSON route config")
	addr := flag.String("addr", ":10000", "HTTP listen address")
	collector := flag.String("collector", "", "comma separated trace collector URLs, e.g. http://127.0.0.1:18081/api/v1/trace-events")
	flag.Parse()

	router, err := demorouter.NewRouter(*routes)
	if err != nil {
		log.Fatal(err)
	}
	router.SetCollectors(strings.Split(*collector, ","))
	log.Printf("demo router listening on http://%s", *addr)
	log.Fatal(http.ListenAndServe(*addr, router.Handler()))
}
