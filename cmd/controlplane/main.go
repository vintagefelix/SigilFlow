package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/vintagefelix/sigilflow/internal/flowagent"
)

func main() {
	restAddr := flag.String("rest", ":18080", "REST API listen address")
	storePath := flag.String("store", "", "optional JSON file path for persisting tag routes")
	flag.Parse()

	srv, err := flowagent.New(flowagent.Config{
		RESTAddr:        *restAddr,
		PersistencePath: *storePath,
	})
	if err != nil {
		log.Fatalf("init control plane: %v", err)
	}

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	if err := srv.RunREST(ctx); err != nil {
		log.Fatalf("server stopped: %v", err)
	}
}
