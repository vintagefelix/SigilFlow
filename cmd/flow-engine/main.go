// Command flow-engine is the workflow engine and tracing service: it consumes trace events
// from Kafka and serves a live UI showing how far each task has progressed.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"log"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/segmentio/kafka-go"
	k8sseed "github.com/vintagefelix/sigilflow/demo/configs/k8s"
	"github.com/vintagefelix/sigilflow/internal/configcenter"
	"github.com/vintagefelix/sigilflow/internal/engine"
	"github.com/vintagefelix/sigilflow/internal/flowagent"
	"github.com/vintagefelix/sigilflow/internal/pgstore"
)

// Ordered tag chains for the Manual Process and the Saga Process.
const defaultPipelines = "info,infoInfo,fusion-suggestion,decision,fusion-info;" +
	"reserve-stock,charge-payment,redeem-coupon,confirm-order;" +
	"trigger-compensation,restore-coupon,refund-payment,release-stock,compensate-order;" +
	"timer-request,timer-fired"

const defaultAwaitTags = "fusion-suggestion,timer-request"

func main() {
	addr := flag.String("http", "127.0.0.1:18090", "HTTP address for the tracking UI and API")
	brokers := flag.String("brokers", "127.0.0.1:9092", "comma separated Kafka brokers")
	topic := flag.String("topic", "flow-trace-events", "Kafka topic carrying trace events")
	group := flag.String("group", "flow-engine", "Kafka consumer group id")
	offset := flag.String("offset", "first", "consumer start offset when no commit exists: first or last")
	pipeline := flag.String("pipeline", defaultPipelines, "semicolon separated ordered tag chains (tags comma separated); each chain's last tag completes that flow")
	awaitTags := flag.String("await-tags", defaultAwaitTags, "comma separated tags that wait for human action; never marked stale")
	failureTags := flag.String("failure-tags", "", "comma separated terminal tags that mark a flow failed")
	completeTags := flag.String("complete-tags", "timer-cancelled", "comma separated extra terminal tags that complete a flow")
	statePath := flag.String("state", "", "optional JSON file to persist the read model across restarts")
	staleAfter := flag.Duration("stale-after", 10*time.Minute, "mark running flows stale after this duration")
	maxFlows := flag.Int("max-flows", 1500, "maximum flows retained in the in-memory read model")
	terminalTTL := flag.Duration("terminal-ttl", 2*time.Hour, "evict terminal flows from the in-memory read model after this duration")
	demo := flag.Bool("demo", false, "emit synthetic events instead of consuming Kafka (for local UI testing)")
	demoInterval := flag.Duration("demo-interval", 3*time.Second, "interval for synthetic events in demo mode")
	noConsumer := flag.Bool("no-consumer", false, "accept events only via POST /api/v1/trace-events (local demo without Kafka)")
	configCenterURL := flag.String("config-center-url", "", "config center base URL proxied at /api/v1/configs for the /config UI")
	replayOutputURL := flag.String("replay-output-url", "http://127.0.0.1:10000", "base URL of an the /output/{tag} listener used by manual replay from any node")
	replayIngestURL := flag.String("replay-ingest-url", "http://127.0.0.1:8080/ingest", "full URL of the /ingest entry used by manual replay from the first node")
	pgDSN := flag.String("pg-dsn", "", "PostgreSQL DSN for the durable work log (falls back to PG_DSN)")
	historyRetention := flag.Duration("history-retention", engine.HistoryRetention, "delete closed workflows older than this (0 disables)")
	archiveDir := flag.String("archive-dir", "", "optional directory to archive closed workflows as JSON before retention deletion")
	maxHistoryEvents := flag.Int("max-history-events", engine.MaxHistoryEvents, "continue-as-new (snapshot + truncate) running histories larger than this")
	apiToken := flag.String("api-token", "", "optional Bearer token required for /api/v1/* (falls back to SIGILFLOW_API_TOKEN)")
	tlsCert := flag.String("tls-cert", "", "optional TLS certificate file for HTTPS")
	tlsKey := flag.String("tls-key", "", "optional TLS private key file for HTTPS")
	requireTenant := flag.Bool("require-tenant", false, "require X-SigilFlow-Tenant header on workflow APIs")
	tenantTokens := flag.String("tenant-tokens", "", "optional comma-separated tenant=token pairs binding credentials to tenants (falls back to SIGILFLOW_TENANT_TOKENS)")
	seedConfigs := flag.Bool("seed-configs", true, "publish missing default configs (routes, catalog, demo policies) into an empty config center on startup; existing keys are never overwritten")
	shutdownDelay := flag.Duration("shutdown-delay", 2*time.Second, "wait after SIGTERM for endpoint propagation before draining HTTP requests")
	shutdownTimeout := flag.Duration("shutdown-timeout", 15*time.Second, "maximum time to wait for in-flight HTTP requests during graceful shutdown")
	redactFields := flag.String("redact-fields", "", "comma-separated JSON body fields to mask in captured payloads")
	redactHeaders := flag.String("redact-headers", strings.Join(flowagent.DefaultSensitiveHeaders, ","), "comma-separated headers to mask in captured traces")
	captureBody := flag.Bool("capture-body", true, "capture request/response bodies in trace events (false keeps headers and timing only)")
	flag.Parse()

	splitCSV := func(raw string) []string {
		var out []string
		for _, s := range strings.Split(raw, ",") {
			if s = strings.TrimSpace(s); s != "" {
				out = append(out, s)
			}
		}
		return out
	}
	flowagent.SetRedaction(splitCSV(*redactFields), splitCSV(*redactHeaders), *captureBody)

	dsn := *pgDSN
	if dsn == "" {
		dsn = os.Getenv("PG_DSN")
	}
	var workLog *pgstore.Store
	if dsn != "" {
		st, err := pgstore.Open(dsn)
		if err != nil {
			log.Fatalf("init postgres work log: %v", err)
		}
		defer st.Close()
		workLog = st
		log.Printf("durable work log enabled (PostgreSQL)")
	}

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	// Each chain is an independent linear flow. The first chain is exposed to
	// the UI as the step-count pipeline; every chain's last tag completes its
	// own flows, so both chains can be tracked side by side.
	chains := make([][]string, 0, 2)
	for _, chain := range strings.Split(*pipeline, ";") {
		tags := make([]string, 0)
		for _, t := range strings.Split(chain, ",") {
			if t = strings.TrimSpace(t); t != "" {
				tags = append(tags, t)
			}
		}
		if len(tags) > 0 {
			chains = append(chains, tags)
		}
	}
	store, err := engine.NewStore(engine.StoreConfig{
		Pipelines:    chains,
		AwaitTags:    strings.Split(*awaitTags, ","),
		FailureTags:  strings.Split(*failureTags, ","),
		CompleteTags: strings.Split(*completeTags, ","),
		StaleAfter:   *staleAfter,
		TerminalTTL:  *terminalTTL,
		MaxFlows:     *maxFlows,
		StatePath:    *statePath,
	})
	if err != nil {
		log.Fatalf("init store: %v", err)
	}

	// Node modes and the routing table are hot-reloaded from the config center
	// so the tracking service can tell which node a recorded call entered and
	// whether it is allowed to retry that node automatically.
	var modesClient, routesClient, catalogClient *configcenter.Client
	if strings.TrimSpace(*configCenterURL) != "" {
		newClient := func(key string) *configcenter.Client {
			return configcenter.New(configcenter.ClientConfig{
				URL:         *configCenterURL,
				BackendKind: os.Getenv("CONFIG_CENTER_BACKEND"),
				NacosGroup:  os.Getenv("NACOS_GROUP"),
				NacosTenant: os.Getenv("NACOS_TENANT"),
				Key:         key,
				Wait:        30 * time.Second,
			})
		}
		modesClient = newClient(engine.NodeModesKey)
		routesClient = newClient(engine.RoutesKey)
		catalogClient = newClient(engine.CatalogKey)
		go modesClient.Watch(ctx)
		go routesClient.Watch(ctx)
		go catalogClient.Watch(ctx)
	}

	var bg sync.WaitGroup
	spawn := func(fn func()) {
		bg.Add(1)
		go func() { defer bg.Done(); fn() }()
	}
	errCh := make(chan error, 3)
	token := *apiToken
	if token == "" {
		token = strings.TrimSpace(os.Getenv("SIGILFLOW_API_TOKEN"))
	}
	tenantCreds := parseTenantTokens(*tenantTokens)
	if len(tenantCreds) == 0 {
		tenantCreds = parseTenantTokens(os.Getenv("SIGILFLOW_TENANT_TOKENS"))
	}
	server := engine.NewHTTPServer(store, *configCenterURL).WithReplay(engine.ReplayConfig{
		OutputURL: *replayOutputURL,
		IngestURL: *replayIngestURL,
	}).WithPending(workLog).WithCatalogClient(catalogClient).WithNodeRetry(modesClient, routesClient, catalogClient).
		WithShutdownPolicy(*shutdownDelay, *shutdownTimeout).
		WithSecurity(engine.SecurityOptions{
			APIToken:      token,
			TenantTokens:  tenantCreds,
			RequireTenant: *requireTenant,
			TLSCertFile:   *tlsCert,
			TLSKeyFile:    *tlsKey,
		})
	// /readyz only checks dependencies that are actually configured for this
	// process; local mode without PG/Kafka/Nacos is still ready.
	var checks []engine.HealthCheck
	if workLog != nil {
		checks = append(checks, engine.HealthCheck{Name: "postgres", Check: func(ctx context.Context) error {
			return workLog.Ping(ctx)
		}})
	}
	if catalogClient != nil && catalogClient.Enabled() {
		checks = append(checks, engine.HealthCheck{Name: "config_center", Check: func(ctx context.Context) error {
			return catalogClient.Check(ctx)
		}})
	}
	if !*demo && !*noConsumer {
		brokers := strings.Split(*brokers, ",")
		checks = append(checks, engine.HealthCheck{Name: "kafka", Check: func(ctx context.Context) error {
			probeCtx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
			defer cancel()
			conn, err := kafka.DialContext(probeCtx, "tcp", strings.TrimSpace(brokers[0]))
			if err != nil {
				return err
			}
			return conn.Close()
		}})
	}
	server.WithHealthChecks(checks...)
	// Bootstrap an empty config center (fresh install): an empty Nacos leaves the
	// design pages, route table and demo services without their config, so fill
	// in the bundled defaults exactly once. Existing keys are never overwritten.
	if *seedConfigs && catalogClient != nil && strings.EqualFold(strings.TrimSpace(os.Getenv("CONFIG_CENTER_BACKEND")), "nacos") {
		spawn(func() { seedNacosConfigs(ctx, *configCenterURL, k8sseed.SeedJSON) })
	}

	if workLog != nil {
		// The in-process workflow engine needs the graph seed only when there is
		// no config center to read the catalog from.
		var seed []byte
		if catalogClient == nil {
			seed = k8sseed.SeedJSON
		}
		engine := engine.NewWorkflowEngine(workLog, server, catalogClient, *replayOutputURL, seed)
		engine.ConfigureMaintenance(*historyRetention, *archiveDir, *maxHistoryEvents)
		server.WithWorkflow(engine)
		spawn(func() { server.RunWorkflowEngine(ctx) })
	}
	// Merge facts are durable in PG while Kafka and -state are on emptyDir.
	// Re-apply them at startup and periodically so a flow-engine Pod replacement
	// restores both sides of every merge.
	server.ReloadMerges()
	spawn(func() {
		ticker := time.NewTicker(30 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				// Incremental: only merge facts and call-log tasks created since
				// the last pass are folded in (ReloadMerges above was the one
				// full rebuild at startup).
				server.SyncMerges()
			}
		}
	})
	spawn(func() { errCh <- server.ListenAndServe(ctx, *addr) })

	if *demo {
		spawn(func() { errCh <- engine.RunDemo(ctx, store, chains[0], *demoInterval) })
	} else if !*noConsumer {
		start := kafka.FirstOffset
		if strings.EqualFold(*offset, "last") {
			start = kafka.LastOffset
		}
		spawn(func() {
			var hooks []func(flowagent.TraceEvent) error
			if engine := server.WorkflowEngine(); engine != nil {
				hooks = append(hooks, func(e flowagent.TraceEvent) error {
					return engine.EnqueueDecision(ctx, e)
				})
			}
			errCh <- engine.RunKafka(ctx, engine.KafkaConfig{
				Brokers:     strings.Split(*brokers, ","),
				Topic:       *topic,
				GroupID:     *group,
				StartOffset: start,
			}, store, hooks...)
		})
	}

	spawn(func() {
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				store.EvictTerminal()
				if err := store.Flush(); err != nil {
					log.Printf("state flush failed: %v", err)
				}
			}
		}
	})

	select {
	case <-ctx.Done():
		log.Println("flow-engine shutting down: draining in-flight work")
	case err := <-errCh:
		if err != nil {
			log.Printf("flow-engine error: %v", err)
		}
		cancel()
	}
	// Wait for the HTTP drain, Kafka consumer close and final state flush before
	// closing PostgreSQL; otherwise in-flight requests would see a dead store.
	bg.Wait()
	if *statePath != "" {
		if err := store.Flush(); err != nil {
			log.Printf("final state flush failed: %v", err)
		}
	}
	if workLog != nil {
		if err := workLog.Close(); err != nil {
			log.Printf("postgres close: %v", err)
		}
	}
	log.Println("flow-engine stopped")
}

// parseTenantTokens parses tenant=token pairs. When configured, a caller must
// present the credential bound to the tenant named in X-SigilFlow-Tenant.
func parseTenantTokens(raw string) map[string]string {
	out := map[string]string{}
	for _, pair := range strings.Split(raw, ",") {
		pair = strings.TrimSpace(pair)
		if pair == "" {
			continue
		}
		idx := strings.Index(pair, "=")
		if idx < 0 {
			idx = strings.Index(pair, ":")
		}
		if idx <= 0 || idx == len(pair)-1 {
			continue
		}
		out[strings.TrimSpace(pair[:idx])] = strings.TrimSpace(pair[idx+1:])
	}
	return out
}

// seedNacosConfigs fills missing default configs into Nacos, retrying until
// the server is reachable (Nacos usually starts after flow-engine). Once every
// key exists it returns; operator edits are preserved because only absent keys
// are written.
func seedNacosConfigs(ctx context.Context, baseURL string, raw []byte) {
	if strings.TrimSpace(baseURL) == "" || len(raw) == 0 {
		return
	}
	var seed map[string]json.RawMessage
	if err := json.Unmarshal(raw, &seed); err != nil {
		log.Printf("config seed: invalid bundled seed: %v", err)
		return
	}
	delay := time.Second
	for {
		n, err := configcenter.SeedNacosMissing(ctx, baseURL, os.Getenv("NACOS_GROUP"), os.Getenv("NACOS_TENANT"), seed)
		if err == nil {
			if n > 0 {
				log.Printf("config seed: published %d missing default keys into Nacos", n)
			}
			return
		}
		log.Printf("config seed: will retry: %v", err)
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
		if delay < 5*time.Second {
			delay += time.Second
		}
	}
}
