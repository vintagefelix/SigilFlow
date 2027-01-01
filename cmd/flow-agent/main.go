package main

import (
	"context"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/vintagefelix/sigilflow/internal/flowagent"
	"github.com/vintagefelix/sigilflow/internal/pgstore"
)

func main() {
	proxyAddr := flag.String("proxy", flowagent.DefaultProxyAddr, "pod-local /output/{tag} L7 proxy listen address")
	collectorAddr := flag.String("collector", "127.0.0.1:18081", "HTTP address receiving pod-local trace events")
	routesPath := flag.String("routes", "/etc/flow/routes.json", "tag routes JSON file (ConfigMap mount)")
	podName := flag.String("pod", "", "pod name written into trace events")
	poll := flag.Duration("poll", 5*time.Second, "routes file polling interval")
	configURL := flag.String("config-url", "", "config center URL for routes (falls back to CONFIG_CENTER_URL)")
	configKey := flag.String("config-key", "routes", "routes key in the config center")
	configCache := flag.String("config-cache", "", "local directory for cached config")
	sinkType := flag.String("sink", "log", "event sink: log, http, kafka")
	sinkURL := flag.String("sink-url", "", "HTTP sink URL")
	kafkaBrokers := flag.String("kafka-brokers", "", "comma-separated Kafka brokers")
	kafkaTopic := flag.String("kafka-topic", "flow-trace-events", "Kafka topic")
	pgDSN := flag.String("pg-dsn", "", "PostgreSQL DSN for the durable work log (falls back to PG_DSN)")
	serviceName := flag.String("service", "", "Kubernetes service name of this Pod; defaults to -pod")
	rateLimit := flag.Int("output-rate-limit", flowagent.DefaultLocalRateLimitPerSecond, "per-Pod /output requests per second; 0 disables overload shedding")
	redactFields := flag.String("redact-fields", "", "comma-separated JSON body fields to mask in captured payloads")
	redactHeaders := flag.String("redact-headers", strings.Join(flowagent.DefaultSensitiveHeaders, ","), "comma-separated headers to mask in captured traces")
	captureBody := flag.Bool("capture-body", true, "capture request/response bodies in trace events (false keeps headers and timing only)")
	healthThreshold := flag.Int("health-threshold", flowagent.DefaultHealthThreshold, "consecutive upstream failures before a target is temporarily excluded (0 disables)")
	healthCooldown := flag.Duration("health-cooldown", flowagent.DefaultHealthCooldown, "cooldown before a quarantined target is probed again")
	otelURL := flag.String("otel", "", "optional OTLP/HTTP base URL for span export (e.g. http://otel-collector:4318)")
	otelService := flag.String("otel-service", "", "service.name reported in OTLP spans (defaults to -service or -pod)")
	transparent := flag.Bool("transparent", false, "accept destination-addressed requests transparently redirected by flow-bpf")
	origDstMap := flag.String("orig-dst-map", "/sys/fs/bpf/sigilflow/orig_dst", "pinned flow-bpf IPv4 original-destination map for -transparent")
	origDstMap6 := flag.String("orig-dst-map6", "/sys/fs/bpf/sigilflow/orig_dst6", "pinned flow-bpf IPv6 original-destination map (cgroup/connect6) for -transparent")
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

	var sink flowagent.EventSink
	switch *sinkType {
	case "log":
		sink = flowagent.LogSink{}
	case "http":
		if *sinkURL == "" {
			log.Fatal("-sink-url is required when -sink=http")
		}
		sink = &flowagent.HTTPSink{URL: *sinkURL, Client: &http.Client{Timeout: 3 * time.Second}}
	case "kafka":
		if *kafkaBrokers == "" {
			log.Fatal("-kafka-brokers is required when -sink=kafka")
		}
		sink = flowagent.NewKafkaSink(strings.Split(*kafkaBrokers, ","), *kafkaTopic)
	default:
		log.Fatalf("unknown sink %q", *sinkType)
	}

	flowagent.SetLocalRateLimitPerSecond(*rateLimit)
	flowagent.SetTargetHealth(*healthThreshold, *healthCooldown)
	dsn := *pgDSN
	if dsn == "" {
		dsn = os.Getenv("PG_DSN")
	}
	var recorder flowagent.CallRecorder
	if dsn != "" {
		st, err := pgstore.Open(dsn)
		if err != nil {
			log.Fatalf("init postgres work log: %v", err)
		}
		defer st.Close()
		recorder = st
		log.Printf("durable work log enabled (PostgreSQL)")
	}

	agent, err := flowagent.NewLocalAgent(flowagent.LocalAgentConfig{
		ProxyAddr:       *proxyAddr,
		CollectorAddr:   *collectorAddr,
		RoutesPath:      *routesPath,
		Sink:            sink,
		Recorder:        recorder,
		PollInterval:    *poll,
		PodName:         *podName,
		ServiceName:     *serviceName,
		ConfigURL:       *configURL,
		ConfigKey:       *configKey,
		ConfigCacheDir:  *configCache,
		Transparent:     *transparent,
		OrigDstMapPath:  *origDstMap,
		OrigDstMap6Path: *origDstMap6,
	})
	if err != nil {
		log.Fatalf("init local agent: %v", err)
	}
	if *otelURL != "" {
		svc := *otelService
		if svc == "" {
			svc = *serviceName
		}
		exporter, err := flowagent.NewOTelExporter(*otelURL, svc)
		if err != nil {
			log.Fatalf("init otel exporter: %v", err)
		}
		agent.SetOTel(exporter)
		defer exporter.Close()
		log.Printf("OTLP/HTTP span export enabled -> %s", strings.TrimRight(*otelURL, "/")+"/v1/traces")
	}

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	if err := agent.Run(ctx); err != nil {
		log.Fatalf("local agent stopped: %v", err)
	}
}
