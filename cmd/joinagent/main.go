// Command joinagent is the fan-in point for the tag-based orchestration model.
// It waits for all configured branches to finish, then emits the next tag
// through the pod-local flow-agent proxy. It consumes the same trace-event topic as the
// flow-engine, but with its own consumer group.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/vintagefelix/sigilflow/internal/joinagent"
	"github.com/segmentio/kafka-go"
)

func main() {
	addr := flag.String("http", "127.0.0.1:18086", "HTTP listen address")
	proxy := flag.String("proxy", "http://127.0.0.1:10000", "base URL of the pod-local /output proxy endpoint")
	brokers := flag.String("brokers", "127.0.0.1:9092", "comma separated Kafka brokers")
	topic := flag.String("topic", "flow-trace-events", "Kafka topic carrying trace events")
	group := flag.String("group", "flow-joinagent", "Kafka consumer group id")
	offset := flag.String("offset", "first", "consumer start offset when no commit exists: first or last")
	noConsumer := flag.Bool("no-consumer", false, "accept events only via POST /api/v1/trace-events (local demo)")

	nextTag := flag.String("next-tag", "r3plus", "tag emitted when all branches arrived")
	failureTag := flag.String("failure-tag", "join-failed", "tag emitted when a branch fails")
	timeoutTag := flag.String("timeout-tag", "join-timeout", "tag emitted when the join times out")
	doneSuffix := flag.String("done-suffix", "-done", "branch b1 completes as b1-done")
	terminalSuffix := flag.String("terminal-branch-suffix", "", "branch suffix whose response ends the join, e.g. -dist-final")
	flowBranches := flag.String("flow-branches", "", "branch tags by body flow field, e.g. info:b1,b2;order:c1,c2")
	joinTimeout := flag.Duration("join-timeout", 2*time.Minute, "maximum wait for all branches")
	statePath := flag.String("state", "", "optional JSON file to persist join state")
	clientTimeout := flag.Duration("client-timeout", 30*time.Second, "HTTP timeout for emitting tags to the pod-local proxy")
	flag.Parse()

	branchesByFlow, err := parseFlowBranches(*flowBranches)
	if err != nil {
		log.Fatalf("invalid -flow-branches: %v", err)
	}

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	store, err := joinagent.NewStore(joinagent.StoreConfig{
		NextTag:        *nextTag,
		FailureTag:     *failureTag,
		TimeoutTag:     *timeoutTag,
		DoneSuffix:     *doneSuffix,
		TerminalSuffix: *terminalSuffix,
		FlowBranches:   branchesByFlow,
		JoinTimeout:    *joinTimeout,
		StatePath:      *statePath,
	})
	if err != nil {
		log.Fatalf("init store: %v", err)
	}

	agent := joinagent.NewAgent(store, joinagent.NewFlowEmitterWithTimeout(*proxy, *clientTimeout), *proxy)
	var kafkaCfg *joinagent.KafkaConfig
	if !*noConsumer {
		start := kafka.FirstOffset
		if strings.EqualFold(*offset, "last") {
			start = kafka.LastOffset
		}
		kafkaCfg = &joinagent.KafkaConfig{
			Brokers:     strings.Split(*brokers, ","),
			Topic:       *topic,
			GroupID:     *group,
			StartOffset: start,
		}
	}
	if err := agent.Run(ctx, *addr, kafkaCfg); err != nil {
		log.Fatalf("join agent error: %v", err)
	}
}

// parseFlowBranches parses "info:b1,b2;order:c1,c2" into a lookup table.
func parseFlowBranches(raw string) (map[string][]string, error) {
	out := make(map[string][]string)
	for _, entry := range strings.Split(raw, ";") {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		parts := strings.SplitN(entry, ":", 2)
		if len(parts) != 2 || strings.TrimSpace(parts[0]) == "" || strings.TrimSpace(parts[1]) == "" {
			return nil, fmt.Errorf("invalid entry %q, expected flow:tag1,tag2", entry)
		}
		for _, tag := range strings.Split(parts[1], ",") {
			tag = strings.TrimSpace(tag)
			if tag == "" {
				return nil, fmt.Errorf("empty branch tag in %q", entry)
			}
			out[strings.TrimSpace(parts[0])] = append(out[strings.TrimSpace(parts[0])], tag)
		}
	}
	return out, nil
}
