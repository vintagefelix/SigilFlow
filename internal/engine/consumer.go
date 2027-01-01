// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/vintagefelix/sigilflow/internal/flowagent"
	"github.com/segmentio/kafka-go"
)

// KafkaConfig describes the MQ consumer.
type KafkaConfig struct {
	Brokers     []string
	Topic       string
	GroupID     string
	StartOffset int64 // kafka.FirstOffset or kafka.LastOffset
}

// RunKafka consumes trace events and folds them into the store. Optional
// onEvent hooks durably accept every event (for example by writing it into the
// PostgreSQL decision inbox) and must succeed before the Kafka offset is
// committed; a transient hook failure is retried with backoff so no workflow
// decision is lost during a PostgreSQL outage.
// It blocks until ctx is cancelled or an unrecoverable error occurs.
func RunKafka(ctx context.Context, cfg KafkaConfig, store *Store, onEvent ...func(flowagent.TraceEvent) error) error {
	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers:               cfg.Brokers,
		Topic:                 cfg.Topic,
		GroupID:               cfg.GroupID,
		StartOffset:           cfg.StartOffset,
		CommitInterval:        time.Second,
		MaxWait:               2 * time.Second,
		MinBytes:              1,
		MaxBytes:              10 * 1024 * 1024,
		WatchPartitionChanges: true,
	})
	defer r.Close()

	log.Printf("kafka consumer started: topic=%s group=%s brokers=%v", cfg.Topic, cfg.GroupID, cfg.Brokers)
	for {
		m, err := r.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			// Transient broker errors should not kill the engine.
			log.Printf("kafka fetch error: %v", err)
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(2 * time.Second):
			}
			continue
		}
		var e flowagent.TraceEvent
		if err := json.Unmarshal(m.Value, &e); err != nil {
			log.Printf("skip malformed trace event: %v", err)
		} else {
			// The in-memory tracker read model is best-effort; never let it
			// suppress an authoritative workflow decision.
			if err := store.Apply(e); err != nil {
				log.Printf("skip read-model trace event: %v", err)
			}
			if !awaitDecisionHooks(ctx, onEvent, e) {
				return nil
			}
		}
		if err := r.CommitMessages(ctx, m); err != nil && ctx.Err() == nil {
			log.Printf("kafka commit error: %v", err)
		}
	}
}

// awaitDecisionHooks retries durable acceptance hooks until they succeed or
// the caller shuts down. The Kafka offset is committed only after every hook
// returns nil, so a PostgreSQL outage stalls consumption on the current
// message without skipping it. Permanent validation errors are skipped so one
// malformed event cannot stall the entire partition forever.
func awaitDecisionHooks(ctx context.Context, hooks []func(flowagent.TraceEvent) error, e flowagent.TraceEvent) bool {
	delay := 500 * time.Millisecond
	for {
		var lastErr error
		for _, hook := range hooks {
			if hook == nil {
				continue
			}
			if err := hook(e); err != nil {
				lastErr = err
				break
			}
		}
		if lastErr == nil {
			return true
		}
		if errors.Is(lastErr, ErrInvalidTraceEvent) {
			log.Printf("skip invalid trace event taskid=%q spanid=%q tag=%q: %v", e.TaskID, e.SpanID, e.Tag, lastErr)
			return true
		}
		log.Printf("durable decision hook failed (will retry in %s): %v", delay, lastErr)
		select {
		case <-ctx.Done():
			return false
		case <-time.After(delay):
		}
		if delay < 5*time.Second {
			delay *= 2
		}
	}
}

// RunDemo emits synthetic events so the UI can be verified without Kafka.
// It seeds a few finished/in-flight flows and then advances live tasks.
func RunDemo(ctx context.Context, store *Store, pipeline []string, interval time.Duration) error {
	names := map[string]string{
		"info": "Ingestion → Info Algorithm", "infoInfo": "Info Algorithm → Fusion",
		"fusion-suggestion": "Suggestion Intelligence", "decision": "Decision Intelligence",
		"fusion-info": "Fused Intelligence → Info Assessment (Online) + Distribution (fan-out)",
	}
	pod := func(tag string) string { return "demo-" + tag + "-7d9f8c9f45" }
	emit := func(taskID, tag, phase, status, spanID, body string, at time.Time) {
		path := "/output/" + tag
		e := flowagent.TraceEvent{
			Phase: phase, Tag: tag, TaskID: taskID, SpanID: spanID, ParentSpanID: "s-root",
			Method: "POST", Path: path, Status: status, Body: body,
			Pod: pod(tag), Timestamp: at,
		}
		if err := store.Apply(e); err != nil {
			log.Printf("demo apply error: %v", err)
		}
	}
	step := func(taskID, tag string, n int, ok bool, at time.Time) {
		span := fmt.Sprintf("span-%s-%s", taskID, tag)
		status := "200"
		body := fmt.Sprintf(`{"stage":%q,"service":%q,"result":"success"}`, tag, names[tag])
		if !ok {
			status = "503"
			body = `{"error":"downstream unavailable"}`
		}
		emit(taskID, tag, "request", "", span, body, at)
		emit(taskID, tag, "response", status, span, body, at.Add(120*time.Millisecond))
	}

	// Historical seeds: one of each state so all UI paths are visible immediately.
	base := time.Now().Add(-25 * time.Minute)
	seeds := []struct {
		id    string
		count int
		badAt int
	}{
		{id: "demo-complete-1001", count: 5},
		{id: "demo-running-1002", count: 4},
		{id: "demo-running-1003", count: 3},
		{id: "demo-running-1004", count: 1},
		{id: "demo-failed-1005", count: 3, badAt: 3},
	}
	for _, seed := range seeds {
		for i := 0; i < seed.count && i < len(pipeline); i++ {
			tag := pipeline[i]
			step(seed.id, tag, i, seed.badAt != i+1, base.Add(time.Duration(i)*7*time.Second))
		}
	}

	// Live tasks: every tick, advance each active task by one tag and start a new one.
	type activeTask struct {
		id   string
		next int
	}
	active := make([]*activeTask, 0, 4)
	seq := 0
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			now := time.Now()
			remaining := active[:0]
			for _, t := range active {
				if t.next >= len(pipeline) {
					continue
				}
				tag := pipeline[t.next]
				step(t.id, tag, t.next+1, true, now)
				t.next++
				if t.next < len(pipeline) {
					remaining = append(remaining, t)
				}
			}
			active = remaining
			if len(active) < 4 {
				seq++
				id := fmt.Sprintf("demo-live-%04d", seq)
				tag := pipeline[0]
				step(id, tag, 1, true, now)
				active = append(active, &activeTask{id: id, next: 1})
			}
		}
	}
}

// DetailNames returns friendly labels for the ten registered tags.
func DetailNames() map[string]string {
	return map[string]string{
		"info": "Ingestion → Info Algorithm", "infoInfo": "Info Algorithm → Fusion",
		"fusion-suggestion": "Suggestion Intelligence", "decision": "Decision Intelligence",
		"fusion-info": "Fused Intelligence → Info Assessment (Online) + Distribution (fan-out)",
	}
}

// JoinTags is used in the UI title.
func JoinTags(tags []string) string { return strings.Join(tags, " → ") }
