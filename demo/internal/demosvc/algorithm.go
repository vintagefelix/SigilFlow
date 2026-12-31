// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package demosvc

import (
	"bytes"
	"net/http"

	"github.com/vintagefelix/sigilflow/internal/flowclient"
)

// NewAlgorithm creates the Info Algorithm service. POST /processInfo
// emits the flow's second tag (infoInfo) through the Registry policy.
// When merging is enabled, the entry endpoint buffers candidates so the
// decider can combine tasks that describe one target; the endpoint path is
// also recorded as the merge point.
func NewAlgorithm(cfg Config) (*Service, error) {
	if cfg.ConfigKey == "" {
		cfg.ConfigKey = "algorithm"
	}
	return newService(cfg, "Algorithm", func(s *Service) error {
		for _, path := range AlgorithmEntryPaths {
			s.mux.HandleFunc("POST "+path, s.algorithm)
		}
		s.merger = newMerger(s, s.mergeCfg.Load().(MergeConfig))
		return nil
	})
}

// AlgorithmEntryPaths are the entry interfaces of the Info Algorithm.
var AlgorithmEntryPaths = []string{"/processInfo"}

// algorithm handles one of the flow-specific entry endpoints. It emits the
// second tag of the chain selected from the Registry (catalog-k8s).
func (s *Service) algorithm(w http.ResponseWriter, r *http.Request) {
	body := readBody(r)
	extra := make(http.Header)
	// Demonstrate a conditional branch: promote the priority from the body into a header.
	if bytes.Contains(body, []byte(`"priority":"high"`)) {
		extra.Set("level", "high")
	}
	// Output tag comes from the Registry for this entry endpoint.
	tag := s.outputTagFromCatalog(r.URL.Path, body)
	ctx := flowclientFromRequest(r)
	// A task that must stop at this algorithm node terminates before the
	// coalescer buffers it: merge decisions and the survivor's downstream emit
	// must not bypass the requested stop point.
	if s.stopAt(r, body) != "" {
		s.emit(w, r, ctx, tag, body, extra)
		return
	}
	// Merge is enabled per service: grouped siblings arriving at this entry
	// point can be coalesced when policy allows it.
	if s.merger != nil && s.mergeCfg.Load().(MergeConfig).Enabled {
		decision := s.merger.Add(&mergeCandidate{ctx: ctx, body: body, extra: extra, path: r.URL.Path})
		s.writeAlgorithmDecision(w, r, ctx, decision, tag, body, extra)
		return
	}
	s.emit(w, r, ctx, tag, body, extra)
}

// writeAlgorithmDecision turns a coalescer result into the HTTP response the
// caller (an the /output listener) expects. A non-merged candidate follows
// the original emit path byte-for-byte. A member gets no emitted block: its
// chain deliberately ends at this algorithm node.
func (s *Service) writeAlgorithmDecision(w http.ResponseWriter, r *http.Request, ctx flowclient.Context, d mergeDecision, tag string, body []byte, extra http.Header) {
	if !d.Merged {
		s.emit(w, r, ctx, tag, body, extra)
		return
	}
	out := map[string]any{
		"service": s.name,
		"received": map[string]string{
			"taskid": ctx.TaskID, "spanid": ctx.SpanID,
			"parent_spanid": r.Header.Get(flowclient.HeaderParentSpanID),
		},
		"merged":   true,
		"merge_id": d.MergeID,
		"survivor": d.SurvivorTaskID,
	}
	if d.Emitted {
		out["emitted"] = map[string]string{"tag": d.Tag, "taskid": ctx.TaskID}
		out["downstream_status"] = d.Downstream
	}
	code := http.StatusOK
	if d.Downstream >= 300 && d.Downstream != 0 {
		code = http.StatusBadGateway
	}
	writeJSON(w, code, out)
}
