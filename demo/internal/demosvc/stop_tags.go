// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package demosvc

import (
	"encoding/json"
	"net/http"
	"strings"

	"github.com/vintagefelix/sigilflow/internal/configcenter"
)

// TerminatedTag is the reserved terminal tag emitted when a configured stop
// point is reached. It has no downstream chain: the engine shows the flow as
// terminated rather than completed.
const TerminatedTag = "terminated"

const (
	// StopAtField travels in the business payload from the launch page. Keeping
	// it in the body means every hop (including a manually confirmed assessment)
	// still knows where this particular task must terminate.
	StopAtField = "stop_at"
	// StopReasonField is the human-readable reason supplied by the launch page.
	// It is only used when the per-task marker actually caused this stop.
	StopReasonField = "stop_reason"
	// StopAtHeader is the equivalent marker for callers that cannot change the
	// payload; ingest promotes it into the body before the first emission.
	StopAtHeader = "X-Stop-At"
)

// StopTags is the set of incoming tags that terminate a flow at this service.
type StopTags map[string]bool

func parseStopTags(e *configcenter.Entry) StopTags {
	out := StopTags{}
	if e == nil || len(e.Data) == 0 || e.Deleted {
		return out
	}
	var raw struct {
		StopTags []string `json:"stop_tags"`
	}
	if json.Unmarshal(e.Data, &raw) != nil {
		return out
	}
	for _, tag := range raw.StopTags {
		if tag = strings.TrimSpace(tag); tag != "" {
			out[tag] = true
		}
	}
	return out
}

// incomingTag returns the tag that caused this service call. The flow-agent
// proxy sets x-flow-tag from the matched route; the /output/<tag> fallback
// keeps local callers working.
func incomingTag(r *http.Request) string {
	if tag := strings.TrimSpace(r.Header.Get("X-Flow-Tag")); tag != "" {
		return tag
	}
	const marker = "/output/"
	if i := strings.Index(r.URL.Path, marker); i >= 0 {
		tag := strings.SplitN(strings.TrimPrefix(r.URL.Path[i:], marker), "/", 2)[0]
		if tag != "" {
			return tag
		}
	}
	return ""
}

// stopAt returns the incoming tag that must terminate this task. A per-task
// marker in the payload (or header) wins for that task only; the service-level
// Nacos stop_tags policy still applies to every task as before.
func (s *Service) stopAt(r *http.Request, body []byte) string {
	tag := incomingTag(r)
	if tag == "" {
		return ""
	}
	stop := strings.TrimSpace(r.Header.Get(StopAtHeader))
	if stop == "" {
		stop = strings.TrimSpace(jsonField(body, StopAtField))
	}
	if stop != "" && stop == tag {
		return tag
	}
	cfg, _ := s.stopTags.Load().(StopTags)
	if cfg[tag] {
		return tag
	}
	return ""
}
