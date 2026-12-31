// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package demosvc

import (
	"net/http"

	"github.com/vintagefelix/sigilflow/internal/flowclient"
)

// timerTerminal is the sink for timer-fired emitted by the workflow's timer
// engine in flow-engine. The resumed business service acknowledges the
// delayed delivery; no timer-specific Deployment is needed.
func (s *Service) timerTerminal(outcome string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		body := readBody(r)
		writeJSON(w, http.StatusOK, map[string]any{
			"service":      s.name,
			"status":       outcome,
			"taskid":       r.Header.Get(flowclient.HeaderTaskID),
			"timer_id":     jsonField(body, "timer_id"),
			"timer_status": jsonField(body, "timer_status"),
			"order_id":     jsonField(body, "order_id"),
			"fired_at":     jsonField(body, "fired_at"),
		})
	}
}
