// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package demosvc

import "net/http"

// NewDispatch creates the dispatch service: POST /sendQB processes input and emits complete.
func NewDispatch(cfg Config) (*Service, error) {
	if cfg.ConfigKey == "" {
		cfg.ConfigKey = "dispatch"
	}
	return newService(cfg, "Dispatch", func(s *Service) error {
		s.mux.HandleFunc("POST /sendQB", s.dispatch)
		return nil
	})
}

// dispatch handles /sendQB (rewritten from /output/rhqb) and emits complete to end the flow.
func (s *Service) dispatch(w http.ResponseWriter, r *http.Request) {
	body := readBody(r)
	s.emit(w, r, flowclientFromRequest(r), s.outputTagFromCatalog("/sendQB", body), body, nil)
}
