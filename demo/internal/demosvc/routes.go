// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package demosvc

import (
	"encoding/json"
	"fmt"
	"net/url"
	"strings"
	"sync/atomic"

	"github.com/vintagefelix/sigilflow/internal/configcenter"
)

// routeEntry mirrors the routes-k8s entry served by the config center.
// Only the fields needed to build a destination address for transparent mode
// are parsed here; condition evaluation and target weighting remain the
// responsibility of flow-agent, which receives x-flow-tag on every hop.
type routeEntry struct {
	Tag     string `json:"tag"`
	Enabled bool   `json:"enabled"`
	Targets []struct {
		Service string `json:"service"`
		Port    uint32 `json:"port"`
		Weight  uint32 `json:"weight"`
		Rewrite string `json:"rewrite,omitempty"`
	} `json:"targets"`
}

// directRoutes maps an output tag to a downstream service address. It is
// hot-reloaded from routes-k8s and used by flowclient when transparent mode
// removes explicit /output/{tag} calls from business services.
type directRoutes struct {
	byTag atomic.Value // map[string]string
}

func newDirectRoutes() *directRoutes {
	r := &directRoutes{}
	r.byTag.Store(map[string]string{})
	return r
}

func (r *directRoutes) Resolve(tag string) (string, bool) {
	m, _ := r.byTag.Load().(map[string]string)
	u, ok := m[tag]
	return u, ok
}

func (r *directRoutes) apply(e *configcenter.Entry) error {
	if e == nil || len(e.Data) == 0 {
		r.byTag.Store(map[string]string{})
		return nil
	}
	var entries []routeEntry
	if err := json.Unmarshal(e.Data, &entries); err != nil {
		return fmt.Errorf("parse routes-k8s: %w", err)
	}
	out := make(map[string]string, len(entries))
	for _, re := range entries {
		if !re.Enabled || re.Tag == "" {
			continue
		}
		for _, t := range re.Targets {
			if t.Service == "" {
				continue
			}
			port := t.Port
			if port == 0 {
				port = 80
			}
			path := t.Rewrite
			if path == "" || path == "/" {
				path = "/"
			} else if !strings.HasPrefix(path, "/") {
				path = "/" + path
			}
			u := url.URL{
				Scheme: "http",
				Host:   fmt.Sprintf("%s:%d", strings.TrimSuffix(t.Service, "."), port),
				Path:   path,
			}
			out[re.Tag] = u.String()
			break
		}
	}
	r.byTag.Store(out)
	return nil
}
