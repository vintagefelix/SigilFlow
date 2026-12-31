// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package configcenter

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"
)

// SeedNacosMissing publishes every seed key that does not exist yet in Nacos.
// Existing keys are never modified, so operator edits and upgrades win; it
// only fills the gap left by a brand-new Nacos instance (or a newly added
// default key). The returned count is the number of keys written.
func SeedNacosMissing(ctx context.Context, baseURL, group, tenant string, seed map[string]json.RawMessage) (int, error) {
	api := NewNacosAPI(baseURL, group, tenant)
	// Nacos standalone with embedded storage can take several seconds per
	// publish on a busy laptop cluster; allow more than the UI's default 10s so
	// a first-boot seed does not fail halfway and restart from zero.
	api.HTTPClient = &http.Client{Timeout: 30 * time.Second}
	seeded := 0
	for key, data := range seed {
		if err := validateKey(key); err != nil {
			return seeded, err
		}
		if len(data) == 0 || !json.Valid(data) {
			return seeded, fmt.Errorf("seed %q is not valid JSON", key)
		}
		current, err := api.fetch(ctx, key)
		if err != nil {
			return seeded, fmt.Errorf("check %s: %w", key, err)
		}
		if current != nil {
			continue
		}
		content, err := json.Marshal(struct {
			Version uint64          `json:"version"`
			Data    json.RawMessage `json:"data"`
		}{Version: 1, Data: data})
		if err != nil {
			return seeded, err
		}
		if err := api.publish(ctx, key, content); err != nil {
			return seeded, fmt.Errorf("publish %s: %w", key, err)
		}
		seeded++
	}
	return seeded, nil
}
