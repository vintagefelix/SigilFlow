// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package demosvc

import (
	"encoding/json"
	"regexp"
	"strings"

	"github.com/vintagefelix/sigilflow/internal/configcenter"
	"github.com/vintagefelix/sigilflow/internal/tagpolicy"
)

// RegistryTag is one tag entry from the Registry (catalog-k8s). Each tag is
// globally unique and bound to one producing service and one emission slot.
// Flow is optional: "*" or empty means any flow, otherwise the tag applies
// only to that flow (used by the Listener to pick info / saga).
type RegistryTag struct {
	ID          string `json:"id"`
	Name        string `json:"name"`
	Description string `json:"description"`
	Producer    string `json:"producer"`
	Slot        string `json:"slot"`
	Flow        string `json:"flow,omitempty"`
}

// RegistryService is the service subset of catalog-k8s needed to map a
// Registry service ID to its Kubernetes address.
type RegistryService struct {
	ID      string `json:"id"`
	Name    string `json:"name"`
	Address string `json:"address"`
}

// RegistryCatalog is the authoritative tag policy watched by every demo
// service from catalog-k8s.
type RegistryCatalog struct {
	Services []RegistryService `json:"services"`
	Tags     []RegistryTag     `json:"tags"`
}

var validRegistryTag = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._\-]*$`)

func normalizeRegistryTag(v string) string {
	t := strings.TrimSpace(v)
	t = strings.TrimPrefix(t, "/output/")
	t = strings.Trim(t, "/")
	if !validRegistryTag.MatchString(t) {
		return ""
	}
	return t
}

// parseRegistryCatalog reads the Registry document; malformed data falls back
// to tagpolicy defaults rather than breaking a running service.
func parseRegistryCatalog(e *configcenter.Entry) RegistryCatalog {
	var cat RegistryCatalog
	if e == nil || len(e.Data) == 0 || e.Deleted {
		return cat
	}
	if err := json.Unmarshal(e.Data, &cat); err != nil {
		return RegistryCatalog{}
	}
	return cat
}

// producerIDs returns the Registry service IDs backed by this Kubernetes
// service name and endpoint. A tagpolicy endpoint hint disambiguates entries
// that share one physical address.
func (c RegistryCatalog) producerIDs(serviceName, endpoint string) map[string]bool {
	ids := map[string]bool{}
	if svc, ok := tagpolicy.ServiceByName(serviceName); ok {
		if id, ok := svc.EndpointServices[endpoint]; ok {
			ids[id] = true
			return ids
		}
		if svc.CatalogService != "" {
			ids[svc.CatalogService] = true
		}
	}
	for _, s := range c.Services {
		host := strings.Split(s.Address, ":")[0]
		host = strings.TrimSuffix(host, ".default.svc.cluster.local")
		if host == serviceName {
			ids[s.ID] = true
		}
	}
	return ids
}

// resolveTag finds the tag emitted by one service endpoint for the given flow.
// An exact flow match wins over a wildcard ("*" or empty).
func (c RegistryCatalog) resolveTag(serviceName, endpoint, flow string) string {
	svc, ok := tagpolicy.ServiceByName(serviceName)
	if !ok {
		return ""
	}
	endpoint = strings.TrimPrefix(strings.TrimSpace(endpoint), "/")
	endpoint = "/" + endpoint
	slot, ok := svc.SlotFor(endpoint)
	if !ok {
		return ""
	}
	ids := c.producerIDs(serviceName, endpoint)
	wildcard := ""
	for _, t := range c.Tags {
		if !ids[t.Producer] || t.Slot != slot {
			continue
		}
		name := normalizeRegistryTag(t.Name)
		if name == "" {
			continue
		}
		if t.Flow == flow {
			return name
		}
		if (t.Flow == "" || t.Flow == "*") && wildcard == "" {
			wildcard = name
		}
	}
	return wildcard
}

func (s *Service) registryCatalog() RegistryCatalog {
	v, _ := s.registryTags.Load().(RegistryCatalog)
	return v
}

// outputTagFromCatalog resolves the tag for one emission endpoint using the
// Registry, falling back to tagpolicy defaults when the registry has no entry.
func (s *Service) outputTagFromCatalog(endpoint string, body []byte) string {
	serviceName := s.cfg.ServiceName
	if serviceName == "" && s.cfg.ConfigKey != "" {
		serviceName = s.cfg.ConfigKey + "-service"
	}
	flow := stringField(body)
	if flow == "" {
		flow = "info"
	}
	if t := s.registryCatalog().resolveTag(serviceName, endpoint, flow); t != "" {
		return t
	}
	if svc, ok := tagpolicy.ServiceByName(serviceName); ok {
		return svc.FallbackTag(endpoint, flow)
	}
	return ""
}

// effectiveOutputTags reports the tag each endpoint of this service would emit
// for each flow; exposed on GET /config so a Registry change can be verified
// without running a flow.
func (s *Service) effectiveOutputTags() map[string]map[string]string {
	out := map[string]map[string]string{}
	svc, ok := tagpolicy.ServiceByName(s.cfg.ServiceName)
	if !ok {
		return out
	}
	for endpoint := range svc.Endpoints {
		byFlow := map[string]string{}
		for _, flow := range []string{"info", "saga", "timer"} {
			byFlow[flow] = s.outputTagFromCatalog(endpoint, []byte(`{"flow":"`+flow+`"}`))
		}
		out[endpoint] = byFlow
	}
	return out
}
