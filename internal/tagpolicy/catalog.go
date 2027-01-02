// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
// Package tagpolicy holds the canonical emission slots of each demo service
// and their built-in fallback tags. The authoritative tag names and each
// tag's producing service live in the Registry (catalog-k8s); tagpolicy is
// only used as a cold-start fallback and by the Registry UI to offer the
// valid producer/slot choices.
package tagpolicy

// Slot is one emission point of a service, keyed by the slot name stored on
// Registry tags. Default is used when Registry has no matching tag.
type Slot struct {
	Name    string            `json:"name"`
	Label   string            `json:"label"`
	Default string            `json:"default"`
	Flows   map[string]string `json:"flows,omitempty"`
	Note    string            `json:"note,omitempty"`
}

// Service describes one demo service by its Kubernetes service name and the
// slots it can emit. CatalogService identifies the corresponding Registry
// service entry when one physical service backs several catalog entries.
type Service struct {
	Key              string            `json:"key"`
	ServiceName      string            `json:"service_name"`
	CatalogService   string            `json:"catalog_service,omitempty"`
	Endpoints        map[string]string `json:"endpoints"`
	EndpointServices map[string]string `json:"endpoint_services,omitempty"`
	Slots            []Slot            `json:"slots"`
}

// Catalog lists the demo services, their endpoint -> slot mapping and
// built-in fallback tags.
func Catalog() []Service {
	return []Service{
		{
			Key: "listen", ServiceName: "listen-service",
			Endpoints: map[string]string{"/ingest": "ingest"},
			Slots: []Slot{{
				Name: "ingest", Label: "Ingestion", Default: "info",
				Flows: map[string]string{"info": "info", "timer": "timer-request"},
				Note:  "First hop; the flow comes from the request body.",
			}},
		},
		{
			Key: "info", ServiceName: "info-service", CatalogService: "svc-info-algorithm",
			Endpoints:        map[string]string{"/processInfo": "process"},
			EndpointServices: map[string]string{"/processInfo": "svc-info-algorithm"},
			Slots:            []Slot{{Name: "process", Label: "Info algorithm", Default: "infoInfo"}},
		},
		// Two additional processors of the same "info" raw data. They share the
		// /processInfo emission slot with the original algorithm; which one runs
		// is decided at runtime by the route's capability selector.
		{
			Key: "info-ml", ServiceName: "info-ml-service", CatalogService: "svc-info-ml",
			Endpoints:        map[string]string{"/processInfo": "process"},
			EndpointServices: map[string]string{"/processInfo": "svc-info-ml"},
			Slots:            []Slot{{Name: "process", Label: "Info algorithm · ML", Default: "infoInfo"}},
		},
		{
			Key: "info-rules", ServiceName: "info-rules-service", CatalogService: "svc-info-rules",
			Endpoints:        map[string]string{"/processInfo": "process"},
			EndpointServices: map[string]string{"/processInfo": "svc-info-rules"},
			Slots:            []Slot{{Name: "process", Label: "Info algorithm · Rules", Default: "infoInfo"}},
		},
		{
			Key: "fusion", ServiceName: "fusion-service",
			Endpoints: map[string]string{
				"/processInfo": "suggestion", "/fuseDecision": "info",
			},
			Slots: []Slot{
				{Name: "suggestion", Label: "Pre-fusion / candidateInfo", Default: "fusion-suggestion",
					Note: "Fusion entry emits candidateInfo for Info Assessment."},
				{Name: "info", Label: "Post-decision / fusionInfo", Default: "fusion-info",
					Note: "Emitted twice in parallel; x-fanout selects /publishInfo vs /distributeInfo."},
			},
		},
		{
			Key: "info-assessment", ServiceName: "info-assessment-service", CatalogService: "svc-info-assessment",
			Endpoints:        map[string]string{"/assessSuggestion": "decision"},
			EndpointServices: map[string]string{"/assessSuggestion": "svc-info-assessment"},
			Slots: []Slot{{Name: "decision", Label: "Confirm candidate / decision", Default: "decision",
				Note: "Default waits for POST /confirm; -auto-assess selects automatically for load tests."}},
		},
		{
			Key: "branch", ServiceName: "branch-service", CatalogService: "svc-distribution",
			Endpoints:        map[string]string{"/assessSuggestion": "decision"},
			EndpointServices: map[string]string{"/assessSuggestion": "svc-distribution"},
			Slots: []Slot{{Name: "decision", Label: "Confirm candidate / decision", Default: "decision",
				Note: "/publishInfo and /distributeInfo are terminal and emit no tag."}},
		},
		{
			Key: "review", ServiceName: "review-service",
			Endpoints: map[string]string{"/approve": "approve", "/reject": "reject"},
			Slots: []Slot{
				{Name: "approve", Label: "Approve", Default: "r3plus"},
				{Name: "reject", Label: "Reject", Default: "complete"},
			},
		},
		{
			Key: "dispatch", ServiceName: "dispatch-service",
			Endpoints: map[string]string{"/sendQB": "send"},
			Slots:     []Slot{{Name: "send", Label: "Dispatch", Default: "complete"}},
		},
	}
}

// ServiceByName returns the catalog entry for a Kubernetes service name.
func ServiceByName(name string) (Service, bool) {
	for _, s := range Catalog() {
		if s.ServiceName == name {
			return s, true
		}
	}
	return Service{}, false
}

// SlotFor resolves the emission slot for one service endpoint.
func (s Service) SlotFor(endpoint string) (string, bool) {
	slot, ok := s.Endpoints[endpoint]
	return slot, ok
}

// FallbackTag returns the built-in tag for a service endpoint and flow.
func (s Service) FallbackTag(endpoint, flow string) string {
	slot, ok := s.SlotFor(endpoint)
	if !ok {
		return ""
	}
	for _, def := range s.Slots {
		if def.Name != slot {
			continue
		}
		if t := def.Flows[flow]; t != "" {
			return t
		}
		return def.Default
	}
	return ""
}
