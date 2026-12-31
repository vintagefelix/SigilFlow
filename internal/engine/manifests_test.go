// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0

package engine

import (
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// serviceBlock returns the YAML document of the Service named name. Keeping the
// check text-based avoids adding a YAML dependency to this module.
func serviceBlock(t *testing.T, file, name string) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("..", "..", "demo", "k8s", file))
	if err != nil {
		t.Fatalf("read %s: %v", file, err)
	}
	nameRE := regexp.MustCompile(`(?m)^\s*name:\s*` + regexp.QuoteMeta(name) + `\s*$`)
	for _, doc := range strings.Split(string(b), "\n---") {
		if !strings.Contains(doc, "kind: Service") {
			continue
		}
		if nameRE.MatchString(doc) {
			return doc
		}
	}
	t.Fatalf("Service %q not found in %s", name, file)
	return ""
}

// TestExternalServicesUseFixedNodePorts guards the stable access endpoints. If
// one of these Services drifts back to ClusterIP, every rollout would again
// require a manual kubectl port-forward.
// TestDurableWorkLogWiring guards the PostgreSQL-backed resume path. Every
// demo flow-agent must write the durable log, the engine must read it, and
// the database itself must sit on a PVC (emptyDir would lose history again).
func TestDurableWorkLogWiring(t *testing.T) {
	root := filepath.Join("..", "..", "demo", "k8s")
	read := func(name string) string {
		b, err := os.ReadFile(filepath.Join(root, name))
		if err != nil {
			t.Fatalf("read %s: %v", name, err)
		}
		return string(b)
	}
	pg := read("postgres.yaml")
	for _, want := range []string{"kind: PersistentVolumeClaim", "name: postgres-data", "image: postgres:16", "claimName: postgres-data"} {
		if !strings.Contains(pg, want) {
			t.Errorf("postgres.yaml missing %q", want)
		}
	}
	if strings.Contains(pg, "emptyDir") {
		t.Error("postgres.yaml must not use emptyDir: unfinished tasks would be lost on restart")
	}
	for _, name := range []string{"demo-services.yaml", "info.yaml", "flow-engine.yaml"} {
		body := read(name)
		if !strings.Contains(body, "-pg-dsn=postgres://") {
			t.Errorf("%s does not enable the durable work log", name)
		}
		if !strings.Contains(body, "image: sigilflow:") {
			t.Errorf("%s does not use a sigilflow image", name)
		}
	}
	// Every demo flow-agent writes the log: eight pod-local sidecars
	// (six demo services + two info pods).
	count := strings.Count(read("demo-services.yaml"), "-pg-dsn=") +
		strings.Count(read("info.yaml"), "-pg-dsn=")
	if count != 8 {
		t.Errorf("pg-dsn on %d flow-agents, want 8", count)
	}
	// No flow-agent proxys remain: the Go flow-agent serves /output/{tag} directly.
	for _, name := range []string{"demo-services.yaml", "info.yaml", "joinagent.yaml", "pod-local.yaml", "controlplane.yaml", "flow-engine.yaml"} {
		body := read(name)
		if strings.Contains(body, "envoyproxy/envoy") || strings.Contains(body, "-xds=") {
			t.Errorf("%s still references flow-agent or xDS", name)
		}
	}
	if got := strings.Count(read("demo-services.yaml"), "-proxy=:10000") + strings.Count(read("info.yaml"), "-proxy=:10000"); got != 8 {
		t.Errorf("-proxy=:10000 on %d flow-agents, want 8", got)
	}
}

// TestRegistryCatalogIsSeeded guards the cold-start Registry: catalog-k8s is
// the single authority for runtime tags, every tag has a unique name and a
// producing service, and no service dataId still carries output_tags.
func TestRegistryCatalogIsSeeded(t *testing.T) {
	b, err := os.ReadFile(filepath.Join("..", "..", "demo", "configs", "k8s", "configcenter-seed.json"))
	if err != nil {
		t.Fatal(err)
	}
	var seed map[string]json.RawMessage
	if err := json.Unmarshal(b, &seed); err != nil {
		t.Fatalf("seed is not valid JSON: %v", err)
	}
	for _, key := range []string{
		"listen", "info", "algorithm", "fusion",
		"info-assessment", "branch", "review", "dispatch",
	} {
		raw, ok := seed[key]
		if !ok {
			t.Errorf("seed has no %q dataId", key)
			continue
		}
		var doc map[string]json.RawMessage
		if json.Unmarshal(raw, &doc) != nil {
			t.Errorf("%q is not a JSON object", key)
			continue
		}
		if _, ok := doc["output_tags"]; ok {
			t.Errorf("%q still carries an output_tags block", key)
		}
	}
	var cat struct {
		Services []struct {
			ID string `json:"id"`
		} `json:"services"`
		Tags []struct {
			Name, Producer, Slot string
		} `json:"tags"`
	}
	if err := json.Unmarshal(seed["catalog-k8s"], &cat); err != nil {
		t.Fatalf("catalog-k8s invalid: %v", err)
	}
	ids := map[string]bool{}
	for _, s := range cat.Services {
		ids[s.ID] = true
	}
	names := map[string]bool{}
	for _, tag := range cat.Tags {
		if names[tag.Name] {
			t.Errorf("duplicate tag name %q", tag.Name)
		}
		names[tag.Name] = true
		if !ids[tag.Producer] {
			t.Errorf("tag %q has unknown producer %q", tag.Name, tag.Producer)
		}
		if tag.Slot == "" {
			t.Errorf("tag %q has no emission slot", tag.Name)
		}
	}
	for _, want := range []string{"info", "infoInfo", "fusion-suggestion", "decision", "fusion-info"} {
		if !names[want] {
			t.Errorf("catalog-k8s is missing tag %q", want)
		}
	}
	var routes []struct {
		Tag     string `json:"tag"`
		Targets []struct {
			Service string `json:"service"`
			Port    int    `json:"port"`
			Rewrite string `json:"rewrite"`
		} `json:"targets"`
	}
	if err := json.Unmarshal(seed["routes-k8s"], &routes); err != nil {
		t.Fatalf("routes-k8s invalid: %v", err)
	}
	rewrites := map[string]bool{}
	for _, r := range routes {
		for _, tgt := range r.Targets {
			rewrites[tgt.Rewrite] = true
			// Engine commands (/api/v1/*) must reach flow-engine, never the
			// listen-service replay gateway (which has no port-80 listener).
			if strings.HasPrefix(tgt.Rewrite, "/api/v1/") &&
				(tgt.Service != "flow-engine.default.svc.cluster.local" || tgt.Port != 80) {
				t.Errorf("engine route tag %q points to %s:%d (%s), want flow-engine.default.svc.cluster.local:80",
					r.Tag, tgt.Service, tgt.Port, tgt.Rewrite)
			}
		}
	}
	for _, want := range []string{"/processInfo", "/api/v1/waits/request", "/fuseDecision", "/publishInfo", "/distributeInfo", "/terminated", "/api/v1/timers/request", "/timer/due"} {
		if !rewrites[want] {
			t.Errorf("routes-k8s is missing rewrite %q", want)
		}
	}
}

// TestControlplaneServiceName guards the standalone REST registry names.
func TestControlplaneServiceName(t *testing.T) {
	root := filepath.Join("..", "..", "demo", "k8s")
	cp, err := os.ReadFile(filepath.Join(root, "controlplane.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(cp), "name: sigilflow-controlplane") ||
		!strings.Contains(string(cp), "app: sigilflow-controlplane") {
		t.Error("controlplane.yaml must name both the workload and selector sigilflow-controlplane")
	}
	serviceBlock(t, "controlplane.yaml", "sigilflow-controlplane")
	if strings.Contains(string(cp), "dflow") {
		t.Error("old dflow service name survived the rename")
	}
}

// A 1000-task launch produces thousands of Kafka/PG events on the single-node
// demo VM. The flow-engine needs enough CPU and a tolerant liveness probe so it
// does not get killed mid-batch (which would abort the in-flight launch).
func TestEngineBurstLoadSettings(t *testing.T) {
	b, err := os.ReadFile(filepath.Join("..", "..", "demo", "k8s", "flow-engine.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	body := string(b)
	for _, want := range []string{
		`timeoutSeconds: 5`,
		`failureThreshold: 5`,
		`cpu: 2000m`,
		`memory: 1Gi`,
		`reserve-stock,charge-payment,redeem-coupon,confirm-order`,
		`trigger-compensation,restore-coupon,refund-payment,release-stock,compensate-order`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("flow-engine.yaml is missing burst-load setting %q", want)
		}
	}
}

func TestExternalServicesUseFixedNodePorts(t *testing.T) {
	cases := []struct {
		file, name string
		ports      []string
	}{
		{"flow-engine.yaml", "flow-engine", []string{"30190"}},
		{"demo-services.yaml", "listen-service", []string{"30081"}},
		{"nacos.yaml", "nacos", []string{"30848", "30849"}},
	}
	typeRE := regexp.MustCompile(`(?m)^\s*type:\s*NodePort\s*$`)
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			doc := serviceBlock(t, c.file, c.name)
			if !typeRE.MatchString(doc) {
				t.Fatalf("%s is not type: NodePort; a per-session port-forward would be required again", c.name)
			}
			for _, p := range c.ports {
				re := regexp.MustCompile(`(?m)^\s*nodePort:\s*` + p + `\s*$`)
				if !re.MatchString(doc) {
					t.Errorf("missing fixed nodePort %s on Service %s", p, c.name)
				}
			}
		})
	}
}

// TestCatalogFlowEdgesResolveInterfaces guards the Visual Orchestration
// Save and Deploy validation: every connection must point at a REST interface
// owned by its downstream service, including the workflow-driven Timer Process.
func TestCatalogFlowEdgesResolveInterfaces(t *testing.T) {
	b, err := os.ReadFile(filepath.Join("..", "..", "demo", "configs", "k8s", "configcenter-seed.json"))
	if err != nil {
		t.Fatal(err)
	}
	var seed map[string]json.RawMessage
	if err := json.Unmarshal(b, &seed); err != nil {
		t.Fatal(err)
	}
	var cat struct {
		Services []struct {
			ID         string `json:"id"`
			Interfaces []struct {
				ID string `json:"id"`
			} `json:"interfaces"`
		} `json:"services"`
		Flows []struct {
			ID    string `json:"id"`
			Graph struct {
				Nodes []struct {
					ID        string `json:"id"`
					ServiceID string `json:"serviceId"`
				} `json:"nodes"`
				Edges []struct {
					ID          string `json:"id"`
					To          string `json:"to"`
					InterfaceID string `json:"interfaceId"`
				} `json:"edges"`
			} `json:"graph"`
		} `json:"_flows"`
	}
	if err := json.Unmarshal(seed["catalog-k8s"], &cat); err != nil {
		t.Fatalf("catalog-k8s invalid: %v", err)
	}
	services := map[string]map[string]bool{}
	for _, s := range cat.Services {
		ifaces := map[string]bool{}
		for _, i := range s.Interfaces {
			ifaces[i.ID] = true
		}
		services[s.ID] = ifaces
	}
	for _, f := range cat.Flows {
		nodes := map[string]string{}
		for _, n := range f.Graph.Nodes {
			nodes[n.ID] = n.ServiceID
		}
		for _, e := range f.Graph.Edges {
			svc := nodes[e.To]
			if !services[svc][e.InterfaceID] {
				t.Errorf("flow %s edge %s -> node %s: interface %q is not on service %q", f.ID, e.ID, e.To, e.InterfaceID, svc)
			}
		}
	}
}

// TestCatalogWorkflowAddressMatchesTracePod guards the Task Tracking diagram:
// the Workflow Engine emits confirm-order / trigger-compensation through
// the replay gateway backed by the listen-service Pod's flow-agent proxy, so its catalog
// address must name that Pod (podMatches in nodeStatuses) or the node stays
// grey after a Saga completes.
func TestCatalogWorkflowAddressMatchesTracePod(t *testing.T) {
	b, err := os.ReadFile(filepath.Join("..", "..", "demo", "configs", "k8s", "configcenter-seed.json"))
	if err != nil {
		t.Fatal(err)
	}
	var seed map[string]json.RawMessage
	if err := json.Unmarshal(b, &seed); err != nil {
		t.Fatal(err)
	}
	var cat struct {
		Services []struct {
			ID      string `json:"id"`
			Address string `json:"address"`
		} `json:"services"`
	}
	if err := json.Unmarshal(seed["catalog-k8s"], &cat); err != nil {
		t.Fatal(err)
	}
	for _, s := range cat.Services {
		if s.ID == "svc-workflow" && strings.Split(s.Address, ".")[0] != "listen-service" {
			t.Errorf("svc-workflow address = %q, want listen-service pod (replay gateway proxy)", s.Address)
		}
	}
}

// TestSeedFlowLayoutsAreStable guards the hand-tuned canvas coordinates stored
// in catalog-k8s._flows. Visual Orchestration loads x/y verbatim and saves them
// back; rebuilding the graph from routes-k8s or running Auto Layout discards
// those positions. This test fails when a future edit drops coordinates,
// overlaps boxes, or rearranges the vertical Manual Process chain.
func TestSeedFlowLayoutsAreStable(t *testing.T) {
	b, err := os.ReadFile(filepath.Join("..", "..", "demo", "configs", "k8s", "configcenter-seed.json"))
	if err != nil {
		t.Fatal(err)
	}
	var seed map[string]json.RawMessage
	if err := json.Unmarshal(b, &seed); err != nil {
		t.Fatal(err)
	}
	var cat struct {
		GraphVersion int `json:"graphVersion"`
		Flows        []struct {
			ID    string `json:"id"`
			Name  string `json:"name"`
			Graph struct {
				Nodes []struct {
					ID string   `json:"id"`
					X  *float64 `json:"x"`
					Y  *float64 `json:"y"`
				} `json:"nodes"`
			} `json:"graph"`
		} `json:"_flows"`
	}
	if err := json.Unmarshal(seed["catalog-k8s"], &cat); err != nil {
		t.Fatal(err)
	}
	if cat.GraphVersion < 3 {
		t.Fatalf("graphVersion = %d, want >= 3 so migrateGraph preserves saved coordinates", cat.GraphVersion)
	}
	if len(cat.Flows) < 5 {
		t.Fatalf("found %d flows, want at least 5", len(cat.Flows))
	}
	byID := map[string]map[string]*float64{}
	for _, f := range cat.Flows {
		if len(f.Graph.Nodes) == 0 {
			t.Errorf("flow %q has no nodes", f.ID)
			continue
		}
		for i, n := range f.Graph.Nodes {
			if n.X == nil || n.Y == nil {
				t.Errorf("flow %q node %q is missing x/y coordinates", f.ID, n.ID)
				continue
			}
			// Canvas coordinates are world coordinates and may be negative; only
			// NaN/Inf are invalid. Keep the seed faithful to the layout saved in
			// the live registry instead of snapping nodes back to the origin.
			if math.IsNaN(*n.X) || math.IsNaN(*n.Y) || math.IsInf(*n.X, 0) || math.IsInf(*n.Y, 0) {
				t.Errorf("flow %q node %q has non-finite coordinates", f.ID, n.ID)
			}
			// Guard against collapsed boxes: hand-tuned layouts may tuck nodes
			// closer than the nominal box height, so only flag boxes whose centers
			// are nearly on top of each other.
			for _, m := range f.Graph.Nodes[:i] {
				if m.X == nil || m.Y == nil {
					continue
				}
				if *n.X-*m.X < 120 && *m.X-*n.X < 120 && *n.Y-*m.Y < 60 && *m.Y-*n.Y < 60 {
					t.Errorf("flow %q nodes %q and %q overlap at (%.0f,%.0f) / (%.0f,%.0f)",
						f.ID, m.ID, n.ID, *m.X, *m.Y, *n.X, *n.Y)
				}
			}
			byID[f.ID+"/"+n.ID] = map[string]*float64{"x": n.X, "y": n.Y}
		}
	}
	// Manual Process is laid out as a top-down chain (strictly increasing y),
	// ending in two side-by-side parallel boxes at the same height.
	chain := []string{
		"node-info-ingest", "node-info-algorithm", "node-info-fusion-suggest",
		"node-info-assessment-wait", "node-info-fusion-fused", "node-info-assessment-online",
	}
	var lastY, lastX float64
	for i, id := range chain {
		pos := byID["flow-manual/"+id]
		if pos == nil {
			t.Fatalf("flow-manual is missing node %q", id)
		}
		if i > 0 && *pos["y"] <= lastY {
			t.Errorf("flow-manual node %q y = %.0f, want > previous y %.0f", id, *pos["y"], lastY)
		}
		lastY, lastX = *pos["y"], *pos["x"]
	}
	parallel := byID["flow-manual/node-info-distribution"]
	if parallel == nil {
		t.Fatal("flow-manual is missing node-info-distribution")
	}
	if dy := *parallel["y"] - lastY; dy < -40 || dy > 40 {
		t.Errorf("flow-manual node-info-distribution y = %.0f, want within 40 of the parallel sibling %.0f", *parallel["y"], lastY)
	}
	if *parallel["x"] <= lastX {
		t.Errorf("flow-manual node-info-distribution x = %.0f, want right of its parallel sibling x = %.0f", *parallel["x"], lastX)
	}
}
