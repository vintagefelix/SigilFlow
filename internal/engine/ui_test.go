// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package engine

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"regexp"
	"strings"
	"testing"
	"time"
)

// testStore is defined in store_test.go and reused within the same package.

func TestUIPagesAreServed(t *testing.T) {
	h := NewHTTPServer(testStore(t)).Handler()
	allNavLinks := []string{
		`href="index.html"`, `href="config.html"`, `href="design.html"`,
		`href="registry.html"`, `href="resume.html"`,
		`href="launch.html"`, `href="ops.html"`,
	}
	for _, tc := range []struct {
		path  string
		want  string
		links []string
	}{
		{"/", "Task Tracking", allNavLinks},
		{"/index.html", "Task Tracking", allNavLinks},
		{"/config", "Flow Configuration", allNavLinks},
		{"/config.html", "Flow Configuration", allNavLinks},
		{"/design", "Visual Orchestration", allNavLinks},
		{"/design.html", "Visual Orchestration", allNavLinks},
		{"/registry", "Registry", allNavLinks},
		{"/registry.html", "Registry", allNavLinks},
		{"/resume", "Resume Control", allNavLinks},
		{"/resume.html", "Resume Control", allNavLinks},
		{"/launch", "Test Launch", allNavLinks},
		{"/launch.html", "Test Launch", allNavLinks},
		{"/ops", "Operations", allNavLinks},
		{"/ops.html", "Operations", allNavLinks},
	} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, tc.path, nil))
		if w.Code != http.StatusOK {
			t.Errorf("GET %s = %d, want 200", tc.path, w.Code)
		}
		if ct := w.Header().Get("Content-Type"); !strings.HasPrefix(ct, "text/html") {
			t.Errorf("GET %s content-type = %q", tc.path, ct)
		}
		if !strings.Contains(w.Body.String(), tc.want) {
			t.Errorf("GET %s body does not contain %q", tc.path, tc.want)
		}
		for _, link := range tc.links {
			if !strings.Contains(w.Body.String(), link) {
				t.Errorf("GET %s body missing nav link %s", tc.path, link)
			}
		}
	}
}

// TestTrackingPageKeepsColumnWidthsFixed locks in the two-column grid geometry.
// Without minmax(0, 1fr) and a constrained SVG, selecting a task lets the
// diagram's intrinsic width expand the detail column and squeeze the list.
func TestTrackingPageKeepsColumnWidthsFixed(t *testing.T) {
	w := httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/index.html", nil))
	body := w.Body.String()
	for _, rule := range []string{
		"minmax(420px, 40%) minmax(0, 1fr)",
		".panel { min-width: 0;",
		".detail { min-width: 0;",
		".detail-body { min-width: 0;",
		".flow-diagram svg { display: block; margin: 0 auto; max-width: 100%; height: auto; max-height: none; }",
	} {
		if !strings.Contains(body, rule) {
			t.Errorf("tracking page missing fixed-column rule %q", rule)
		}
	}
}

func TestTrackingPageMarksTerminatedService(t *testing.T) {
	w := httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/index.html", nil))
	body := w.Body.String()
	for _, want := range []string{
		".fd-node.stopped rect", "stopped: \"Terminated\"", "fd-stop-reason",
		"function renderStopInfo", "Termination", "Reason:", "Cyan = terminated at this service",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("tracking page missing terminated marker %q", want)
		}
	}
}

func TestCommonCSSServed(t *testing.T) {
	w := httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/common.css", nil))
	if w.Code != http.StatusOK {
		t.Fatalf("GET /common.css = %d, want 200", w.Code)
	}
	if ct := w.Header().Get("Content-Type"); !strings.HasPrefix(ct, "text/css") {
		t.Errorf("GET /common.css content-type = %q", ct)
	}
	for _, rule := range []string{
		"scrollbar-gutter: stable",
		"position: sticky",
		"height: 64px",
		"flex-wrap: nowrap",
		".nav > a:nth-child(1)",
		".nav > a:nth-child(4)",
		".nav-more {",
		".nav-more.open .nav-menu",
		".brand {",
	} {
		if !strings.Contains(w.Body.String(), rule) {
			t.Errorf("shared stylesheet missing fixed-geometry rule %q", rule)
		}
	}
}

func TestCommonJSServed(t *testing.T) {
	w := httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/common.js", nil))
	if w.Code != http.StatusOK {
		t.Fatalf("GET /common.js = %d, want 200", w.Code)
	}
	if ct := w.Header().Get("Content-Type"); !strings.HasPrefix(ct, "application/javascript") {
		t.Errorf("GET /common.js content-type = %q", ct)
	}
	for _, want := range []string{`.nav-more`, `nav-more-btn`, `"aria-expanded"`, `"Escape"`, `"DOMContentLoaded"`, `document.readyState`} {
		if !strings.Contains(w.Body.String(), want) {
			t.Errorf("/common.js missing dropdown behaviour %q", want)
		}
	}
}

// TestManagementPagesShareFixedNav guards against the top navigation bar
// drifting between pages. All seven pages must link the same stylesheet and
// render identical nav markup; only the active link may differ.
func TestManagementPagesShareFixedNav(t *testing.T) {
	pages := map[string]string{
		"index.html":    uiHTML,
		"config.html":   configUIHTML,
		"launch.html":   launchUIHTML,
		"design.html":   designUIHTML,
		"registry.html": registryUIHTML,
		"resume.html":   resumeUIHTML,
		"service.html":  serviceUIHTML,
	}
	navRe := regexp.MustCompile(`(?s)<nav class="nav">(.*?)</nav>`)
	gapRe := regexp.MustCompile(`>\s+<`)
	normalize := func(nav string) string {
		nav = strings.ReplaceAll(nav, ` class="on"`, "")
		return strings.TrimSpace(gapRe.ReplaceAllString(nav, "><"))
	}
	want := ""
	for name, body := range pages {
		if !strings.Contains(body, `href="common.css"`) {
			t.Errorf("%s does not load common.css", name)
		}
		if !strings.Contains(body, `src="common.js"`) {
			t.Errorf("%s does not load common.js", name)
		}
		for _, chrome := range []string{`<div class="app">`, `<div class="logo">`, `<div class="top-actions">`} {
			if !strings.Contains(body, chrome) {
				t.Errorf("%s is missing shared header chrome %s", name, chrome)
			}
		}
		m := navRe.FindStringSubmatch(body)
		if m == nil {
			t.Errorf("%s has no nav block", name)
			continue
		}
		got := normalize(m[1])
		if want == "" {
			want = got
		} else if got != want {
			t.Errorf("%s nav markup differs from the shared nav\n got: %s\nwant: %s", name, got, want)
		}
		for _, bad := range []string{
			`.topbar{`, `.topbar {`, `.nav a{`, `.nav a {`, `.nav a.on`,
			`.logo{`, `.logo {`, `.top-actions{`, `.top-actions {`,
		} {
			if strings.Contains(body, bad) {
				t.Errorf("%s still defines a page-level %s rule", name, bad)
			}
		}
	}
	if want == "" {
		t.Fatal("no nav block found in any page")
	}
}

func TestDesignPageKeepsTagsOnConnectionsOnly(t *testing.T) {
	w := httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/design", nil))
	body := w.Body.String()
	for _, bad := range []string{
		"<h4>Output tags</h4>",
		"No output tag on this service yet.",
		"const outTags=",
		"This tag is emitted by the upstream service.",
	} {
		if strings.Contains(body, bad) {
			t.Errorf("/design still contains service-node tag wording %q", bad)
		}
	}
	for _, want := range []string{
		"Tag carried by this connection",
		"downstream calls are configured on its outgoing lines",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("/design is missing connection-only wording %q", want)
		}
	}
}

func TestDesignPageCanConfigureEndMarker(t *testing.T) {
	w := httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/design", nil))
	body := w.Body.String()
	for _, want := range []string{
		"Flow end marker",
		`id="nodeEnd"`,
		"n.end=true",
		"delete n.end",
		`<span class="chip end">END</span>`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("/design is missing end-marker control %q", want)
		}
	}
}

func TestTrackingPageRendersSharedFlowDiagram(t *testing.T) {
	w := httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/", nil))
	body := w.Body.String()
	for _, want := range []string{
		"catalog-k8s",
		"renderFlowDiagram",
		"nodeStatuses",
		"fd-node.done rect",
		"fd-node.failed rect",
		"Green = completed · Cyan = terminated at this service · Red = failed",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("/ is missing shared flow diagram support %q", want)
		}
	}
	if strings.Contains(body, "renderPipeline(f)") {
		t.Error("/ still renders the old tag-only pipeline")
	}
}

func TestDesignPageCanNameEachFlow(t *testing.T) {
	w := httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/design", nil))
	body := w.Body.String()
	for _, want := range []string{"renameFlowBtn", "Name for the new flow", "Flow name"} {
		if !strings.Contains(body, want) {
			t.Errorf("/design is missing flow naming support %q", want)
		}
	}
}

func TestTrackingPageShowsFlowType(t *testing.T) {
	w := httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/", nil))
	body := w.Body.String()
	for _, want := range []string{"taskFlowName", "Flow Type", "Flow: "} {
		if !strings.Contains(body, want) {
			t.Errorf("/ is missing flow type display %q", want)
		}
	}
}

func TestTrackingPageIdentifiesFlowByTagsNotName(t *testing.T) {
	w := httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/", nil))
	body := w.Body.String()
	for _, want := range []string{
		"flowTagOverlap",
		"A flow name is user configurable",
		"flowTagOverlap(x, f) * 10",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("/ is missing tag-based flow matching %q", want)
		}
	}
}

func TestUIPagesUseConvergentTagModel(t *testing.T) {
	h := NewHTTPServer(testStore(t)).Handler()
	for _, path := range []string{"/", "/config"} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
		if w.Code != http.StatusOK {
			t.Fatalf("GET %s = %d", path, w.Code)
		}
		body := w.Body.String()
		for _, want := range []string{"info", "infoInfo",
			"fusion-suggestion", "decision", "fusion-info"} {
			if !strings.Contains(body, want) {
				t.Errorf("GET %s is missing convergent tag %q", path, want)
			}
		}
		for _, bad := range []string{"r3plus", "rhqb", "op-info-final", "sar", "sarInfo", "sar-suggestion",
			"rd-suggestion", "rd-decision", "rd-fusion-info", "optical", "opticalInfo", "irInfo",
			"op-suggestion", "op-decision", "op-fusion-info",
			"ir-suggestion", "ir-decision", "ir-fusion-info"} {
			if strings.Contains(body, bad) {
				t.Errorf("GET %s still references removed tag %q", path, bad)
			}
		}
	}
}

func TestTrackingPageColorsTerminalNode(t *testing.T) {
	w := httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/", nil))
	body := w.Body.String()
	for _, want := range []string{
		"mark(e.from, st, false, order, true)",
		"mark(e.to, st, true, order)",
		"A terminal node may have no",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("/ is missing terminal-node coloring support %q", want)
		}
	}
}

func TestTrackingPageDiagramLeavesRoomForEdgeLabels(t *testing.T) {
	w := httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/", nil))
	body := w.Body.String()
	for _, want := range []string{
		"y: 12 + (n.y - minY)", // keep design canvas coordinates
		".detail { min-width: 0; min-height: 0; overflow-y: auto; }", // right pane owns the scrollbar
		"width=\"${maxX - minX}\"",                                   // 1:1 SVG sizing keeps labels legible
		"const mx = (x1 + x2) / 2, my = (y1 + y2) / 2;",              // label sits in the gap centre
		"d: `M ${x1} ${ah} H ${x2}`",                                 // horizontal rank edges stay between boxes
		"fd-edge-dest",                                               // second line shows the target service
	} {
		if !strings.Contains(body, want) {
			t.Errorf("/ is missing readable-edge-label support %q", want)
		}
	}
}

// TestTrackingPageSplitViewportLayout locks in the two-column, viewport-height
// layout: a wider left column presents all 10 compact task rows without a
// scrollbar, while the narrower right column owns the only scrollbar for the
// diagram and Call Details.
func TestTrackingPageSplitViewportLayout(t *testing.T) {
	w := httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/", nil))
	body := w.Body.String()
	for _, want := range []string{
		"height: calc(100vh - 118px)",
		"grid-template-columns: minmax(420px, 40%) minmax(0, 1fr)",
		".task-list { flex: 1 1 auto; min-height: 0; overflow: auto; display: flex; flex-direction: column;",
		"justify-content: flex-start; }",
		".task { flex: 1 1 0; max-height: 112px; display: flex; flex-direction: column; justify-content: center;",
		"padding: 9px 14px; border-bottom: 1px solid var(--border);",
		".task .row2 { display: flex; align-items: center; flex-wrap: wrap;",
		".detail { min-width: 0; min-height: 0; overflow-y: auto; }",
		".detail > .panel-head { position: sticky; top: 0; z-index: 3; background: var(--panel); }",
		"const detailScrollY = detailPane ? detailPane.scrollTop : 0;",
		"if (detailPane) detailPane.scrollTop = detailScrollY;",
		`const PAGE_SIZE = 5;`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("/ is missing split viewport layout %q", want)
		}
	}
}

func TestCallDetailsShowsTagServiceAndInterface(t *testing.T) {
	w := httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/", nil))
	body := w.Body.String()
	for _, want := range []string{
		"function callTargets(",
		"svc.interfaces",
		"const targets = callTargets(f)",
		"out[tag] = out[tag] || []",
		"x-fanout",
		"fanout_target",
		"function flowTagOrder(",
		"order[a.tag]",
		"tl-call",
		"tl-svc",
		"tl-api",
		"tl-addr",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("/ is missing Call Details service/interface rendering %q", want)
		}
	}
}

func TestTrackingPageSupportsManualReplayOnEdges(t *testing.T) {
	w := httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/", nil))
	body := w.Body.String()
	for _, want := range []string{
		`id="replayBar"`,
		`id="replayMsg"`,
		"function replayEnabled()",
		"function replayEdgeStep(",
		"function clearReplayTail(",
		"keptSpans.has(ev.spanid)",
		"function restoreReplayTail(",
		"function doReplay(",
		"function replayFromStep(",
		"fd-edge-replay",
		"downstream steps run again without re-running",
		`data-replay-span=`,
		`"/api/v1/flows/" + encodeURIComponent(f.taskid) + "/replay"`,
		"new_task: false",
		"tl-replay",
		`badge fanout`,
		`fanout=${esc(wanted)}`,
		"Re-run this fan-out branch only",
		"x-fanout",
		"Re-run of ",
		`id="toastStack"`,
		"function showToast(",
		"Re-run started on ",
		"Re-run accepted from ",
		"detail.replay_run === d.run_id",
		"async function refreshDetailInPlace(taskid)",
		"state.replayPinUntil = Date.now() + 30000;",
		"if (!reset && Date.now() < (state.replayPinUntil || 0)) return false;",
		"if (detailPane) detailPane.scrollTop = detailScrollY;",
		"fd.scrollTop = prevScroll.y;",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("/ is missing manual replay support %q", want)
		}
	}
	for _, unwanted := range []string{
		"data-replay-node=",
		"function replayStepForNode(",
		"function replayFromNode(",
		"setTimeout(refresh, 500)",
		"id=\"replayNote\"",
		"id=\"replayFullBtn\"",
		"Re-run full flow",
		"Task ID is kept; only the latest run is shown.",
		"Click ↻ RUN on an AUTO diagram node",
	} {
		if strings.Contains(body, unwanted) {
			t.Errorf("/ still renders a removed replay control or hint %q", unwanted)
		}
	}
}

// TestTrackingPageHidesReplayOnTerminalNodes locks in the rule that a RUN pill
// is drawn only on a line carrying a recorded call: terminal nodes have no
// outgoing line, and a line into a MANUAL node waiting for human input has no
// RUN until the pending assessment is confirmed.
func TestTrackingPageHidesReplayOnTerminalNodes(t *testing.T) {
	w := httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/", nil))
	body := w.Body.String()
	for _, want := range []string{
		"const hasOutgoing = new Set(ve.filter(e => !nodeMap[e.from]?.end).map(e => e.from));",
		"const isTerminal = n => !!n.end || !hasOutgoing.has(n.id);",
		"const waitingManual = statuses[n.id] === \"waiting\";",
		"const canReplayEdge = replayEnabled() && !edgeReplay.unavailable &&",
		"replayStartAllowed(f, edgeReplay.tag) && !manualWaitingStepBlocked(f, edgeReplay)",
		"Awaiting human decision — click to open the operator confirmation page (re-run is disabled until confirmed)",
		"function manualWaitingStepBlocked(f, st)",
		"replayEnabled() && replayStartAllowed(f, st.tag) && !manualWaitingStepBlocked(f, st)",
		"↻ RUN on a line = re-run that line's call (downstream steps only, the node above is not re-executed)",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("/ is missing line-level replay suppression %q", want)
		}
	}
	for _, unwanted := range []string{
		"data-replay-node=",
		"Re-run the steps after ${esc(n.label || svc.name)}",
	} {
		if strings.Contains(body, unwanted) {
			t.Errorf("/ still renders a node-level replay control %q", unwanted)
		}
	}
}

// TestTrackingPageMarksUnexecutedReplayNodes locks in the display rule for
// the latest partial re-run: nodes it did not execute show as "Not executed",
// and the injected call's upstream node or an untouched fan-out branch is not
// coloured. The taskid stays the same and only the latest run is stored.
func TestTrackingPageMarksUnexecutedReplayNodes(t *testing.T) {
	w := httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/", nil))
	body := w.Body.String()
	for _, want := range []string{
		`notrun: "Not executed"`,
		"fd-node.notrun rect",
		"Grey = not executed / pending",
		"partialReplay",
		"injectedTag",
		"stepRun(st) === String(f.replay_run || \"\")",
		"cond.value !== fanoutOf(st)",
		`String(f.replay_from || "") !== "ingest"`,
		`(f.status === "completed" || f.status === "failed")`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("/ is missing unexecuted-node replay support %q", want)
		}
	}
}

// TestTrackingPageNodeStatusUsesLatestAttempt locks in that a retried step
// (e.g. restore-coupon 503 then 200) paints its node green instead of leaving
// it red from the earlier failed attempt. The failed attempts remain in Call
// Details.
func TestTrackingPageNodeStatusUsesLatestAttempt(t *testing.T) {
	w := httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/", nil))
	body := w.Body.String()
	for _, want := range []string{
		"const lastStep = {}",
		"if (lastStep[id] !== undefined && order < lastStep[id]) return;",
		"(f.steps || []).forEach((st, order) => {",
		"mark(e.to, st, true, order);",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("/ is missing latest-attempt node status rule %q", want)
		}
	}
}

// TestTrackingPageEmitterNodeIgnoresDownstreamFailure locks in that an
// orchestrator or Order Service node which successfully emitted a call is not
// painted red when the downstream service returns a non-2xx response. The
// failing receiving node (and Call Details) carries the error instead.
func TestTrackingPageEmitterNodeIgnoresDownstreamFailure(t *testing.T) {
	w := httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/", nil))
	body := w.Body.String()
	for _, want := range []string{
		"const mark = (id, st, requireResponse, order, emitter) => {",
		`statuses[id] = emitter`,
		`((st.request_at || st.response_at) ? "done" : "active")`,
		"An emitter node stays green after issuing its call even when the downstream fails",
		`mark(e.from, st, false, order, true)`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("/ is missing emitter-node status rule %q", want)
		}
	}
}

// TestTrackingPageStepCountUsesTracedCalls locks in that the step count shown
// for a task is its number of traced calls, not the Info pipeline length (5).
// Timer has 2 steps and Order/Saga can have 7-10+, so a fixed /5 was wrong.
func TestTrackingPageStepCountUsesTracedCalls(t *testing.T) {
	w := httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/", nil))
	body := w.Body.String()
	for _, want := range []string{
		`<span>Steps ${(f.steps || []).length}</span>`,
		`<b>${(f.steps || []).length} steps · ${f.progress || 0}%</b>`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("/ is missing traced-call step count %q", want)
		}
	}
	for _, gone := range []string{
		`Step ${f.step_index || 0}/${state.pipeline.length}`,
		`${f.step_index || 0}/${state.pipeline.length}`,
	} {
		if strings.Contains(body, gone) {
			t.Errorf("/ still divides step count by the Info pipeline length %q", gone)
		}
	}
}

func TestRegistrySlotsAPI(t *testing.T) {
	w := httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w,
		httptest.NewRequest(http.MethodGet, "/api/v1/registry/slots", nil))
	if w.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/registry/slots = %d, want 200", w.Code)
	}
	var body struct {
		Services []struct {
			Key              string            `json:"key"`
			ServiceName      string            `json:"service_name"`
			CatalogService   string            `json:"catalog_service"`
			Endpoints        map[string]string `json:"endpoints"`
			EndpointServices map[string]string `json:"endpoint_services"`
			Slots            []struct {
				Name    string `json:"name"`
				Default string `json:"default"`
			} `json:"slots"`
		} `json:"services"`
	}
	if err := json.NewDecoder(w.Body).Decode(&body); err != nil {
		t.Fatal(err)
	}
	if len(body.Services) != 9 {
		t.Errorf("slots catalog has %d services, want 9", len(body.Services))
	}
	// The two extra info.raw processors must expose the same /processInfo slot
	// and resolve to their own Registry service ids.
	for _, key := range []string{"info-ml", "info-rules"} {
		seen := false
		for _, s := range body.Services {
			if s.Key != key {
				continue
			}
			seen = true
			if s.Endpoints["/processInfo"] != "process" || s.EndpointServices["/processInfo"] != "svc-"+key {
				t.Errorf("%s endpoints = %+v / %+v", key, s.Endpoints, s.EndpointServices)
			}
			if len(s.Slots) != 1 || s.Slots[0].Default != "infoInfo" {
				t.Errorf("%s slots = %+v, want infoInfo", key, s.Slots)
			}
		}
		if !seen {
			t.Errorf("slots catalog is missing %s", key)
		}
	}
	found := false
	for _, s := range body.Services {
		if s.Key == "fusion" {
			found = true
			if s.Endpoints["/processInfo"] != "suggestion" || s.Endpoints["/fuseDecision"] != "info" {
				t.Errorf("fusion endpoints = %+v, want suggestion + info", s.Endpoints)
			}
			if len(s.Slots) != 2 || s.Slots[0].Default != "fusion-suggestion" || s.Slots[1].Default != "fusion-info" {
				t.Errorf("fusion slots = %+v, want fusion-suggestion / fusion-info", s.Slots)
			}
		}
	}
	if !found {
		t.Error("slots catalog is missing fusion")
	}
}

func TestRegistryPageBindsTagsToProducer(t *testing.T) {
	w := httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w,
		httptest.NewRequest(http.MethodGet, "/registry.html", nil))
	if w.Code != http.StatusOK {
		t.Fatalf("GET /registry.html = %d, want 200", w.Code)
	}
	body := w.Body.String()
	for _, want := range []string{
		`id="tagProducer"`, `id="tagSlot"`, `id="tagFlow"`,
		`id="tagContract"`, `id="tagMinConfidence"`, `id="tagFallback"`,
		`id="handlersDialog"`, `id="handlerForm"`, `id="handlerService"`, `id="handlerInterface"`,
		`function renderHandlers()`, `function openHandlers(tagId)`, `function openHandler(id,preset)`,
		`handlers:normalizeHandlers(t.handlers)`,
		` has handlers but no data contract`,
		"/api/v1/registry/slots", "Tag name already exists",
		"This service slot/flow already has a tag", "Service name already exists",
		"Service address already exists", "This interface already exists for the service",
		"_graph:c._graph,_flows:c._flows", "graphVersion:Number(c.graphVersion)||0",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("/registry.html is missing %q", want)
		}
	}
}

// The Registry is two panels: tags (handlers shown as service names) and
// services whose interfaces appear on selection and declare the tag they can
// handle. Both views edit the same catalog-k8s tag handlers.
func TestRegistryPageOrganizesTagsServicesInterfaces(t *testing.T) {
	w := httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w,
		httptest.NewRequest(http.MethodGet, "/registry.html", nil))
	body := w.Body.String()
	for _, want := range []string{
		`grid-template-columns:1fr 1.55fr`,
		`<h2>Services &amp; interfaces</h2>`,
		`id="interfaceCount"`,
		`function renderAll(){renderTags();renderServices()}`,
		`function bindingsFor(sid,iid)`,
		`function removeInterface(sid,iid)`,
		`data-toggle-svc="${s.id}"`,
		`data-add-if="${s.id}"`,
		`data-bind-if="${s.id}:${i.id}"`,
		`data-handles-tag="${b.tag.id}"`,
		`handles ${esc(b.tag.name)} · ${esc(b.h.capability)}`,
		`no tag bound`,
		`Handlers · services that can process this tag`,
		`<b>${esc(v.service)}</b>`,
		`id="handlerTag"`,
		`Tag this interface can handle`,
		`function openHandler(id,preset)`,
		`openHandler(null,{serviceId:s,interfaceId:i})`,
		`expandedService`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("/registry.html is missing two-panel Registry UI %q", want)
		}
	}
	if strings.Contains(body, `function renderInterfaces(){`) {
		t.Error("/registry.html still renders the old separate REST Interfaces panel")
	}
}

// Saving a flow graph from Visual Orchestration must not strip the Registry
// tag bindings (producer/slot/flow), because catalog-k8s is the single runtime
// authority for tags.
func TestDesignPagePreservesRegistryTagBindings(t *testing.T) {
	w := httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w,
		httptest.NewRequest(http.MethodGet, "/design.html", nil))
	if w.Code != http.StatusOK {
		t.Fatalf("GET /design.html = %d, want 200", w.Code)
	}
	body := w.Body.String()
	for _, want := range []string{
		`producer:t.producer||""`, `slot:t.slot||""`, `flow:t.flow||"*"`,
		`handlers:normalizeHandlers(t.handlers)`,
		`_graph:c._graph,_flows:c._flows`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("/design.html is missing %q", want)
		}
	}
}

func TestConfigProxyWithoutBackend(t *testing.T) {
	w := httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w,
		httptest.NewRequest(http.MethodGet, "/api/v1/configs/routes-k8s", nil))
	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", w.Code)
	}
	if !strings.Contains(w.Body.String(), "-config-center-url") {
		t.Errorf("error body should explain the missing flag: %s", w.Body.String())
	}
}

func TestConfigProxyForwardsToBackend(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/configs/routes-k8s" {
			t.Errorf("upstream path = %q", r.URL.Path)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"key":"routes-k8s","data":[],"version":1}`))
	}))
	defer upstream.Close()

	for _, method := range []string{http.MethodGet, http.MethodPut} {
		w := httptest.NewRecorder()
		req := httptest.NewRequest(method, "/api/v1/configs/routes-k8s", strings.NewReader("[]"))
		NewHTTPServer(testStore(t), upstream.URL).Handler().ServeHTTP(w, req)
		if w.Code != http.StatusOK {
			t.Errorf("%s status = %d, want 200", method, w.Code)
		}
		if !strings.Contains(w.Body.String(), `"version":1`) {
			t.Errorf("%s did not return upstream body: %s", method, w.Body.String())
		}
	}
}

// Merge display rules: the survivor gets a merge band and may only re-run from
// merge_next_tag; a member is terminal and shows no replay control at all.
func TestTrackingPageShowsMergeBandAndSurvivorReplayGate(t *testing.T) {
	w := httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/", nil))
	body := w.Body.String()
	for _, want := range []string{
		`id="stMerged"`,
		`data-filter="merged"`,
		`isMergeSurvivor(`,
		`function replayStartAllowed(f, stepTag)`,
		`function renderMergeInfo(f)`,
		`This task is the <b>survivor</b> of a merge of <b>${members.length}</b> tasks.`,
		`Merged from ${mergedCount(f)}</span>`,
		`${mergedCount(f)} in → 1 out`,
		`merge=${esc(f.merge_id)}`,
		`const canReplayEdge = replayEnabled() && !edgeReplay.unavailable &&`,
		`replayEnabled() && replayStartAllowed(f, st.tag) && !manualWaitingStepBlocked(f, st)`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("/ is missing survivor merge support %q", want)
		}
	}
}

func TestTrackingPageDisablesReplayForMergedMembers(t *testing.T) {
	w := httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/", nil))
	body := w.Body.String()
	for _, want := range []string{
		`function isMergedMember(f)`,
		`f.merge_role === "member" || f.status === "merged"`,
		`if (!f || isMergedMember(f)) return false;`,
		`Merged tasks cannot be re-run; re-run the survivor instead.`,
		`Merged into ${survivor}`,
		`const edge = (graph.edges || []).find(e => tagNames[e.tagId] === String(f.merge_next_tag || ""));`,
		`statuses[edge.from] = "merged";`,
		`statuses[id] = "notrun";`,
		`<text class="fd-merged"`,
		`This task was <b>merged into</b> the survivor below; it cannot be re-run on its own.`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("/ is missing member merge rendering %q", want)
		}
	}
}

// The left task list must show the taskid, status and retry count on one line;
// merge/stall/re-run flags stay on a separate row so no badge can clip the id.
func TestTrackingPageTaskListRowLayout(t *testing.T) {
	w := httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/", nil))
	body := w.Body.String()
	for _, want := range []string{
		`.task .row1 { display: flex; align-items: flex-start; gap: 8px; min-width: 0; }`,
		`white-space: nowrap; overflow: hidden; text-overflow: ellipsis; line-height: 1.25;`,
		`.task .row-flags { display: flex; align-items: center; flex-wrap: wrap; gap: 5px; margin-top: 4px; }`,
		"const flagRow = flags ? `<div class=\"row-flags\">${flags}</div>` : \"\";",
		`const retryBadge = f.retry_count ?`,
		`const shownStatus = f.status === "running" && awaitingFlow(f) ? "awaiting" : (f.stale ? "stale" : f.status);`,
		`<div class="row1"><span class="idx mono">${(state.page - 1) * PAGE_SIZE + i + 1}</span><span class="tid mono" title="Double-click to select the whole task ID, then copy with ⌘C / Ctrl+C">${esc(f.taskid)}</span>${badge(shownStatus, shownStatus === "stale" ? "running" : shownStatus)}${retryBadge}</div>`,
		`<span class="mini-bar" style="--c:${color}" title="${f.progress || 0}%">`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("/ is missing task list row layout %q", want)
		}
	}
	for _, unwanted := range []string{
		`<div class="bar" style="--c:${color}">`,
		`.bar { height: 2px;`,
	} {
		if strings.Contains(body, unwanted) {
			t.Errorf("/ still renders the full-width progress bar %q", unwanted)
		}
	}
}

// A task ID must be selectable text: double-click selects the whole identifier
// (not just one hyphen-separated word) and copies it when the clipboard API is
// available. Row clicks must not rebuild the list while text is selected.
func TestTrackingPageTaskIdDoubleClickSelectsAndCopies(t *testing.T) {
	w := httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/index.html", nil))
	body := w.Body.String()
	for _, want := range []string{
		`.task .tid, .detail-head .tid { -webkit-user-select: text; user-select: text; cursor: text; }`,
		`function selectTaskIdText(el) {`,
		`range.selectNodeContents(el);`,
		`navigator.clipboard.writeText(id)`,
		`Task ID selected — press ⌘C / Ctrl+C to copy`,
		`$("taskList").ondblclick = ev => {`,
		`if (el) selectTaskIdText(el);`,
		`.detail-head .tid`,
		`function markSelectedRow() {`,
		`selectTask(el.dataset.id, { keepList: !!onId || ev.detail > 1 });`,
		`if (opts && opts.keepList) markSelectedRow(); else renderList();`,
		`title="Double-click to select the whole task ID, then copy with ⌘C / Ctrl+C"`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("/index.html is missing task-ID selection support %q", want)
		}
	}
}

// The task list is ordered by start time (newest first by default) and can be
// narrowed to a relative or absolute started_at window. Every row shows its
// start time so the ordering is visible.
func TestTrackingPageStartSortAndTimeFilter(t *testing.T) {
	w := httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/", nil))
	body := w.Body.String()
	for _, want := range []string{
		`id="timeFilter"`,
		`<option value="">Any start time</option>`,
		`<option value="15m">Last 15 min</option>`,
		`<option value="today">Today</option>`,
		`<option value="custom">Custom range…</option>`,
		`id="customTime" class="time-range" hidden`,
		`id="timeFrom"`,
		`id="timeTo"`,
		`id="sortOrder"`,
		`<option value="newest">Newest first</option>`,
		`<option value="oldest">Oldest first</option>`,
		`timeRange: "", timeFrom: "", timeTo: "", sort: "newest"`,
		`function startTimeWindow()`,
		`function startedMs(f)`,
		`const d = startedMs(b) - startedMs(a);`,
		`out.sort(state.sort === "oldest" ? (a, b) => -newestFirst(a, b) : newestFirst);`,
		`<span>Start: <span class="cur mono">${fmtShort(startedMs(f) || f.started_at)}</span></span>`,
		`$("timeFilter").onchange`,
		`$("sortOrder").onchange`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("/ is missing start-time sort/filter support %q", want)
		}
	}
}

// Operators need to find tasks parked on a particular node of a particular
// flow. The node picker is populated from the catalog graphs and narrowed by
// a running/stalled selector; the current or last tag decides node membership.
func TestTrackingPageNodeAndStalledFilters(t *testing.T) {
	w := httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/", nil))
	body := w.Body.String()
	for _, want := range []string{
		`id="nodeFilter"`,
		`<option value="">Any node</option>`,
		`id="runFilter"`,
		`<option value="running">Running only</option>`,
		`<option value="stalled5">Stalled &gt; 5 min</option>`,
		`node: "", runFilter: ""`,
		`.badge.stalled { color: #92400e; background: #fde68a; }`,
		`function nodeLabel(flow, node)`,
		`function nodeTags(flow, nodeId)`,
		`function nodeInboundTags(flow, nodeId)`,
		`function taskAtNode(f, value)`,
		`function taskIdTimeMs(id)`,
		`function effectiveUpdatedMs(f)`,
		`function stallMinutes(f)`,
		`if (!taskAtNode(f, state.node)) return false;`,
		`if (tag && inbound.includes(tag)) return true;`,
		`return !hasInbound;`,
		`if (f.merge_id && !(f.steps || []).length) {`,
		`if (state.runFilter === "running" && f.status !== "running") return false;`,
		`<option value="progress0">Not started (0%)</option>`,
		`if (state.runFilter === "progress100" && pct < 100) return false;`,
		`stalled >= 5 ? `,
		`renderNodeOptions();`,
		`$("nodeFilter").onchange`,
		`$("runFilter").onchange`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("/ is missing node/stalled filter support %q", want)
		}
	}
}

// Group is no longer a user-facing concept. "merger" remains a cross-status
// view of survivors so an operator can list merge winners in one click.
func TestTrackingPageHasNoGroupUIAndKeepsMergerFilter(t *testing.T) {
	w := httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/", nil))
	body := w.Body.String()
	for _, want := range []string{
		`<button class="chip" data-filter="merger">Merger</button>`,
		`state.filter === "merger" ? isMergeSurvivor(f)`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("/ is missing merger filter %q", want)
		}
	}
	for _, gone := range []string{
		`id="groupFilter"`, `renderGroupOptions()`, `DEEP_GROUP`,
		`state.group`, `f.group`, `Group label`, `All groups`,
	} {
		if strings.Contains(body, gone) {
			t.Errorf("/ still exposes group UI %q", gone)
		}
	}
}

// Quick merge navigation: both roles expose a relationship card whose chips
// link to every task in the merge, the survivor badge expands inline in the
// list, and following a link keeps a back path to the previous task.
func TestTrackingPageMergeNavigation(t *testing.T) {
	w := httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/", nil))
	body := w.Body.String()
	for _, want := range []string{
		`expandedMerge: null, navStack: []`,
		`function navTo(id)`,
		`function navBack()`,
		`state.navStack.push(state.selected)`,
		`data-expand-merge="${esc(f.merge_id)}"`,
		`class="merge-inline"`,
		`class="merge-rel"`,
		`Merge relationship · ${esc(f.merge_id)}`,
		`<span class="merge-rel-label">Survivor</span>`,
		`<span class="merge-rel-label">Members (${members.length})</span>`,
		`data-open-task="${esc(m.taskid)}"`,
		`← Back to ${esc(state.navStack[state.navStack.length - 1])}`,
		`id="mergeBackBtn"`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("/ is missing merge navigation support %q", want)
		}
	}
}

// Both roles must render a flow diagram and expose square, clickable links
// from the merge node to their counterpart task(s): a member points at the
// survivor, the survivor points at every absorbed member.
func TestTrackingPageMergeNodeDiagramLinks(t *testing.T) {
	w := httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/", nil))
	body := w.Body.String()
	for _, want := range []string{
		`function shortTaskId(id)`,
		`function mergeDiagramLinks(f)`,
		`{ id: survivor, role: "survivor" }`,
		`{ id, role: "member" }`,
		`function flowKeyFromMergePoint(f)`,
		`if (!tags.length && f && f.merge_id) tags = ["ingest", "info", f.merge_next_tag || "infoInfo"];`,
		`function locateMergeNode(f, vn, ve, nodeMap, tagNames, services)`,
		`const mergeNode = locateMergeNode(f, vn, ve, nodeMap, tagNames, services);`,
		`class="fd-merge-link" data-open-task="${esc(l.id)}"`,
		`class="fd-merge-stem"`,
		`Purple box = click to open the merged counterpart`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("/ is missing diagram merge links %q", want)
		}
	}
}

// A deep link (?task=<id>) must boot straight into the selected task so a
// merge relationship can be demonstrated without clicking through the list.
func TestTrackingPageSupportsTaskDeepLink(t *testing.T) {
	w := httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/", nil))
	body := w.Body.String()
	for _, want := range []string{
		`new URLSearchParams(location.search).get("task")`,
		`const DEEP_TASK`,
		`if (DEEP_TASK && state.flows.some(f => f.taskid === DEEP_TASK))`,
		`await selectTask(DEEP_TASK);`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("/ is missing task deep-link support %q", want)
		}
	}
}

// Merge siblings share a task start time. The survivor must sort ahead of a
// member so an auto-selected group query shows the completed chain instead of
// a task that stopped at the merge point.
func TestTrackingPageMergeSiblingsSortSurvivorFirst(t *testing.T) {
	w := httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/", nil))
	body := w.Body.String()
	for _, want := range []string{
		`function taskSortRank(f)`,
		`if (isMergeSurvivor(f)) return 0;`,
		`if (isMergedMember(f)) return 3;`,
		`const r = taskSortRank(a) - taskSortRank(b);`,
		`return r ? r : String(b.taskid).localeCompare(String(a.taskid));`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("/ is missing merge sibling sort priority %q", want)
		}
	}
}

// Every explicit query lands on the first result so the detail pane never
// keeps showing a task that was filtered away. Background refreshes keep the
// open task while it is still visible.
func TestTrackingPageQuerySelectsFirstResult(t *testing.T) {
	w := httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/", nil))
	body := w.Body.String()
	for _, want := range []string{
		`function syncSelectionAfterQuery(reset)`,
		`function applyFilters() { state.replayPinUntil = 0; syncSelectionAfterQuery(true); }`,
		`const stillVisible = flows.some(f => f.taskid === state.selected);`,
		`selectTask(flows[0].taskid);`,
		`state.selected = null;`,
		`state.detail = null;`,
		`let selectSeq = 0;`,
		`const seq = ++selectSeq;`,
		`state.detail = state.flows.find(f => f.taskid === id) || null;`,
		`if (seq !== selectSeq) return;`,
		`async function refresh(options)`,
		`const reset = !!(options && options.resetSelection);`,
		`const selectedBySync = syncSelectionAfterQuery(reset);`,
		`$("refreshBtn").onclick = () => refresh({ resetSelection: true });`,
		`$("searchInput").oninput = e => { state.query = e.target.value; applyFilters(); };`,
		`$("typeFilter").onchange = e => { state.flowType = e.target.value; applyFilters(); };`,

		`$("sortOrder").onchange = e => { state.sort = e.target.value; applyFilters(); };`,
		`$("nodeFilter").onchange = e => { state.node = e.target.value; applyFilters(); };`,
		`$("runFilter").onchange = e => { state.runFilter = e.target.value; applyFilters(); };`,
		`await refresh({ resetSelection: true });`,
		`if (DEEP_TASK && state.flows.some(f => f.taskid === DEEP_TASK)) {`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("/ is missing query auto-selection support %q", want)
		}
	}
	for _, stale := range []string{
		`$("nodeFilter").onchange = e => { state.node = e.target.value; renderList(); };`,
		`$("refreshBtn").onclick = refresh;`,
	} {
		if strings.Contains(body, stale) {
			t.Errorf("/ still has stale filter handler %q", stale)
		}
	}
}

// Left task list: 5 rows per page, with every task reachable through the
// pager. Filter changes reset to page one; deep links jump to the task's page.
func TestTrackingPagePaginatesTaskList(t *testing.T) {
	w := httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/", nil))
	body := w.Body.String()
	for _, want := range []string{
		`const PAGE_SIZE = 5;`,
		`.task-list { flex: 1 1 auto; min-height: 0; overflow: auto; display: flex; flex-direction: column;`,
		`justify-content: flex-start; }`,
		`.task { flex: 1 1 0; max-height: 112px;`,
		`timeRange: "", timeFrom: "", timeTo: "", sort: "newest", node: "", runFilter: "", page: 1,`,
		`id="taskPager" hidden`,
		`id="pagePrev"`, `id="pageNums"`, `id="pageNext"`, `id="pageRange"`,
		`function renderPager(total, pageCount)`,
		`const pageFlows = flows.slice((state.page - 1) * PAGE_SIZE, state.page * PAGE_SIZE);`,
		`pageFlows.map((f, i) => {`,
		`<span class="idx mono">${(state.page - 1) * PAGE_SIZE + i + 1}</span>`,
		`Page ${state.page}/${pageCount} · Showing ${from}–${to} of ${total}`,
		`title="Page ${p}" aria-label="Page ${p}"`,
		`if (reset) state.page = 1;`,
		`const page = pageForTask(id, visibleFlows());`,
		`$("pagePrev").onclick = () => goToPage(state.page - 1);`,
		`$("pageNext").onclick = () => goToPage(state.page + 1);`,
		`fetch("/api/v1/flows?limit=all&compact=1", { cache: "no-store" })`,
		`const SSE_REFRESH_MIN_MS = 5000;`,
		`Showing the last known tasks; retrying automatically.`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("/ is missing pagination support %q", want)
		}
	}
	for _, stale := range []string{
		`fetch("/api/v1/flows?limit=200"`,
		`$("taskList").innerHTML = flows.map(f => {`,
		`.task-list { max-height: 640px; overflow-y: auto; }`,
	} {
		if strings.Contains(body, stale) {
			t.Errorf("/ still has unpaginated list code %q", stale)
		}
	}
}

// Null guards: a flow rebuilt from a merge fact can have null events (older
// snapshots). Without these guards renderDetail throws and the whole detail
// pane — flow diagram included — never renders.
// The flow-engine pages through all tasks client side; the list API must be able
// to return the full history instead of the default 100-row recent slice.
func TestListFlowsAllLimit(t *testing.T) {
	s := testStore(t)
	base := time.Now().Add(-time.Minute)
	for i := 0; i < 3; i++ {
		emit(t, s, fmt.Sprintf("limit-%d", i), "info", "request", "", "s1", base)
	}
	h := NewHTTPServer(s).Handler()
	count := func(query string) int {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/v1/flows"+query, nil))
		if w.Code != http.StatusOK {
			t.Fatalf("GET %s = %d", query, w.Code)
		}
		var out struct {
			Flows []json.RawMessage `json:"flows"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil {
			t.Fatal(err)
		}
		return len(out.Flows)
	}
	if got := count("?limit=1"); got != 1 {
		t.Errorf("limit=1 returned %d flows, want 1", got)
	}
	if got := count("?limit=all"); got != 3 {
		t.Errorf("limit=all returned %d flows, want 3", got)
	}
}

func TestTrackingPageGuardsNullEventsAndSteps(t *testing.T) {
	w := httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/", nil))
	body := w.Body.String()
	for _, want := range []string{
		"(f.steps || []).some(st => st.tag.toLowerCase().includes(q))",
		"`${(f.steps || []).length} steps · ${(f.events || []).length} events`",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("/ is missing null guard %q", want)
		}
	}
}

// Early-stopped tasks are a first-class status with their own filter, stat
// card and badge, distinct from completed and merged.
func TestTrackingPageTerminatedStatus(t *testing.T) {
	w := httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/", nil))
	body := w.Body.String()
	for _, want := range []string{
		`id="stTerminated"`,
		`$("stTerminated").textContent = s.terminated || 0;`,
		`<button class="chip" data-filter="terminated">Terminated</button>`,
		`.badge.terminated { color: #0e7490; background: #cffafe; }`,
		`: f.status === "terminated" ? "#0891b2"`,
		`style="--c:#0891b2" title="Stopped at a configured node"`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("/ is missing terminated status support %q", want)
		}
	}
}

func TestTrackingPageCompensatedStatusAndSagaType(t *testing.T) {
	w := httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/", nil))
	body := w.Body.String()
	for _, want := range []string{
		`id="stCompensated"`,
		`$("stCompensated").textContent = s.compensated || 0;`,
		`<button class="chip" data-filter="compensated">Compensated</button>`,
		`.badge.compensated { color: #0f766e; background: #ccfbf1; }`,
		`f.status === "compensated" ? "#0f766e"`,
		`<option value="saga">Saga Process</option>`,
		`<option value="info">Manual Process</option>`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("/ is missing compensated/saga support %q", want)
		}
	}
}

// Nodes are annotated AUTO / MANUAL / NOTIFY. The tracking service retries a
// CALL, so the used/max count belongs on the retried edge, not on any node;
// the list, a detail card and the legend explain it there.
func TestTrackingPageAnnotatesNodeModesAndRetries(t *testing.T) {
	w := httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/index.html", nil))
	body := w.Body.String()
	for _, want := range []string{
		`.fd-node .fd-mode-badge.auto rect { fill: #d1fae5; stroke: #6ee7b7; }`,
		`.fd-node .fd-mode-badge.manual rect { fill: #fef3c7; stroke: #fcd34d; }`,
		`.fd-node .fd-mode-badge.notify rect { fill: #eef2f7; stroke: #cbd5e1; }`,
		`.fd-node.waiting rect { fill: #fffbeb; stroke: #d97706; stroke-width: 2.8; }`,
		`waiting: "Awaiting Human"`,
		`waiting: "#b45309"`,
		`function manualWaitingNodes(f, graph, tagNames, services)`,
		`manualWaitingNodes(f, graph, tagNames, services).forEach(id => {`,
		`Amber = awaiting human at a MANUAL node`,
		`.fd-edge.fd-edge-retried { stroke: #d97706; stroke-width: 3.2; }`,
		`.fd-retry-edge-badge rect { fill: #fde68a; stroke: #d97706; stroke-width: 1.2; }`,
		`.fd-retry-edge-badge text { font-size: 9.5px; font-weight: 800; fill: #92400e; }`,
		`function serviceKeyOf(address)`,
		`function nodeModeOf(svc)`,
		`function nodeModeFor(n, svc, leaf)`,
		`function nodeTimeoutFor(n, svc)`,
		`timeouts: d.timeouts || {}`,
		`async function loadNodeModes()`,
		`/api/v1/node-modes`,
		`const leaf = isTerminal(n);`,
		`const mode = nodeModeFor(n, svc, leaf), manual = mode === "manual";`,
		`const timeoutSec = nodeTimeoutFor(n, svc);`,
		`<g class="fd-mode-badge ${mode}">`,
		`${leaf ? "NOTIFY" : (manual ? "MANUAL" : "AUTO")}`,
		`Notification-only leaf node: receives the last call, has no downstream call, so no AUTO/MANUAL, no timeout and no automatic retry`,
		`Manual node: waits for a human decision, no timeout and no automatic retry`,
		`<g class="fd-node ${st}" data-service-id="${esc(svc.id)}" transform="translate(${p.x},${p.y})">`,
		`function bindFlowDiagramClicks(root)`,
		`window.open("/service/" + encodeURIComponent(node.dataset.serviceId), "_blank")`,
		`const fd = db.querySelector(".flow-diagram");`,
		`<rect class="fd-body" width="${width}" height="${height}" rx="10"/>`,
		`const retriedEdge = !!f.retry_of && tag === f.retry_of && !!f.retry_count;`,
		`<g class="fd-retry-edge-badge">`,
		`↻ RETRY ${f.retry_count}/${retryMax}`,
		`${mergedBadge}${faninBadge}${stopBadge}${modeBadge}`,
		`AUTO = flow-engine retries ≤ ${state.nodeModes.max_retries || 3} when the downstream call returns a non-2xx status (429 is overload, not retried)`,
		`MANUAL = human node, no timeout/retry`,
		`NOTIFY = leaf node, only notified (no AUTO/MANUAL, no timeout/retry)`,
		`Orange edge + ↻ RETRY n/3 = the call the flow-engine re-issued on behalf of its upstream node (count is on the edge, not on a node)`,
		`function renderRetryInfo(f)`,
		`Automatic retry · ${f.retry_count}/${max} · ${esc(f.retry_of || "call")}`,
		`${renderStopInfo(f)}${renderOutcomeInfo(f)}${renderRetryInfo(f)}${renderMergeInfo(f)}`,
		`<span class="badge retry"`,
		`.badge.retry { color: #92400e; background: #fde68a; }`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("/index.html is missing node-mode/retry UI %q", want)
		}
	}
	// The retry count must not be pinned to a node any more.
	for _, unwanted := range []string{`fd-retry-badge`, `fd-node.retried`, `class="fd-edge-retry"`, `retryNodeLabel`} {
		if strings.Contains(body, unwanted) {
			t.Errorf("/index.html still places the retry count on a node: %q", unwanted)
		}
	}
}

// Visual orchestration stores AUTO/MANUAL and the AUTO timeout on each graph
// node. Leaf nodes are notification-only and carry no retry policy.
func TestDesignPageConfiguresNodeModeAndTimeout(t *testing.T) {
	w := httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/design.html", nil))
	body := w.Body.String()
	for _, want := range []string{
		`.chip.mode-auto{`,
		`.chip.mode-manual{`,
		`.chip.timeout{`,
		`NODE_MODE_KEY="node-modes"`,
		`function serviceKey(address)`,
		`function defaultModeFor(s)`,
		`function defaultTimeoutFor(s)`,
		`function nodeMode(n)`,
		`function nodeTimeout(n)`,
		`if(mr?.data)state.nodeModes=mr.data`,
		`function isLeafNode(n)`,
		`function nodeChips(n)`,
		`<div class="chips">${dispatchChip}${nodeChips(n)}</div>`,
		`const m=defaultModeFor(s)`,
		`...(m==="auto"?{timeout_seconds:defaultTimeoutFor(s)}:{})`,
		`<label>Execution mode</label><select id="nodeMode"`,
		`AUTO — retries on non-2xx (not 429)`,
		`MANUAL — human decision, no timeout/retry`,
		`<input id="nodeTimeout" type="number" min="1" max="3600"`,
		`$("nodeMode").onchange=`,
		`$("nodeTimeout").onchange=`,
		`timeout must be 1–3600 seconds`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("/design.html is missing node mode/timeout UI %q", want)
		}
	}
}

// Nodes seeded at x=0 (such as Info Assessment) must remain draggable to the
// left after Fit; a Math.max(0, ...) clamp pins them at the world origin even
// when Fit shows empty canvas space on the left.
func TestDesignPageAllowsDraggingNodesLeftOfOrigin(t *testing.T) {
	w := httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/design.html", nil))
	body := w.Body.String()
	for _, want := range []string{
		`function clampCoord(v,min,max)`,
		`n.x=clampCoord(ox+point(ev).x-p.x,-2000,4760)`,
		`x:clampCoord(pos?.x||120,-2000,4760)`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("/design.html is missing left-drag support %q", want)
		}
	}
	if strings.Contains(body, `Math.max(0,ox+point(ev).x-p.x)`) {
		t.Error("/design.html still clamps node x at 0 during drag")
	}
}

// The registry page owns the node-modes dataId so an operator can flip a node
// between AUTO and MANUAL; the tracking service hot-reloads the same key.
func TestRegistryPageCanEditNodeModes(t *testing.T) {
	w := httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/registry", nil))
	body := w.Body.String()
	for _, want := range []string{
		`MODE_KEY="node-modes"`,
		`"info-assessment-service":"manual"`,
		`const serviceKey=address=>String(address||"").toLowerCase().split(".")[0];`,
		`function modeOfService(s)`,
		`<select data-mode-svc="${s.id}">`,
		`AUTO · flow-engine retries`,
		`MANUAL · human decision, no timeout`,
		`nodeModes.services[serviceKey(s.address)]=el.value`,
		`await putConfig(MODE_KEY,clone(nodeModes))`,
		`MANUAL nodes are never retried`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("/registry is missing node-mode editor %q", want)
		}
	}
}

// A running flow parked at a non-leaf MANUAL node must be visible as a
// pending human intervention in the header and the bottom status bar, with a
// shortcut filter.
func TestTrackingPageShowsManualInterventionCount(t *testing.T) {
	w := httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/index.html", nil))
	body := w.Body.String()
	for _, want := range []string{
		`id="manualBadge"`, `id="manualCount"`, `id="stManual"`,
		`<footer class="statusbar"`, `id="stTotal"`, `id="stCompleted"`, `id="stFailed"`,
		`id="stMerged"`, `id="stTerminated"`,
		`<button class="chip" data-filter="manual">Awaiting Human</button>`,
		`function manualWaitingNodes(f, graph, tagNames, services)`,
		`if (!f || f.status !== "running") return out;`,
		`if (nodeModeFor(n, svc, false) === "manual") out.add(n.id);`,
		`function waitingAtManualNode(f)`,
		`function manualFlows()`,
		`const waiting = manualFlows().length;`,
		`$("manualBadge").onclick`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("/index.html is missing manual-intervention UI %q", want)
		}
	}
	if strings.Contains(body, `<section class="stats">`) {
		t.Error("/index.html still renders the large stat-card row above the task list")
	}
}

// A flow parked on an engine-owned durable wait / timer / fan-out must read as
// "awaiting" rather than generic running or failed, with its own badge, filter
// and amber node highlight.
func TestTrackingPageShowsAwaitingStateForDurableSteps(t *testing.T) {
	w := httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/index.html", nil))
	body := w.Body.String()
	for _, want := range []string{
		`.badge.awaiting`,
		`id="awaitingBadge"`, `id="awaitingCount"`, `id="stAwaiting"`,
		`<button class="chip" data-filter="awaiting">Awaiting</button>`,
		`const DURABLE_WAIT_TAGS = new Set(["fusion-suggestion", "timer-request", "fanout-request", "resilience-request"])`,
		`function durableWaitingNodes(f, graph, tagNames)`,
		`function awaitingFlow(f)`,
		`function awaitingFlows()`,
		`state.filter === "awaiting" ? awaitingFlow(f)`,
		`f.status === "running" && awaitingFlow(f) ? "awaiting"`,
		`durableWaitingNodes(f, graph, tagNames).forEach(id => {`,
		`$("awaitingBadge").onclick`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("/index.html is missing durable awaiting UI %q", want)
		}
	}
}

// Service nodes in the diagram open a same-origin service console. AUTO
// services proxy to an empty default page, MANUAL services to their operator
// console with pending work and confirm/approve actions.
func TestServiceConsolePageIsServed(t *testing.T) {
	srv := NewHTTPServer(testStore(t)).Handler()
	for _, path := range []string{"/service/svc-info-assessment", "/service.html?id=svc-info-assessment"} {
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
		if w.Code != http.StatusOK {
			t.Fatalf("GET %s = %d", path, w.Code)
		}
		body := w.Body.String()
		for _, want := range []string{
			`id="svcFrame"`, `id="svcMode"`, `function serviceIdFromPath()`,
			`fetch("/api/v1/services"`, `svc.page_url`, `href="common.css"`,
			`<base href="/">`,
		} {
			if !strings.Contains(body, want) {
				t.Errorf("GET %s is missing service console UI %q", path, want)
			}
		}
	}
}

func TestManagementPagesDisableBrowserCache(t *testing.T) {
	srv := NewHTTPServer(testStore(t)).Handler()
	for _, path := range []string{"/", "/index.html", "/config.html", "/launch.html", "/design.html", "/registry.html", "/resume.html", "/service/test"} {
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
		if w.Code != http.StatusOK {
			t.Fatalf("GET %s = %d", path, w.Code)
		}
		if got := w.Header().Get("Cache-Control"); got != "no-cache" {
			t.Errorf("GET %s Cache-Control = %q, want no-cache", path, got)
		}
	}
}

func TestNodeModesAPIExposesDefaults(t *testing.T) {
	w := httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/v1/node-modes", nil))
	if w.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/node-modes = %d", w.Code)
	}
	var d map[string]any
	if err := json.Unmarshal(w.Body.Bytes(), &d); err != nil {
		t.Fatal(err)
	}
	if d["default"] != "auto" || d["max_retries"] != float64(3) || d["timeout_seconds"] != float64(30) {
		t.Errorf("node-modes API = %v", d)
	}
	services, _ := d["services"].(map[string]any)
	if services["info-assessment-service"] != "manual" {
		t.Errorf("assessment is not manual: %v", services)
	}
}

func TestTrackingPageHasPriorityAndCancelControls(t *testing.T) {
	w := httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/index.html", nil))
	if w.Code != http.StatusOK {
		t.Fatalf("GET /index.html = %d", w.Code)
	}
	body := w.Body.String()
	for _, want := range []string{
		`id="sortOrder"`, `Priority (high first)`, `id="stCancelled"`,
		`cancelTaskBtn`, `/api/v1/flows/`, `/cancel`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("/index.html is missing %q", want)
		}
	}
}

func TestNavHasFivePrimaryEntriesAndAdvancedDropdown(t *testing.T) {
	w := httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/", nil))
	body := w.Body.String()
	navRe := regexp.MustCompile(`(?s)<nav class="nav">(.*?)</nav>`)
	m := navRe.FindStringSubmatch(body)
	if m == nil {
		t.Fatal("no nav block")
	}
	nav := m[1]
	menuRe := regexp.MustCompile(`(?s)<div class="nav-menu">(.*?)</div></div>`)
	mm := menuRe.FindStringSubmatch(nav)
	if mm == nil {
		t.Fatal("no Advanced dropdown menu")
	}
	top := nav[:strings.Index(nav, `<div class="nav-more">`)]
	if got := strings.Count(top, `<a href=`); got != 5 {
		t.Errorf("primary nav has %d links, want 5", got)
	}
	for _, want := range []string{`href="index.html"`, `href="design.html"`, `href="registry.html"`, `href="launch.html"`, `href="ops.html"`} {
		if !strings.Contains(top, want) {
			t.Errorf("primary nav missing %s", want)
		}
	}
	menu := mm[1]
	if got := strings.Count(menu, `<a href=`); got != 2 {
		t.Errorf("Advanced menu has %d links, want 2", got)
	}
	for _, want := range []string{`href="config.html"`, `href="resume.html"`} {
		if !strings.Contains(menu, want) {
			t.Errorf("Advanced menu missing %s", want)
		}
	}
}

// Browser pages must be able to cooperate with -api-token / -tenant-tokens:
// common.js injects credentials into same-origin /api/v1/* calls and provides
// an authenticated SSE stream in place of EventSource (which cannot set headers).
func TestUIAuthHelpersAndAuthenticatedStream(t *testing.T) {
	for _, want := range []string{
		`window.fetch = function`,
		`"Authorization"`,
		`"X-SigilFlow-Tenant"`,
		`"sigilflow.apiToken"`,
		`"sigilflow.tenant"`,
		`EventStream: EventStream`,
		`sf-auth-btn`,
	} {
		if !strings.Contains(commonJS, want) {
			t.Errorf("common.js missing %s", want)
		}
	}
	if strings.Contains(uiHTML, `new EventSource(`) {
		t.Error("index.html still uses EventSource, which cannot send auth headers")
	}
	if !strings.Contains(uiHTML, `SigilFlowAuth.EventStream`) {
		t.Error("index.html does not use the authenticated EventStream")
	}
	w := httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/common.js", nil))
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), "Authorization") {
		t.Fatalf("/common.js = %d, missing auth helper", w.Code)
	}
}

// The tracking UI refreshes the whole history on every SSE burst. compact=1
// drops the heavy event log and HTTP payloads so 1000+ tasks stay small, while
// the full detail endpoint still serves the complete trace for a selected task.
func TestCompactFlowsListOmitsPayloads(t *testing.T) {
	st := testStore(t)
	base := time.Now()
	emit(t, st, "compact-1", "info", "request", "", "sp-1", base)
	emit(t, st, "compact-1", "info", "response", "200", "sp-1", base.Add(time.Second))
	h := NewHTTPServer(st).Handler()

	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/v1/flows?limit=all&compact=1", nil))
	var list struct {
		Stats struct {
			Total int `json:"total"`
		} `json:"stats"`
		Flows []struct {
			TaskID string `json:"taskid"`
			Events []any  `json:"events"`
			Steps  []struct {
				Tag          string `json:"tag"`
				RequestBody  string `json:"request_body"`
				ResponseBody string `json:"response_body"`
			} `json:"steps"`
		} `json:"flows"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &list); err != nil {
		t.Fatal(err)
	}
	if list.Stats.Total != 1 || len(list.Flows) != 1 {
		t.Fatalf("compact list stats/flows = %+v / %d, want 1 / 1", list.Stats, len(list.Flows))
	}
	f := list.Flows[0]
	if len(f.Events) != 0 {
		t.Errorf("compact list still carries %d events", len(f.Events))
	}
	if len(f.Steps) != 1 || f.Steps[0].Tag != "info" {
		t.Fatalf("compact list steps = %+v, want one info step", f.Steps)
	}
	if f.Steps[0].RequestBody != "" || f.Steps[0].ResponseBody != "" {
		t.Errorf("compact list still carries HTTP payloads: %+v", f.Steps[0])
	}

	d := httptest.NewRecorder()
	h.ServeHTTP(d, httptest.NewRequest(http.MethodGet, "/api/v1/flows/compact-1", nil))
	var detail struct {
		Events []any `json:"events"`
		Steps  []struct {
			RequestBody string `json:"request_body"`
		} `json:"steps"`
	}
	if err := json.Unmarshal(d.Body.Bytes(), &detail); err != nil {
		t.Fatal(err)
	}
	if len(detail.Events) != 2 || len(detail.Steps) != 1 || detail.Steps[0].RequestBody == "" {
		t.Errorf("detail endpoint lost full trace: %d events, %+v", len(detail.Events), detail.Steps)
	}
}

func TestResumePageShowsCancelledCount(t *testing.T) {
	w := httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/resume.html", nil))
	body := w.Body.String()
	for _, want := range []string{`id="sCancelled"`, `>Cancelled</div>`, `$("sCancelled").textContent = d.cancelled`} {
		if !strings.Contains(body, want) {
			t.Errorf("/resume.html is missing Cancelled stat %q", want)
		}
	}
}

// The design canvas must re-center itself on load, flow switch and import;
// saving only persists node coordinates, not the pan/zoom view.
func TestDesignPageAutoFitsOnLoad(t *testing.T) {
	w := httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/design.html", nil))
	body := w.Body.String()
	for _, want := range []string{
		`renderAll();fitView()}catch(e)`,
		`renderAll();fitView();toast(e.message,"err")`,
		`state.pending=null;renderAll();fitView()}`,
		`state.selected=null;markDirty();renderAll();fitView()}`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("/design.html is missing auto-fit %q", want)
		}
	}
}

// Flows containing engine-owned nodes (foreach/wait) must keep their stored
// graph on load; rebuilding the catalog from routes wiped the shared catalog
// and left every flow on the canvas empty.
func TestDesignPageKeepsEngineNodesAndCatalog(t *testing.T) {
	w := httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w,
		httptest.NewRequest(http.MethodGet, "/design.html", nil))
	if w.Code != http.StatusOK {
		t.Fatalf("GET /design.html = %d, want 200", w.Code)
	}
	body := w.Body.String()
	for _, want := range []string{
		`["service","foreach","wait"].includes`,
		`function isEngineNode(n)`,
		`ingestRoutes(routes,false)`,
		`function ingestRoutes(routes,fresh){if(fresh!==false)state.catalog=`,
		`node.engine.kind-wait`,
		`e.role?e.role+" · "`,
		`Engine node · `,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("/design.html is missing %q", want)
		}
	}
}

func TestDesignPageLinksExternalActorFromWaitNode(t *testing.T) {
	w := httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w,
		httptest.NewRequest(http.MethodGet, "/design.html", nil))
	body := w.Body.String()
	for _, want := range []string{
		`function externalActorOf(n)`,
		`data-actor-link`,
		`class="actor-note"`,
		`External actor · outside this workflow`,
		`a.onpointerdown=e=>e.stopPropagation()`,
		`/^https?:\/\//i.test(a.url)`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("/design.html is missing external actor annotation %q", want)
		}
	}
}

func TestTrackingDiagramLinksExternalActorToManualConsole(t *testing.T) {
	w := httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w,
		httptest.NewRequest(http.MethodGet, "/", nil))
	body := w.Body.String()
	for _, want := range []string{
		`function externalActorUrl(n, f)`,
		`class="fd-actor"`,
		`data-actor-url`,
		`window.open(actor.dataset.actorUrl, "_blank")`,
		`"taskid=" + encodeURIComponent(f.taskid)`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("/ is missing external actor link %q", want)
		}
	}
}

func TestDesignPageGuardsLayoutAgainstExternalOverwrites(t *testing.T) {
	w := httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w,
		httptest.NewRequest(http.MethodGet, "/design.html", nil))
	body := w.Body.String()
	for _, want := range []string{
		`Number(latestCatalog.version)!==Number(state.catalogVersion)`,
		`Number(latestRoutes.version)!==Number(state.routeVersion)`,
		`Reload before deploying to avoid overwriting saved layouts`,
		`catalog.graphVersion=Number(state.catalog.graphVersion)||5`,
		`n.y=70+d*160`,
		`engineRoute=s.id==="svc-workflow"&&/^\/api\/v1\//.test(i.path)`,
		`service:engineRoute?"flow-engine.default.svc.cluster.local":s.address`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("/design.html is missing layout guard %q", want)
		}
	}
}

// A failed task must state why: wait timeouts, workflow deadlines, saga
// compensation failures and child-workflow failures all land in
// workflow_executions.last_error, which the tracker read model mirrors into
// Flow.error and the page renders next to the task and in the detail banner.
func TestTrackingPageShowsFailureReason(t *testing.T) {
	w := httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w,
		httptest.NewRequest(http.MethodGet, "/index.html", nil))
	body := w.Body.String()
	for _, want := range []string{
		`function flowOutcomeInfo(f)`,
		`function renderOutcomeInfo(f)`,
		`${renderStopInfo(f)}${renderOutcomeInfo(f)}`,
		`class="outcome-rel`,
		`class="row-why"`,
		`f.error`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("/index.html is missing failure-reason rendering %q", want)
		}
	}
}

// The Visual Orchestration page must render capability candidates as a
// read-only overlay and must not lose them on Save and Deploy.
func TestDesignPageShowsDispatchCandidates(t *testing.T) {
	w := httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/design.html", nil))
	body := w.Body.String()
	for _, want := range []string{
		`function buildDispatchViews(catalog)`,
		`function dispatchOverlay()`,
		`function renderDispatchPanel(nodeId)`,
		`DISPATCH · ${cands.length} candidates`,
		`class="node cand`,
		`class="edge cand`,
		`if(hs.length)route.selector=`,
		`state.dispatch=buildDispatchViews(state.catalog)`,
		`Read-only candidate view`,
		`Read-only candidate view from the ${esc(CATALOG_KEY)} Registry handlers`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("/design.html is missing dispatch view UI %q", want)
		}
	}
}

// A node whose upstream tag has several Registry handlers is a selector, not
// a fixed service call. The graph must make that visually unambiguous.
func TestDesignPageDistinguishesSelectorNode(t *testing.T) {
	w := httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/design.html", nil))
	body := w.Body.String()
	for _, want := range []string{
		`.node.selector{`,
		`.node.selector .icon{`,
		`.sel-banner{`,
		`.edge.dispatch-edge{`,
		`${isSel?"selector":""}`,
		`kindHtml=isSel?'<span class="node-kind">SELECTOR</span>':""`,
		`◇ SELECTOR · ${cands.length} handlers`,
		`Not a fixed service call: the agent picks 1 handler per request`,
		`candidate ${n.idx}/${n.total}`,
		`url(#${toSel?"arrow-sel":"arrow"})`,
		`url(#arrow-cand)`,
		`${toSel?"◇ ":""}`,
		`${toSel?"dispatch-edge":""}`,
		`ov.byNode.size+" selector(s)"`,
		`◇ Selector policy ·`,
		`This box is a SELECTOR, not a fixed service call`,
		`Selector node · the agent picks one Registry handler at runtime`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("/design.html is missing selector node UI %q", want)
		}
	}
}

func TestLaunchPageHasDispatchControls(t *testing.T) {
	w := httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/launch.html", nil))
	body := w.Body.String()
	for _, want := range []string{
		`id="dispatchFields"`,
		`id="dataProfileInput"`,
		`id="selectorHintInput"`,
		`data_profile: dataProfile`,
		`selector_hint: selectorHint`,
		`Profile: " + d.data_profile`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("/launch.html is missing dispatch control %q", want)
		}
	}
}

// The Registry (catalog-k8s) is the authority for which service interfaces can
// handle a tag. routes-k8s must be a faithful compilation of that declaration.
func TestSeedRegistryHandlersCompileToRoutes(t *testing.T) {
	raw, err := os.ReadFile("../../demo/configs/k8s/configcenter-seed.json")
	if err != nil {
		t.Fatal(err)
	}
	var seed map[string]json.RawMessage
	if err := json.Unmarshal(raw, &seed); err != nil {
		t.Fatal(err)
	}
	var catalog struct {
		Tags     []map[string]any `json:"tags"`
		Services []struct {
			ID         string `json:"id"`
			Address    string `json:"address"`
			Port       int    `json:"port"`
			Interfaces []struct {
				ID   string `json:"id"`
				Path string `json:"path"`
			} `json:"interfaces"`
		} `json:"services"`
	}
	if err := json.Unmarshal(seed["catalog-k8s"], &catalog); err != nil {
		t.Fatal(err)
	}
	var routes []struct {
		Tag     string `json:"tag"`
		Targets []struct {
			Service    string `json:"service"`
			Rewrite    string `json:"rewrite"`
			Capability string `json:"capability"`
		} `json:"targets"`
		Selector *struct {
			Contract     string `json:"contract"`
			Capabilities []struct {
				ID string `json:"id"`
			} `json:"capabilities"`
		} `json:"selector"`
	}
	if err := json.Unmarshal(seed["routes-k8s"], &routes); err != nil {
		t.Fatal(err)
	}
	var info map[string]any
	for _, tag := range catalog.Tags {
		if tag["name"] == "info" {
			info = tag
		}
	}
	if info == nil {
		t.Fatal("catalog-k8s has no info tag")
	}
	handlers, ok := info["handlers"].([]any)
	if !ok || len(handlers) != 3 {
		t.Fatalf("info tag handlers = %v, want 3", info["handlers"])
	}
	if got := info["contract"]; got != "info.raw.v1" {
		t.Errorf("info contract = %v", got)
	}
	byID := map[string]struct{ addr, iface string }{}
	for _, s := range catalog.Services {
		for _, i := range s.Interfaces {
			byID[s.ID+"|"+i.ID] = struct{ addr, iface string }{s.Address, i.Path}
		}
	}
	want := map[string]struct{ addr, path string }{}
	for _, h := range handlers {
		m := h.(map[string]any)
		capability, _ := m["capability"].(string)
		key := fmt.Sprint(m["serviceId"], "|", m["interfaceId"])
		bound, ok := byID[key]
		if !ok {
			t.Errorf("handler %s references unregistered service/interface %s", capability, key)
			continue
		}
		want[capability] = struct{ addr, path string }{bound.addr, bound.iface}
	}
	var route *struct {
		Tag     string `json:"tag"`
		Targets []struct {
			Service    string `json:"service"`
			Rewrite    string `json:"rewrite"`
			Capability string `json:"capability"`
		} `json:"targets"`
		Selector *struct {
			Contract     string `json:"contract"`
			Capabilities []struct {
				ID string `json:"id"`
			} `json:"capabilities"`
		} `json:"selector"`
	}
	for i := range routes {
		if routes[i].Tag == "info" {
			route = &routes[i]
		}
	}
	if route == nil || route.Selector == nil {
		t.Fatal("routes-k8s info route has no selector")
	}
	if route.Selector.Contract != info["contract"] {
		t.Errorf("route contract = %q, registry = %v", route.Selector.Contract, info["contract"])
	}
	if len(route.Selector.Capabilities) != len(handlers) || len(route.Targets) != len(handlers) {
		t.Fatalf("compiled capabilities=%d targets=%d, registry handlers=%d",
			len(route.Selector.Capabilities), len(route.Targets), len(handlers))
	}
	for _, t2 := range route.Targets {
		w, ok := want[t2.Capability]
		if !ok {
			t.Errorf("route target capability %q is not declared in the Registry", t2.Capability)
			continue
		}
		if t2.Service != w.addr || t2.Rewrite != w.path {
			t.Errorf("capability %s: route %s%s, registry %s%s", t2.Capability, t2.Service, t2.Rewrite, w.addr, w.path)
		}
	}
}
