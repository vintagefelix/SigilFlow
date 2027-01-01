package flowclient

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"regexp"
	"testing"
	"time"
)

func TestNewTaskIDUsesDateTimeAndRandom(t *testing.T) {
	re := regexp.MustCompile(`^\d{8}-\d{6}-[0-9a-f]{8}$`)
	seen := make(map[string]bool)
	for i := 0; i < 50; i++ {
		id := NewTaskID()
		if !re.MatchString(id) {
			t.Fatalf("NewTaskID() = %q, want YYYYMMDD-HHMMSS-<8 hex>", id)
		}
		if seen[id] {
			t.Fatalf("duplicate task id %q", id)
		}
		seen[id] = true
	}
}

func TestFromRequest(t *testing.T) {
	r := httptest.NewRequest(http.MethodPost, "/processInfo", nil)
	r.Header.Set(HeaderTaskID, "task-1")
	r.Header.Set(HeaderSpanID, "span-a")
	r.Header.Set(HeaderParentSpanID, "span-root")

	ctx := FromRequest(r)
	if ctx.TaskID != "task-1" || ctx.SpanID != "span-a" {
		t.Fatalf("unexpected context: %+v", ctx)
	}
}

func TestFromRequestGeneratesRootContext(t *testing.T) {
	ctx := FromRequest(httptest.NewRequest(http.MethodPost, "/processInfo", nil))
	if ctx.TaskID == "" || ctx.SpanID == "" {
		t.Fatalf("expected generated ids, got %+v", ctx)
	}
	if ctx.TaskID == ctx.SpanID {
		t.Fatalf("taskid and spanid should be independent")
	}
}

func TestOutputSetsTracingHeaders(t *testing.T) {
	var got http.Header
	var body []byte
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.Header.Clone()
		if r.URL.Path != "/output/info" {
			t.Errorf("unexpected path %q", r.URL.Path)
		}
		if r.Method != http.MethodPost {
			t.Errorf("unexpected method %q", r.Method)
		}
		body, _ = io.ReadAll(r.Body)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	c := New(srv.URL)
	c.NewID = func() string { return "span-new" }
	resp, err := c.Output(
		Context{TaskID: "task-1", SpanID: "span-current"},
		"info",
		[]byte(`{"priority":"high"}`),
		http.Header{"Level": []string{"high"}, HeaderSpanID: []string{"forged"}},
	)
	if err != nil {
		t.Fatalf("Output: %v", err)
	}
	defer resp.Body.Close()

	if got.Get(HeaderTaskID) != "task-1" {
		t.Errorf("taskid = %q", got.Get(HeaderTaskID))
	}
	if got.Get(HeaderSpanID) != "span-new" {
		t.Errorf("spanid = %q", got.Get(HeaderSpanID))
	}
	if got.Get(HeaderParentSpanID) != "span-current" {
		t.Errorf("parent-spanid = %q", got.Get(HeaderParentSpanID))
	}
	if got.Get("Level") != "high" {
		t.Errorf("extra header lost: %q", got.Get("Level"))
	}
	if !bytes.Equal(body, []byte(`{"priority":"high"}`)) {
		t.Errorf("body = %q", body)
	}
}

func TestOutputRejectsInvalidTag(t *testing.T) {
	c := New("http://127.0.0.1:10000")
	if _, err := c.Output(Context{TaskID: "t", SpanID: "s"}, "info/sub", nil, nil); err == nil {
		t.Fatal("expected error for tag with slash")
	}
	if _, err := c.Output(Context{TaskID: "", SpanID: "s"}, "info", nil, nil); err == nil {
		t.Fatal("expected error for empty taskid")
	}
}

func TestNewWithTimeout(t *testing.T) {
	if c := New("http://127.0.0.1:10000"); c.HTTP.Timeout != DefaultClientTimeout {
		t.Fatalf("New default timeout = %v, want %v", c.HTTP.Timeout, DefaultClientTimeout)
	}
	if c := NewWithTimeout("http://127.0.0.1:10000", 30*time.Second); c.HTTP.Timeout != 30*time.Second {
		t.Fatalf("custom timeout = %v", c.HTTP.Timeout)
	}
	if c := NewWithTimeout("http://127.0.0.1:10000", 0); c.HTTP.Timeout != DefaultClientTimeout {
		t.Fatalf("zero timeout should fall back to default, got %v", c.HTTP.Timeout)
	}
	if c := NewWithTimeout("", 0); c.Endpoint != DefaultEndpoint {
		t.Fatalf("empty endpoint should fall back to default, got %q", c.Endpoint)
	}
}

func TestWithJSONFieldsMergesObjectBody(t *testing.T) {
	out := WithJSONFields([]byte(`{"source":"loadgen","priority":"normal"}`), map[string]any{
		"service":    "algorithm-service",
		"output_tag": "infoInfo",
		"mock":       map[string]any{"amount": 128.5, "currency": "CNY"},
	})
	var got map[string]any
	if err := json.Unmarshal(out, &got); err != nil {
		t.Fatalf("result is not JSON: %v (%s)", err, out)
	}
	if got["source"] != "loadgen" || got["priority"] != "normal" {
		t.Errorf("upstream JSON fields lost: %s", out)
	}
	if got["service"] != "algorithm-service" || got["output_tag"] != "infoInfo" {
		t.Errorf("new fields missing: %s", out)
	}
	mock, ok := got["mock"].(map[string]any)
	if !ok || mock["amount"] != 128.5 || mock["currency"] != "CNY" {
		t.Errorf("mock payload missing: %s", out)
	}
}

func TestWithJSONFieldsKeepsNonJSONBody(t *testing.T) {
	out := WithJSONFields([]byte("plain text"), map[string]any{"service": "fusion-service"})
	var got map[string]any
	if err := json.Unmarshal(out, &got); err != nil {
		t.Fatalf("result is not JSON: %v (%s)", err, out)
	}
	if got["upstream_body"] != "plain text" || got["service"] != "fusion-service" {
		t.Errorf("unexpected merged body: %s", out)
	}
}

func TestFromRequestReadsTransactionHeaders(t *testing.T) {
	r := httptest.NewRequest(http.MethodPost, "/saga/branch", nil)
	r.Header.Set(HeaderTaskID, "task-9")
	r.Header.Set(HeaderSpanID, "span-9")
	r.Header.Set(HeaderTransactionID, "tx-1")
	r.Header.Set(HeaderTransactionRole, TxRoleForward)
	r.Header.Set(HeaderTransactionBranch, "stock")
	ctx := FromRequest(r)
	if ctx.TransactionID != "tx-1" || ctx.TransactionRole != TxRoleForward || ctx.TransactionBranch != "stock" {
		t.Fatalf("transaction headers not read: %+v", ctx)
	}
}

func TestOutputPropagatesTransactionHeaders(t *testing.T) {
	var got http.Header
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.Header.Clone()
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()
	c := New(srv.URL)
	c.NewID = func() string { return "span-next" }
	ctx := Context{
		TaskID: "task-1", SpanID: "span-current",
		TransactionID: "tx-1", TransactionRole: TxRoleForward, TransactionBranch: "stock",
	}
	// extra cannot override the context's transaction identity
	extra := http.Header{
		HeaderTransactionID:     []string{"forged"},
		HeaderTransactionRole:   []string{"forged"},
		HeaderTransactionBranch: []string{"forged"},
	}
	resp, err := c.Output(ctx, "reserve-stock", []byte(`{}`), extra)
	if err != nil {
		t.Fatalf("Output: %v", err)
	}
	defer resp.Body.Close()
	if got.Get(HeaderTransactionID) != "tx-1" {
		t.Errorf("x-transaction-id = %q", got.Get(HeaderTransactionID))
	}
	if got.Get(HeaderTransactionRole) != TxRoleForward {
		t.Errorf("x-transaction-role = %q", got.Get(HeaderTransactionRole))
	}
	if got.Get(HeaderTransactionBranch) != "stock" {
		t.Errorf("x-transaction-branch = %q", got.Get(HeaderTransactionBranch))
	}
}

func TestContextWithoutTransactionOmitsTransactionHeaders(t *testing.T) {
	var got http.Header
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.Header.Clone()
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()
	resp, err := New(srv.URL).Output(Context{TaskID: "task-1", SpanID: "span-1"}, "info", []byte(`{}`), nil)
	if err != nil {
		t.Fatalf("Output: %v", err)
	}
	defer resp.Body.Close()
	if v := got.Get(HeaderTransactionID); v != "" {
		t.Fatalf("unexpected transaction id %q on non-transactional call", v)
	}
}

func TestNewTransactionID(t *testing.T) {
	id := NewTransactionID()
	if !regexp.MustCompile(`^tx-\d{8}-\d{6}-[0-9a-f]{8}$`).MatchString(id) {
		t.Fatalf("NewTransactionID() = %q", id)
	}
}

type staticResolver map[string]string

func (r staticResolver) Resolve(tag string) (string, bool) {
	u, ok := r[tag]
	return u, ok
}

func TestOutputWithResolverCallsDownstreamDirectly(t *testing.T) {
	var gotPath, gotTag string
	var gotHeader http.Header
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotTag = r.Header.Get(HeaderFlowTag)
		gotHeader = r.Header.Clone()
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()
	c := NewWithTimeout("http://127.0.0.1:10000", time.Second)
	c.Resolver = staticResolver{"info": srv.URL + "/processInfo"}
	resp, err := c.Output(Context{TaskID: "t1", SpanID: "s1"}, "info", []byte(`{}`), http.Header{
		HeaderFlowTag: []string{"forged"},
	})
	if err != nil {
		t.Fatalf("Output: %v", err)
	}
	defer resp.Body.Close()
	if gotPath != "/processInfo" {
		t.Fatalf("path = %q, want /processInfo", gotPath)
	}
	if gotTag != "info" {
		t.Fatalf("x-flow-tag = %q, want info", gotTag)
	}
	if gotHeader.Get(HeaderTaskID) != "t1" || gotHeader.Get(HeaderParentSpanID) != "s1" {
		t.Fatalf("missing flow headers: %v", gotHeader)
	}
}
