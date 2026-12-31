package engine

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func newLaunchPage(t *testing.T) string {
	t.Helper()
	w := httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/launch", nil))
	if w.Code != http.StatusOK {
		t.Fatalf("GET /launch = %d", w.Code)
	}
	return w.Body.String()
}

func newLaunchRequest(body string) *http.Request {
	return httptest.NewRequest(http.MethodPost, "/api/v1/demo/launch", strings.NewReader(body))
}

func TestCompensatedStatusOverridesBranchFailure(t *testing.T) {
	s, err := NewStore(StoreConfig{
		Pipelines: [][]string{
			{"reserve-stock", "charge-payment", "redeem-coupon", "confirm-order"},
			{"trigger-compensation", "restore-coupon", "refund-payment", "release-stock", CompensatedTag},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	base := time.Now()
	emit(t, s, "t-order-1", "reserve-stock", "request", "", "sp1", base)
	emit(t, s, "t-order-1", "reserve-stock", "response", "200", "sp1", base.Add(100*time.Millisecond))
	emit(t, s, "t-order-1", "charge-payment", "request", "", "sp2", base.Add(200*time.Millisecond))
	emit(t, s, "t-order-1", "charge-payment", "response", "500", "sp2", base.Add(300*time.Millisecond))
	emit(t, s, "t-order-1", "release-stock", "request", "", "sp3", base.Add(400*time.Millisecond))
	emit(t, s, "t-order-1", "release-stock", "response", "200", "sp3", base.Add(500*time.Millisecond))
	emit(t, s, "t-order-1", CompensatedTag, "request", "", "sp4", base.Add(600*time.Millisecond))
	emit(t, s, "t-order-1", CompensatedTag, "response", "200", "sp4", base.Add(700*time.Millisecond))
	f := s.Get("t-order-1")
	if f == nil || f.Status != StatusCompensated {
		t.Fatalf("status = %+v, want compensated", f)
	}
	if got := s.Stats().Compensated; got != 1 {
		t.Fatalf("Stats().Compensated = %d, want 1", got)
	}
	if retryableFlow(f) {
		t.Error("compensated flow must not be auto-retried")
	}
}

func TestLaunchPageExposesSagaFailBranch(t *testing.T) {
	w := newLaunchPage(t)
	for _, want := range []string{
		`data-flow="saga"`, `id="failBranchField"`, `id="failBranchInput"`,
		`saga_fail_branch: $("failBranchInput").value`,
		`Payment declined → refund payment, release stock`,
		`Coupon expired → restore coupon, refund payment, release stock`,
	} {
		if !strings.Contains(w, want) {
			t.Errorf("/launch is missing %q", want)
		}
	}
}

func TestLaunchPlanValidatesSagaFailBranch(t *testing.T) {
	for _, body := range []string{
		`{"flow":"saga","count":1,"saga_fail_branch":"x"}`,
		`{"flow":"info","count":1,"saga_fail_branch":"payment"}`,
	} {
		_, code, msg := parseLaunchPlan(newLaunchRequest(body))
		if code != 400 {
			t.Errorf("%s = %d, want 400", body, code)
		}
		if !strings.Contains(msg, "saga_fail_branch") {
			t.Errorf("%s error = %q", body, msg)
		}
	}
	for _, branch := range []string{"stock", "payment", "coupon"} {
		plan, code, msg := parseLaunchPlan(newLaunchRequest(`{"flow":"saga","count":1,"saga_fail_branch":"` + branch + `"}`))
		if code != 200 || plan.FailBranch != branch {
			t.Errorf("valid saga fail branch %s = %+v, code=%d, msg=%q", branch, plan, code, msg)
		}
	}
}

func TestLaunchPageExposesSagaUndoRetryControls(t *testing.T) {
	w := newLaunchPage(t)
	for _, want := range []string{
		`id="undoFailBranchInput"`, `id="undoFailTimesInput"`,
		`saga_undo_fail_branch: $("undoFailBranchInput").value`,
		`saga_undo_fail_times: Number($("undoFailTimesInput").value || 0)`,
		`exponential backoff`,
	} {
		if !strings.Contains(w, want) {
			t.Errorf("/launch is missing %q", want)
		}
	}
}

func TestLaunchPlanValidatesSagaUndoFailFields(t *testing.T) {
	for _, body := range []string{
		`{"flow":"saga","count":1,"saga_undo_fail_branch":"x"}`,
		`{"flow":"info","count":1,"saga_undo_fail_branch":"coupon"}`,
		`{"flow":"saga","count":1,"saga_undo_fail_times":21}`,
		`{"flow":"info","count":1,"saga_undo_fail_times":2}`,
	} {
		_, code, _ := parseLaunchPlan(newLaunchRequest(body))
		if code != 400 {
			t.Errorf("%s = %d, want 400", body, code)
		}
	}
	plan, code, msg := parseLaunchPlan(newLaunchRequest(
		`{"flow":"saga","count":1,"saga_fail_branch":"payment","saga_undo_fail_branch":"coupon","saga_undo_fail_times":2}`))
	if code != 200 || plan.UndoFailBranch != "coupon" || plan.UndoFailTimes != 2 {
		t.Errorf("valid undo failure plan = %+v, code=%d, msg=%q", plan, code, msg)
	}
}
