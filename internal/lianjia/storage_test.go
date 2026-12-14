package lianjia

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestRawStoreRoundtripAndMetrics(t *testing.T) {
	tmpDir := t.TempDir()
	rs := NewRawStore(nil, "test-bucket")
	rs.localRoot = tmpDir

	now := time.Date(2026, 12, 14, 1, 0, 0, 0, time.UTC)
	payload := []byte("<html><body>test lianjia html</body></html>")
	key, err := rs.SaveRaw("nn", "detail", "105123081462", "trace-1", now, payload)
	if err != nil {
		t.Fatalf("SaveRaw failed: %v", err)
	}
	if !strings.HasPrefix(key, "file://") {
		t.Fatalf("expected file:// key, got %s", key)
	}

	loaded, err := rs.LoadRaw(context.Background(), key)
	if err != nil {
		t.Fatalf("LoadRaw failed: %v", err)
	}
	if string(loaded) != string(payload) {
		t.Fatalf("roundtrip mismatch: got %q, want %q", string(loaded), string(payload))
	}

	m := GetMetrics()
	m.IncRequest("nn", "detail", "normal_detail", 150*time.Millisecond)
	m.IncItemSaved("created")
	m.SetRunCoverage("nn", 1.0)

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	m.ServeHTTP(rec, req)
	body := rec.Body.String()
	for _, want := range []string{
		"crawler_requests_total",
		"crawler_items_saved_total",
		"crawler_run_coverage_ratio",
		"crawler_request_duration_seconds_sum",
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("expected metric %s in output:\n%s", want, body)
		}
	}
}
