package lianjia

import (
	"fmt"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"
)

// Metrics exposes thread-safe Prometheus-compatible metrics without requiring external client packages.
type Metrics struct {
	mu              sync.RWMutex
	requestsTotal   map[string]int64
	retriesTotal    map[string]int64
	itemsSavedTotal map[string]int64
	circuitOpen     map[string]int
	runCoverage     map[string]float64
	dlqDepth        map[string]int64
	parseTotal      map[string]int64
	parseSuccess    map[string]int64
	fieldTotal      map[string]int64
	fieldMissing    map[string]int64
	durationSum     float64
	durationCount   int64
}

var (
	globalMetrics     *Metrics
	globalMetricsOnce sync.Once
)

// GetMetrics returns the process-wide Metrics registry.
func GetMetrics() *Metrics {
	globalMetricsOnce.Do(func() {
		globalMetrics = &Metrics{
			requestsTotal:   make(map[string]int64),
			retriesTotal:    make(map[string]int64),
			itemsSavedTotal: make(map[string]int64),
			circuitOpen:     make(map[string]int),
			runCoverage:     make(map[string]float64),
			dlqDepth:        make(map[string]int64),
			parseTotal:      make(map[string]int64),
			parseSuccess:    make(map[string]int64),
			fieldTotal:      make(map[string]int64),
			fieldMissing:    make(map[string]int64),
		}
	})
	return globalMetrics
}

func (m *Metrics) IncRequest(city, pageType, result string, dur time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	key := fmt.Sprintf("city=%q,page_type=%q,result=%q", city, pageType, result)
	m.requestsTotal[key]++
	if dur > 0 {
		m.durationSum += dur.Seconds()
		m.durationCount++
	}
}

func (m *Metrics) IncRetry(reason string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	key := fmt.Sprintf("reason=%q", reason)
	m.retriesTotal[key]++
}

func (m *Metrics) SetCircuitOpen(host string, open bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	v := 0
	if open {
		v = 1
	}
	m.circuitOpen[fmt.Sprintf("host=%q", host)] = v
}

func (m *Metrics) RecordParse(ruleVersion, pageType string, ok bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	key := fmt.Sprintf("rule_version=%q,page_type=%q", ruleVersion, pageType)
	m.parseTotal[key]++
	if ok {
		m.parseSuccess[key]++
	}
}

func (m *Metrics) RecordField(field, ruleVersion string, missing bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	key := fmt.Sprintf("field=%q,rule_version=%q", field, ruleVersion)
	m.fieldTotal[key]++
	if missing {
		m.fieldMissing[key]++
	}
}

func (m *Metrics) IncItemSaved(changeType string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.itemsSavedTotal[fmt.Sprintf("change_type=%q", changeType)]++
}

func (m *Metrics) SetRunCoverage(city string, ratio float64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.runCoverage[fmt.Sprintf("city=%q", city)] = ratio
}

func (m *Metrics) IncDLQ(reason string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.dlqDepth[fmt.Sprintf("reason=%q", reason)]++
}

// ServeHTTP renders Prometheus text exposition format on /metrics.
func (m *Metrics) ServeHTTP(w http.ResponseWriter, _ *http.Request) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	var sb strings.Builder
	writeCounter(&sb, "crawler_requests_total", m.requestsTotal)
	writeCounter(&sb, "crawler_retries_total", m.retriesTotal)
	writeCounter(&sb, "crawler_items_saved_total", m.itemsSavedTotal)
	writeIntGauge(&sb, "crawler_circuit_open", m.circuitOpen)
	writeFloatGauge(&sb, "crawler_run_coverage_ratio", m.runCoverage)
	writeCounter(&sb, "crawler_dlq_depth", m.dlqDepth)

	sb.WriteString("# TYPE crawler_request_duration_seconds summary\n")
	sb.WriteString(fmt.Sprintf("crawler_request_duration_seconds_sum %.6f\n", m.durationSum))
	sb.WriteString(fmt.Sprintf("crawler_request_duration_seconds_count %d\n", m.durationCount))

	parseRatios := make(map[string]float64, len(m.parseTotal))
	for k, total := range m.parseTotal {
		if total > 0 {
			parseRatios[k] = float64(m.parseSuccess[k]) / float64(total)
		}
	}
	writeFloatGauge(&sb, "crawler_parse_success_ratio", parseRatios)

	fieldRatios := make(map[string]float64, len(m.fieldTotal))
	for k, total := range m.fieldTotal {
		if total > 0 {
			fieldRatios[k] = float64(m.fieldMissing[k]) / float64(total)
		}
	}
	writeFloatGauge(&sb, "crawler_field_missing_ratio", fieldRatios)

	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	_, _ = w.Write([]byte(sb.String()))
}

// StartMetricsServer launches an HTTP /metrics endpoint in the background.
func StartMetricsServer(addr string) {
	if addr == "" {
		return
	}
	mux := http.NewServeMux()
	mux.Handle("/metrics", GetMetrics())
	srv := &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		_ = srv.ListenAndServe()
	}()
}

func writeCounter(sb *strings.Builder, name string, data map[string]int64) {
	if len(data) == 0 {
		return
	}
	sb.WriteString(fmt.Sprintf("# TYPE %s counter\n", name))
	keys := sortedKeys(data)
	for _, k := range keys {
		sb.WriteString(fmt.Sprintf("%s{%s} %d\n", name, k, data[k]))
	}
}

func writeIntGauge(sb *strings.Builder, name string, data map[string]int) {
	if len(data) == 0 {
		return
	}
	sb.WriteString(fmt.Sprintf("# TYPE %s gauge\n", name))
	keys := sortedKeys(data)
	for _, k := range keys {
		sb.WriteString(fmt.Sprintf("%s{%s} %d\n", name, k, data[k]))
	}
}

func writeFloatGauge(sb *strings.Builder, name string, data map[string]float64) {
	if len(data) == 0 {
		return
	}
	sb.WriteString(fmt.Sprintf("# TYPE %s gauge\n", name))
	keys := sortedKeys(data)
	for _, k := range keys {
		sb.WriteString(fmt.Sprintf("%s{%s} %.6f\n", name, k, data[k]))
	}
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
