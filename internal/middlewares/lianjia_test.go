package middlewares

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lizongying/go-crawler-example/internal/lianjia"
	"github.com/lizongying/go-crawler/pkg"
	"github.com/lizongying/go-crawler/pkg/request"
	"github.com/lizongying/go-crawler/pkg/response"
	"github.com/lizongying/go-crawler/pkg/spider"
)

type noopLogger struct{}

func (noopLogger) Debug(...any)          {}
func (noopLogger) Debugf(string, ...any) {}
func (noopLogger) Info(...any)           {}
func (noopLogger) Infof(string, ...any)  {}
func (noopLogger) Warn(...any)           {}
func (noopLogger) Warnf(string, ...any)  {}
func (noopLogger) Error(...any)          {}
func (noopLogger) Errorf(string, ...any) {}

func newMockResponse(statusCode int, targetURL string, body []byte) pkg.Response {
	u, _ := url.Parse(targetURL)
	req := request.NewRequest().SetUrl(targetURL)
	maxRetries := uint8(2)
	req.SetRetryMaxTimes(&maxRetries)

	httpResp := &http.Response{
		StatusCode: statusCode,
		Request:    &http.Request{URL: u},
	}
	resp := new(response.Response)
	resp.SetResponse(httpResp)
	resp.SetRequest(req)
	resp.SetStatusCode(statusCode)
	resp.SetBodyBytes(body)
	return resp
}

func TestClassifierTripsCircuitOnForbiddenAndRateLimit(t *testing.T) {
	policy := lianjia.DefaultPolicyConfig()
	policy.CircuitCooldown = 5 * time.Minute
	circuit := NewCircuitState(nil)

	mw := &LianjiaClassifierMiddleware{
		logger:  noopLogger{},
		policy:  policy,
		circuit: circuit,
	}

	// 1. 403 Forbidden must disable retries and trip circuit breaker
	resp403 := newMockResponse(403, "https://nn.lianjia.com/ershoufang/", []byte("forbidden"))
	err := mw.ProcessResponse(nil, resp403)
	if !errors.Is(err, pkg.ErrIgnoreResponse) || !errors.Is(err, ErrBlockedOrVerify) {
		t.Fatalf("expected ErrIgnoreResponse+ErrBlockedOrVerify, got %v", err)
	}
	if rm := resp403.GetRequest().GetRetryMaxTimes(); rm == nil || *rm != 0 {
		t.Fatalf("expected retry_max_times=0 after 403, got %v", rm)
	}
	if !circuit.IsOpen(context.Background(), "nn.lianjia.com") {
		t.Fatalf("expected circuit breaker to be open for nn.lianjia.com")
	}

	// 2. Gate middleware must block subsequent requests while circuit is open
	gate := &LianjiaGateMiddleware{
		logger:  noopLogger{},
		policy:  policy,
		circuit: circuit,
	}
	gateErr := gate.ProcessRequest(nil, request.NewRequest().SetUrl("https://nn.lianjia.com/ershoufang/pg2/"))
	if !errors.Is(gateErr, pkg.ErrIgnoreRequest) || !errors.Is(gateErr, ErrHostCircuitOpen) {
		t.Fatalf("expected ErrHostCircuitOpen from gate, got %v", gateErr)
	}

	// 3. 404 Not Found must disable retries without tripping circuit
	circuit2 := NewCircuitState(nil)
	mw2 := &LianjiaClassifierMiddleware{
		logger:  noopLogger{},
		policy:  policy,
		circuit: circuit2,
	}
	resp404 := newMockResponse(404, "https://nn.lianjia.com/ershoufang/105123081462.html", []byte("not found"))
	err404 := mw2.ProcessResponse(nil, resp404)
	if !errors.Is(err404, ErrResourceNotFound) {
		t.Fatalf("expected ErrResourceNotFound, got %v", err404)
	}
	if rm := resp404.GetRequest().GetRetryMaxTimes(); rm == nil || *rm != 0 {
		t.Fatalf("expected retry_max_times=0 after 404, got %v", rm)
	}
	if circuit2.IsOpen(context.Background(), "nn.lianjia.com") {
		t.Fatalf("404 should not trip circuit breaker")
	}
}

func TestGateKillSwitchBlocksRequests(t *testing.T) {
	policy := lianjia.DefaultPolicyConfig()
	policy.KillSwitch = true
	gate := &LianjiaGateMiddleware{
		logger:  noopLogger{},
		policy:  policy,
		circuit: NewCircuitState(nil),
	}
	err := gate.ProcessRequest(nil, request.NewRequest().SetUrl("https://nn.lianjia.com/ershoufang/"))
	if !errors.Is(err, pkg.ErrIgnoreRequest) || !errors.Is(err, ErrKillSwitchActive) {
		t.Fatalf("expected ErrKillSwitchActive, got %v", err)
	}
}

func TestSessionProxyAndUserAgent(t *testing.T) {
	const target = "http://listing.invalid"
	var robotUA atomic.Value
	relay := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.String() != target+"/robots.txt" {
			t.Errorf("unexpected proxied request: %s", r.URL)
		}
		robotUA.Store(r.UserAgent())
		fmt.Fprintln(w, "User-agent: *\nDisallow: /private")
	}))
	defer relay.Close()
	var lookups atomic.Int32
	pool := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		lookups.Add(1)
		fmt.Fprintf(w, `{"proxy":%q}`, strings.TrimPrefix(relay.URL, "http://"))
	}))
	defer pool.Close()
	path := filepath.Join(t.TempDir(), "policy.yml")
	if err := os.WriteFile(path, []byte("user_agents: [test-bot-a, test-bot-b]\nproxy_pool_url: "+pool.URL+"/get/\n"), 0600); err != nil {
		t.Fatal(err)
	}
	policy, err := lianjia.LoadPolicyConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	if policy.UserAgent != "test-bot-a" && policy.UserAgent != "test-bot-b" {
		t.Fatalf("unexpected UA: %s", policy.UserAgent)
	}
	proxy := lianjia.NewSessionProxy(policy.ProxyPoolURL)
	gate := NewLianjiaGateMiddleware(policy, NewCircuitState(nil), proxy)
	for range 2 {
		req := request.NewRequest().SetUrl(target + "/list")
		if err := gate.ProcessRequest(nil, req); err != nil {
			t.Fatal(err)
		}
		if req.IsProxyEnable() == nil || !*req.IsProxyEnable() || req.GetProxy().String() != relay.URL || req.GetHeader("User-Agent") != policy.UserAgent {
			t.Fatal("request did not use the selected proxy and UA")
		}
	}
	base, err := spider.NewBaseSpider(noopLogger{})
	if err != nil {
		t.Fatal(err)
	}
	robots := NewLianjiaRobotsMiddleware(policy, proxy).FromSpider(base.SetHost(target))
	err = robots.ProcessRequest(nil, request.NewRequest().SetUrl(target+"/private"))
	if !errors.Is(err, pkg.ErrNotAllowRequest) || robotUA.Load() != policy.UserAgent || lookups.Load() != 1 {
		t.Fatalf("robots check: err=%v UA=%v pool lookups=%d", err, robotUA.Load(), lookups.Load())
	}
}

func TestProxyPoolFailureStopsRequest(t *testing.T) {
	pool := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"proxy":"missing-port"}`)
	}))
	defer pool.Close()
	gate := NewLianjiaGateMiddleware(lianjia.DefaultPolicyConfig(), NewCircuitState(nil), lianjia.NewSessionProxy(pool.URL))
	gate.logger = noopLogger{}
	err := gate.ProcessRequest(nil, request.NewRequest().SetUrl("https://listing.invalid/list"))
	if !errors.Is(err, pkg.ErrIgnoreRequest) {
		t.Fatalf("expected request to stop on pool failure, got %v", err)
	}
}

func TestSessionProxyRotatesOnNetworkError(t *testing.T) {
	var seq atomic.Int32
	pool := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := seq.Add(1)
		fmt.Fprintf(w, `{"proxy":"http://127.0.0.1:%d"}`, 18080+n)
	}))
	defer pool.Close()

	policy := lianjia.DefaultPolicyConfig()
	policy.RetryMaxTimes = 0
	proxy := lianjia.NewSessionProxy(pool.URL + "/get/?type=https")
	gate := NewLianjiaGateMiddleware(policy, NewCircuitState(nil), proxy)
	gate.logger = noopLogger{}
	classifier := NewLianjiaClassifierMiddleware(policy, NewCircuitState(nil), nil, nil).WithProxy(proxy)
	classifier.logger = noopLogger{}

	req1 := request.NewRequest().SetUrl("https://nn.lianjia.com/ershoufang/")
	if err := gate.ProcessRequest(nil, req1); err != nil {
		t.Fatal(err)
	}
	if got := req1.GetProxy().String(); got != "http://127.0.0.1:18081" {
		t.Fatalf("expected first proxy, got %s", got)
	}

	// Simulate network failure (GetResponse() == nil)
	netErrResp := new(response.Response)
	netErrResp.SetRequest(req1)
	if err := classifier.ProcessResponse(nil, netErrResp); err != nil {
		t.Fatal(err)
	}

	req2 := request.NewRequest().SetUrl("https://nn.lianjia.com/ershoufang/")
	if err := gate.ProcessRequest(nil, req2); err != nil {
		t.Fatal(err)
	}
	if got := req2.GetProxy().String(); got != "http://127.0.0.1:18082" {
		t.Fatalf("expected rotated proxy after network error, got %s", got)
	}
}

func TestGateResetsCancelledContextOnRetry(t *testing.T) {
	pool := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"proxy":"http://127.0.0.1:18081"}`)
	}))
	defer pool.Close()

	policy := lianjia.DefaultPolicyConfig()
	gate := NewLianjiaGateMiddleware(policy, NewCircuitState(nil), lianjia.NewSessionProxy(pool.URL+"/get/?type=https"))
	gate.logger = noopLogger{}

	expiredCtx, cancel := context.WithCancel(context.Background())
	cancel()
	req := request.NewRequest().SetUrl("https://nn.lianjia.com/ershoufang/")
	req.WithRequestContext(expiredCtx)

	if err := gate.ProcessRequest(nil, req); err != nil {
		t.Fatalf("expected gate to recover cancelled retry context, got %v", err)
	}
	if req.RequestContext().Err() != nil {
		t.Fatalf("expected fresh non-cancelled request context, got %v", req.RequestContext().Err())
	}
}
