package middlewares

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"testing"
	"time"

	"github.com/lizongying/go-crawler-example/internal/lianjia"
	"github.com/lizongying/go-crawler/pkg"
	"github.com/lizongying/go-crawler/pkg/request"
	"github.com/lizongying/go-crawler/pkg/response"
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
