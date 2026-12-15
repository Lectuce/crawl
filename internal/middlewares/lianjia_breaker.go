package middlewares

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"time"

	"github.com/lizongying/go-crawler-example/internal/lianjia"
	"github.com/lizongying/go-crawler/pkg"
)

var (
	ErrBlockedOrVerify  = errors.New("blocked or verification page encountered")
	ErrLayoutOrShell    = errors.New("empty shell or DOM layout changed")
	ErrResourceNotFound = errors.New("target resource not found (404)")
)

// LianjiaBreakerMiddleware classifies HTTP responses before RetryMiddleware(20)
// and trips the host circuit breaker on 403/429/forbidden/verification/shell responses.
type LianjiaClassifierMiddleware struct {
	pkg.UnimplementedMiddleware
	logger   pkg.Logger
	policy   *lianjia.PolicyConfig
	circuit  *CircuitState
	rawStore *lianjia.RawStore
	repo     *lianjia.MongoRepo
	proxy    *lianjia.SessionProxy
}

func NewLianjiaClassifierMiddleware(policy *lianjia.PolicyConfig, circuit *CircuitState, rawStore *lianjia.RawStore, repo *lianjia.MongoRepo) *LianjiaClassifierMiddleware {
	return &LianjiaClassifierMiddleware{
		policy:   policy,
		circuit:  circuit,
		rawStore: rawStore,
		repo:     repo,
	}
}

// WithProxy attaches the SessionProxy so dead or blocked relays are invalidated for retry rotation.
func (m *LianjiaClassifierMiddleware) WithProxy(proxy *lianjia.SessionProxy) *LianjiaClassifierMiddleware {
	m.proxy = proxy
	return m
}

func (m *LianjiaClassifierMiddleware) Start(ctx context.Context, spider pkg.Spider) error {
	if err := m.UnimplementedMiddleware.Start(ctx, spider); err != nil {
		return err
	}
	if m.policy == nil {
		m.policy = lianjia.DefaultPolicyConfig()
	}
	if m.circuit == nil && spider.GetCrawler() != nil {
		m.circuit = NewCircuitState(spider.GetCrawler().GetRedis())
	}
	if m.rawStore == nil && spider.GetCrawler() != nil {
		m.rawStore = lianjia.NewRawStore(spider.GetCrawler().GetStore(), "")
	}
	if m.repo == nil && spider.GetCrawler() != nil && spider.GetCrawler().GetMongoDb() != nil {
		m.repo = lianjia.NewMongoRepo(spider.GetCrawler().GetMongoDb())
	}
	return nil
}

func (m *LianjiaClassifierMiddleware) ProcessResponse(_ pkg.Context, resp pkg.Response) error {
	req := resp.GetRequest()
	if req == nil {
		return nil
	}
	reqCtx := req.RequestContext()
	traceID := TraceIDFromContext(reqCtx)
	startedAt := StartTimeFromContext(reqCtx)
	var dur time.Duration
	if !startedAt.IsZero() {
		dur = time.Since(startedAt)
	}
	pageType := req.GetExtraName()
	if pageType == "" {
		pageType = "unknown"
	}

	// Network-level failure (no HTTP response received): invalidate cached proxy and apply bounded exponential backoff before RetryMiddleware.
	if resp.GetResponse() == nil {
		if m.proxy != nil {
			m.proxy.Invalidate(req.GetProxy())
		}
		lianjia.GetMetrics().IncRequest(m.policy.CityCode, pageType, "network_error", dur)
		m.prepareTransientRetry(req, "network_error")
		return nil
	}

	finalURL := resp.Url()
	if resp.GetResponse().Request != nil && resp.GetResponse().Request.URL != nil {
		finalURL = resp.GetResponse().Request.URL.String()
	}

	cls := lianjia.ClassifyPage(resp.StatusCode(), finalURL, resp.BodyBytes())
	lianjia.GetMetrics().IncRequest(m.policy.CityCode, pageType, string(cls), dur)

	host := extractHost(finalURL, resp.URL())
	zero := uint8(0)

	switch cls {
	case lianjia.PageNormalList, lianjia.PageNormalDetail, lianjia.PageEmptyList:
		return nil

	case lianjia.PageForbidden, lianjia.PageRateLimited, lianjia.PageVerification:
		if m.proxy != nil && req.GetProxy() != nil {
			m.proxy.Invalidate(req.GetProxy())
			if req.GetRetryTimes() < m.policy.RetryMaxTimes {
				m.logger.Warn("proxied request blocked, rotating proxy", "classification:", cls, "url:", finalURL, "retry:", req.GetRetryTimes()+1)
				m.prepareTransientRetry(req, string(cls))
				return nil
			}
		}
		req.SetRetryMaxTimes(&zero)
		if m.circuit != nil {
			m.circuit.Trip(context.Background(), host, m.policy.CircuitCooldown, string(cls))
		}
		m.archiveAnomaly(req, traceID, pageType, string(cls), resp.BodyBytes())
		m.logger.Error("circuit tripped", "classification:", cls, "status:", resp.StatusCode(), "url:", finalURL, "trace_id:", traceID)
		return errors.Join(pkg.ErrIgnoreResponse, fmt.Errorf("%w: %s (status=%d)", ErrBlockedOrVerify, cls, resp.StatusCode()))

	case lianjia.PageShellOrLayoutChanged:
		req.SetRetryMaxTimes(&zero)
		m.archiveAnomaly(req, traceID, pageType, string(cls), resp.BodyBytes())
		lianjia.GetMetrics().RecordParse(m.policy.RuleVersion, pageType, false)
		m.logger.Error("shell or layout change detected", "url:", finalURL, "trace_id:", traceID)
		return errors.Join(pkg.ErrIgnoreResponse, fmt.Errorf("%w: %s", ErrLayoutOrShell, finalURL))

	case lianjia.PageNotFound:
		req.SetRetryMaxTimes(&zero)
		return errors.Join(pkg.ErrIgnoreResponse, ErrResourceNotFound)

	case lianjia.PageTransientError:
		m.prepareTransientRetry(req, fmt.Sprintf("http_%d", resp.StatusCode()))
		return nil
	}

	return nil
}

func (m *LianjiaClassifierMiddleware) prepareTransientRetry(req pkg.Request, reason string) {
	maxRetries := m.policy.RetryMaxTimes
	req.SetRetryMaxTimes(&maxRetries)

	attempt := req.GetRetryTimes()
	if attempt >= maxRetries {
		return
	}
	lianjia.GetMetrics().IncRetry(reason)

	// Recommended backoff: 5s on first retry, 30s on second retry + up to 2s jitter.
	backoff := 5 * time.Second
	if attempt >= 1 {
		backoff = 30 * time.Second
	}
	jitter := time.Duration(rand.Intn(2000)) * time.Millisecond
	wait := backoff + jitter

	ctx := req.RequestContext()
	if ctx == nil || ctx.Err() != nil {
		ctx = context.Background()
	}
	select {
	case <-ctx.Done():
	case <-time.After(wait):
	}
}

func (m *LianjiaClassifierMiddleware) archiveAnomaly(req pkg.Request, traceID, pageType, reason string, body []byte) {
	if m.rawStore == nil {
		return
	}
	now := time.Now().UTC()
	rawKey, err := m.rawStore.SaveRaw(m.policy.CityCode, pageType+"_anomaly", req.GetUniqueKey(), traceID, now, body)
	if err != nil {
		m.logger.Warn("save anomaly raw failed:", err)
		return
	}
	if m.repo != nil {
		_ = m.repo.RecordParseError(context.Background(), lianjia.ParseErrorRecord{
			TraceID:      traceID,
			CityCode:     m.policy.CityCode,
			PageType:     pageType,
			URL:          req.GetUrl(),
			RuleVersion:  m.policy.RuleVersion,
			Reason:       reason,
			RawObjectKey: rawKey,
			Resolved:     false,
		}, m.policy.RawTTL)
		lianjia.GetMetrics().IncDLQ(reason)
	}
}

func (m *LianjiaClassifierMiddleware) FromSpider(spider pkg.Spider) pkg.Middleware {
	if m == nil {
		return new(LianjiaClassifierMiddleware).FromSpider(spider)
	}
	m.UnimplementedMiddleware.FromSpider(spider)
	m.logger = spider.GetLogger()
	return m
}
