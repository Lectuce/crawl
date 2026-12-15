package middlewares

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"net/url"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/lizongying/go-crawler-example/internal/lianjia"
	"github.com/lizongying/go-crawler/pkg"
	"github.com/redis/go-redis/v9"
	"golang.org/x/time/rate"
)

var (
	ErrKillSwitchActive = errors.New("kill switch active")
	ErrCityDisabled     = errors.New("city crawling disabled")
	ErrDailyBudgetUsed  = errors.New("daily request budget exhausted")
	ErrHostCircuitOpen  = errors.New("host circuit breaker is open")
)

type traceKeyType struct{}
type startTimeKeyType struct{}

var (
	traceCtxKey     = traceKeyType{}
	startTimeCtxKey = startTimeKeyType{}
)

// TraceIDFromContext extracts the per-request trace_id attached by LianjiaGateMiddleware.
func TraceIDFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	if v, ok := ctx.Value(traceCtxKey).(string); ok {
		return v
	}
	return ""
}

// StartTimeFromContext extracts the request start timestamp attached by LianjiaGateMiddleware.
func StartTimeFromContext(ctx context.Context) time.Time {
	if ctx == nil {
		return time.Time{}
	}
	if v, ok := ctx.Value(startTimeCtxKey).(time.Time); ok {
		return v
	}
	return time.Time{}
}

// CircuitState coordinates host-level circuit breaking across local memory and Redis.
type CircuitState struct {
	mu       sync.RWMutex
	openTill map[string]time.Time
	rdb      *redis.Client
}

func NewCircuitState(rdb *redis.Client) *CircuitState {
	return &CircuitState{
		openTill: make(map[string]time.Time),
		rdb:      rdb,
	}
}

func (c *CircuitState) Trip(ctx context.Context, host string, cooldown time.Duration, reason string) {
	if host == "" {
		return
	}
	until := time.Now().Add(cooldown)
	c.mu.Lock()
	c.openTill[host] = until
	c.mu.Unlock()

	lianjia.GetMetrics().SetCircuitOpen(host, true)
	if c.rdb != nil {
		_ = c.rdb.Set(ctx, "lianjia:cb:"+host, reason, cooldown).Err()
	}
}

func (c *CircuitState) IsOpen(ctx context.Context, host string) bool {
	if host == "" {
		return false
	}
	c.mu.RLock()
	until, ok := c.openTill[host]
	c.mu.RUnlock()
	if ok && time.Now().Before(until) {
		return true
	}
	if c.rdb != nil {
		exists, err := c.rdb.Exists(ctx, "lianjia:cb:"+host).Result()
		if err == nil && exists > 0 {
			lianjia.GetMetrics().SetCircuitOpen(host, true)
			return true
		}
	}
	lianjia.GetMetrics().SetCircuitOpen(host, false)
	return false
}

// LianjiaGateMiddleware enforces kill switch, circuit breaker, daily budget, and distributed host rate limits.
type LianjiaGateMiddleware struct {
	pkg.UnimplementedMiddleware
	logger  pkg.Logger
	policy  *lianjia.PolicyConfig
	rdb     *redis.Client
	circuit *CircuitState
	limiter *rate.Limiter
	proxy   *lianjia.SessionProxy
}

func NewLianjiaGateMiddleware(policy *lianjia.PolicyConfig, circuit *CircuitState, proxy *lianjia.SessionProxy) *LianjiaGateMiddleware {
	return &LianjiaGateMiddleware{
		policy:  policy,
		circuit: circuit,
		proxy:   proxy,
	}
}

func (m *LianjiaGateMiddleware) Start(ctx context.Context, spider pkg.Spider) error {
	if err := m.UnimplementedMiddleware.Start(ctx, spider); err != nil {
		return err
	}
	if m.policy == nil {
		m.policy = lianjia.DefaultPolicyConfig()
	}
	if m.rdb == nil && spider.GetCrawler() != nil {
		m.rdb = spider.GetCrawler().GetRedis()
	}
	if m.circuit == nil {
		m.circuit = NewCircuitState(m.rdb)
	}
	if m.limiter == nil {
		interval := time.Duration(float64(time.Second) / m.policy.HostRPS)
		if interval < time.Second {
			interval = time.Second
		}
		m.limiter = rate.NewLimiter(rate.Every(interval), 1)
	}
	return nil
}

func (m *LianjiaGateMiddleware) ProcessRequest(ctx pkg.Context, req pkg.Request) error {
	if m.policy.KillSwitch {
		return errors.Join(pkg.ErrIgnoreRequest, ErrKillSwitchActive)
	}
	if !m.policy.CityEnabled {
		return errors.Join(pkg.ErrIgnoreRequest, ErrCityDisabled)
	}

	reqCtx := req.RequestContext()
	if reqCtx == nil || reqCtx.Err() != nil {
		reqCtx = context.Background()
	}

	if m.rdb != nil {
		if ks, err := m.rdb.Get(reqCtx, "lianjia:kill_switch").Result(); err == nil && (ks == "1" || ks == "true") {
			return errors.Join(pkg.ErrIgnoreRequest, ErrKillSwitchActive)
		}
		cityKey := fmt.Sprintf("lianjia:city:%s:enabled", m.policy.CityCode)
		if ce, err := m.rdb.Get(reqCtx, cityKey).Result(); err == nil && (ce == "0" || ce == "false") {
			return errors.Join(pkg.ErrIgnoreRequest, ErrCityDisabled)
		}
	}

	host := extractHost(req.GetUrl(), req.GetURL())
	if m.circuit.IsOpen(reqCtx, host) {
		m.logger.Warn("circuit open for host:", host, "url:", req.GetUrl())
		return errors.Join(pkg.ErrIgnoreRequest, ErrHostCircuitOpen)
	}

	// Enforce daily request budget atomically in Redis when available.
	if m.rdb != nil && m.policy.DailyBudget > 0 {
		budgetKey := fmt.Sprintf("lianjia:budget:%s:%s", m.policy.CityCode, time.Now().UTC().Format("2006-01-02"))
		count, err := m.rdb.Incr(reqCtx, budgetKey).Result()
		if err == nil {
			if count == 1 {
				_ = m.rdb.Expire(reqCtx, budgetKey, 26*time.Hour).Err()
			}
			if count > m.policy.DailyBudget {
				m.logger.Warn("daily budget exhausted:", count, "/", m.policy.DailyBudget)
				return errors.Join(pkg.ErrIgnoreRequest, ErrDailyBudgetUsed)
			}
		}
	}

	// Distributed per-host spacing in Redis (or local limiter fallback) with slight jitter.
	if err := m.waitHostSlot(reqCtx, host); err != nil {
		return err
	}

	traceID := TraceIDFromContext(reqCtx)
	if traceID == "" {
		traceID = uuid.NewString()
		reqCtx = context.WithValue(reqCtx, traceCtxKey, traceID)
	}
	reqCtx = context.WithValue(reqCtx, startTimeCtxKey, time.Now())
	req.WithRequestContext(reqCtx)

	if m.policy.UserAgent != "" && req.GetHeader("User-Agent") == "" {
		req.SetHeader("User-Agent", m.policy.UserAgent)
	}
	proxyCtx, cancel := context.WithTimeout(reqCtx, 8*time.Second)
	proxy, err := m.proxy.URL(proxyCtx)
	cancel()
	if err != nil {
		m.logger.Error("proxy pool lookup failed:", err)
		return errors.Join(pkg.ErrIgnoreRequest, err)
	}
	if proxy != nil {
		req.SetProxy(proxy.String())
	}
	return nil
}

func (m *LianjiaGateMiddleware) waitHostSlot(ctx context.Context, host string) error {
	intervalMs := int64(1000.0 / m.policy.HostRPS)
	if intervalMs < 1000 {
		intervalMs = 1000
	}
	jitter := time.Duration(rand.Int63n(400)) * time.Millisecond

	if m.rdb != nil && host != "" {
		lockKey := "lianjia:ratelimit:" + host
		lockDur := time.Duration(intervalMs)*time.Millisecond + jitter
		for {
			ok, err := m.rdb.SetNX(ctx, lockKey, "1", lockDur).Result()
			if err != nil {
				break // fall back to local limiter if Redis temporarily errors
			}
			if ok {
				return nil
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(300 * time.Millisecond):
			}
		}
	}

	if m.limiter != nil {
		if err := m.limiter.Wait(ctx); err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(jitter):
		}
	}
	return nil
}

func (m *LianjiaGateMiddleware) FromSpider(spider pkg.Spider) pkg.Middleware {
	if m == nil {
		return new(LianjiaGateMiddleware).FromSpider(spider)
	}
	m.UnimplementedMiddleware.FromSpider(spider)
	m.logger = spider.GetLogger()
	if spider.GetCrawler() != nil {
		m.rdb = spider.GetCrawler().GetRedis()
		if m.circuit == nil {
			m.circuit = NewCircuitState(m.rdb)
		}
	}
	return m
}

func extractHost(rawURL string, parsed *url.URL) string {
	if parsed != nil && parsed.Host != "" {
		return parsed.Host
	}
	u, err := url.Parse(rawURL)
	if err != nil {
		return ""
	}
	return u.Host
}
