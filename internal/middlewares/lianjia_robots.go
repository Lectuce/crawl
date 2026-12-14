package middlewares

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"sync"

	"github.com/lizongying/go-crawler-example/internal/lianjia"
	"github.com/lizongying/go-crawler/pkg"
	crawlerContext "github.com/lizongying/go-crawler/pkg/context"
	"github.com/lizongying/go-crawler/pkg/request"
	"github.com/temoto/robotstxt"
)

var ErrRobotsUnavailable = errors.New("robots.txt unavailable or disallowed under strict_robots policy")

// LianjiaRobotsMiddleware enforces strict robots.txt verification (fail-closed when strict_robots=true).
type LianjiaRobotsMiddleware struct {
	pkg.UnimplementedMiddleware
	spider    pkg.Spider
	logger    pkg.Logger
	policy    *lianjia.PolicyConfig
	mu        sync.RWMutex
	group     *robotstxt.Group
	loadErr   error
	loaded    bool
	rawRobots string
}

func NewLianjiaRobotsMiddleware(policy *lianjia.PolicyConfig) *LianjiaRobotsMiddleware {
	return &LianjiaRobotsMiddleware{policy: policy}
}

func (m *LianjiaRobotsMiddleware) Start(ctx context.Context, spider pkg.Spider) error {
	if err := m.UnimplementedMiddleware.Start(ctx, spider); err != nil {
		return err
	}
	if m.policy == nil {
		m.policy = lianjia.DefaultPolicyConfig()
	}
	spider.GetCrawler().GetSignal().RegisterSpiderChanged(m.onSpiderStarted)
	return nil
}

func (m *LianjiaRobotsMiddleware) onSpiderStarted(c pkg.Context) error {
	if c.GetSpider().GetName() != m.spider.Name() {
		return nil
	}
	if c.GetSpider().GetStatus() != pkg.SpiderStatusRunning {
		return nil
	}
	m.ensureLoaded()
	return nil
}

func (m *LianjiaRobotsMiddleware) ensureLoaded() {
	m.mu.RLock()
	if m.loaded {
		m.mu.RUnlock()
		return
	}
	m.mu.RUnlock()

	m.mu.Lock()
	defer m.mu.Unlock()
	if m.loaded {
		return
	}
	m.loaded = true

	host := strings.TrimRight(m.spider.GetHost(), "/")
	if host == "" {
		host = strings.TrimRight(m.policy.Host, "/")
	}
	if host == "" {
		m.loadErr = errors.New("empty spider host for robots.txt")
		return
	}

	ctx := new(crawlerContext.Context)
	robotsURL := fmt.Sprintf("%s/robots.txt", host)
	resp, err := m.spider.Request(ctx, request.NewRequest().
		SetUrl(robotsURL).
		SetSkipMiddleware(true).
		SetHeader("User-Agent", m.policy.UserAgent))
	if err != nil {
		m.loadErr = fmt.Errorf("fetch robots.txt: %w", err)
		m.logger.Error(m.loadErr)
		return
	}
	if resp == nil || resp.StatusCode() >= 400 {
		code := 0
		if resp != nil {
			code = resp.StatusCode()
		}
		m.loadErr = fmt.Errorf("robots.txt status code %d", code)
		m.logger.Error(m.loadErr)
		return
	}

	robots, err := robotstxt.FromBytes(resp.BodyBytes())
	if err != nil {
		m.loadErr = fmt.Errorf("parse robots.txt: %w", err)
		m.logger.Error(m.loadErr)
		return
	}
	m.rawRobots = resp.BodyStr()
	ua := m.policy.UserAgent
	if ua == "" {
		ua = "*"
	}
	m.group = robots.FindGroup(ua)
	m.logger.Infof("robots.txt loaded for %s (len=%d)", host, len(m.rawRobots))
}

func (m *LianjiaRobotsMiddleware) ProcessRequest(_ pkg.Context, req pkg.Request) error {
	u, err := url.Parse(req.GetUrl())
	if err != nil {
		return errors.Join(pkg.ErrNotAllowRequest, err)
	}
	if u.Path == "/robots.txt" {
		return nil
	}

	m.ensureLoaded()

	m.mu.RLock()
	group := m.group
	loadErr := m.loadErr
	m.mu.RUnlock()

	if group == nil || loadErr != nil {
		if m.policy.StrictRobots {
			m.logger.Warn("blocking request because robots.txt failed under strict_robots:", req.GetUrl(), loadErr)
			return errors.Join(pkg.ErrNotAllowRequest, ErrRobotsUnavailable)
		}
		return nil
	}

	if !group.Test(u.Path) {
		m.logger.Warn("disallowed by robots.txt:", u.Path)
		return pkg.ErrNotAllowRequest
	}
	return nil
}

func (m *LianjiaRobotsMiddleware) FromSpider(spider pkg.Spider) pkg.Middleware {
	if m == nil {
		return new(LianjiaRobotsMiddleware).FromSpider(spider)
	}
	m.UnimplementedMiddleware.FromSpider(spider)
	m.spider = spider
	m.logger = spider.GetLogger()
	return m
}
