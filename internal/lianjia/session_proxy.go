package lianjia

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

// SessionProxy shares one relay across the spider's page and robots requests.
type SessionProxy struct {
	endpoint string
	mu       sync.Mutex
	relay    *url.URL
}

func NewSessionProxy(endpoint string) *SessionProxy {
	return &SessionProxy{endpoint: endpoint}
}

func (p *SessionProxy) URL(ctx context.Context) (*url.URL, error) {
	if p == nil || p.endpoint == "" {
		return nil, nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.relay != nil {
		return p.relay, nil
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, p.endpoint, nil)
	if err != nil {
		return nil, fmt.Errorf("build proxy pool request: %w", err)
	}
	client := &http.Client{Timeout: 5 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("fetch from proxy pool: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("proxy pool returned HTTP %d", resp.StatusCode)
	}
	const maxSize = 64 << 10
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxSize+1))
	if err != nil {
		return nil, fmt.Errorf("read proxy pool response: %w", err)
	}
	if len(body) > maxSize {
		return nil, errors.New("proxy pool response too large")
	}
	var result struct {
		Proxy string `json:"proxy"`
	}
	if err := json.Unmarshal(body, &result); err != nil {
		return nil, fmt.Errorf("decode proxy pool response: %w", err)
	}
	addr := strings.TrimSpace(result.Proxy)
	if !strings.Contains(addr, "://") {
		addr = "http://" + addr
	}
	u, err := url.Parse(addr)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" || u.User != nil || u.Path != "" || u.RawQuery != "" || u.Fragment != "" {
		return nil, errors.New("proxy pool returned an invalid HTTP proxy address")
	}
	port, err := strconv.ParseUint(u.Port(), 10, 16)
	if err != nil || port == 0 {
		return nil, errors.New("proxy pool returned a missing or invalid proxy port")
	}
	p.relay = u
	return u, nil
}

// Invalidate clears the cached relay if it matches bad (or unconditionally when bad is nil)
// so the next URL call fetches a fresh proxy from the pool.
func (p *SessionProxy) Invalidate(bad *url.URL) {
	if p == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.relay == nil {
		return
	}
	if bad == nil || p.relay.String() == bad.String() {
		p.relay = nil
	}
}
