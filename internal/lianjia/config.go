package lianjia

import (
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// PolicyConfig defines runtime governance, throttling, and parsing options for the Lianjia spider.
type PolicyConfig struct {
	Source           string        `yaml:"source"`
	CityCode         string        `yaml:"city_code"`
	Host             string        `yaml:"host"`
	EntryPath        string        `yaml:"entry_path"`
	UserAgent        string        `yaml:"user_agent"`
	UserAgents       []string      `yaml:"user_agents"`
	UserAgentsFile   string        `yaml:"user_agents_file"`
	ProxyPoolURL     string        `yaml:"proxy_pool_url"`
	RuleVersion      string        `yaml:"rule_version"`
	MaxPagesPerShard int           `yaml:"max_pages_per_shard"`
	DetailTTL        time.Duration `yaml:"detail_ttl"`
	HostRPS          float64       `yaml:"host_rps"`
	DailyBudget      int64         `yaml:"daily_budget"`
	CircuitCooldown  time.Duration `yaml:"circuit_cooldown"`
	RetryMaxTimes    uint8         `yaml:"retry_max_times"`
	EnableRobots     bool          `yaml:"enable_robots"`
	StrictRobots     bool          `yaml:"strict_robots"`
	KillSwitch       bool          `yaml:"kill_switch"`
	CityEnabled      bool          `yaml:"city_enabled"`
	MetricsAddr      string        `yaml:"metrics_addr"`
	RawTTL           time.Duration `yaml:"raw_ttl"`
	PriceSegments    []string      `yaml:"price_segments"`
	AreaSegments     []string      `yaml:"area_segments"`
}

// DefaultPolicyConfig returns conservative production defaults for Nanning (nn.lianjia.com).
func DefaultPolicyConfig() *PolicyConfig {
	return &PolicyConfig{
		Source:           "lianjia",
		CityCode:         "nn",
		Host:             "https://nn.lianjia.com",
		EntryPath:        "/ershoufang/",
		UserAgent:        "LianjiaHouseResearchBot/1.0 (+https://nn.lianjia.com; low-rate)",
		RuleVersion:      "v1",
		MaxPagesPerShard: 100,
		DetailTTL:        7 * 24 * time.Hour,
		HostRPS:          0.25, // 1 request every 4 seconds per host globally
		DailyBudget:      8000,
		CircuitCooldown:  30 * time.Minute,
		RetryMaxTimes:    2,
		StrictRobots:     true,
		KillSwitch:       false,
		CityEnabled:      true,
		MetricsAddr:      ":9108",
		RawTTL:           30 * 24 * time.Hour,
		PriceSegments: []string{
			"p1", "p2", "p3", "p4", "p5", "p6", "p7", "p8", "p9", "p10", "p11",
		},
		AreaSegments: []string{
			"a1", "a2", "a3", "a4", "a5", "a6", "a7",
		},
	}
}

// LoadPolicyConfig reads PolicyConfig from path if present, falling back to defaults.
func LoadPolicyConfig(path string) (*PolicyConfig, error) {
	cfg := DefaultPolicyConfig()
	if path == "" {
		path = os.Getenv("LIANJIA_POLICY_FILE")
	}
	if path == "" {
		if _, err := os.Stat("configs/lianjia_policy.yml"); err == nil {
			path = "configs/lianjia_policy.yml"
		}
	}
	if path == "" {
		return cfg, nil
	}
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return cfg, nil
		}
		return nil, err
	}
	if err := yaml.Unmarshal(data, cfg); err != nil {
		return nil, err
	}
	if cfg.UserAgentsFile != "" {
		file := cfg.UserAgentsFile
		if !filepath.IsAbs(file) {
			file = filepath.Join(filepath.Dir(path), file)
		}
		groups, err := loadWeightedUserAgents(file)
		if err != nil {
			return nil, fmt.Errorf("user_agents_file %q: %w", file, err)
		}
		group := groups[rand.Intn(len(groups))]
		cfg.UserAgent = strings.TrimSpace(cfg.UserAgent + " " + group[rand.Intn(len(group))])
	} else if len(cfg.UserAgents) > 0 {
		for i, ua := range cfg.UserAgents {
			if strings.TrimSpace(ua) == "" || strings.ContainsAny(ua, "\r\n") {
				return nil, fmt.Errorf("invalid user_agents entry at index %d", i)
			}
		}
		cfg.UserAgent = cfg.UserAgents[rand.Intn(len(cfg.UserAgents))]
	}
	if cfg.MaxPagesPerShard <= 0 {
		cfg.MaxPagesPerShard = 100
	}
	if cfg.HostRPS <= 0 {
		cfg.HostRPS = 0.25
	}
	if cfg.CircuitCooldown <= 0 {
		cfg.CircuitCooldown = 30 * time.Minute
	}
	if cfg.DetailTTL <= 0 {
		cfg.DetailTTL = 7 * 24 * time.Hour
	}
	if cfg.RawTTL <= 0 {
		cfg.RawTTL = 30 * 24 * time.Hour
	}
	return cfg, nil
}
