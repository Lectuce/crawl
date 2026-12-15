package lianjia

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestWeightedUserAgentFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "agents.json")
	const pool = `{"browsers":{"a":["a1","a2"],"b":["b1"]},"randomize":{"1":"a","3":"b","9":"b"}}`
	if err := os.WriteFile(path, []byte(pool), 0600); err != nil {
		t.Fatal(err)
	}
	groups, err := loadWeightedUserAgents(path)
	if err != nil {
		t.Fatal(err)
	}
	counts := make(map[string]int)
	for _, group := range groups {
		counts[strings.Join(group, ",")]++
	}
	if len(groups) != 3 || counts["a1,a2"] != 1 || counts["b1"] != 2 {
		t.Fatalf("unexpected weighted groups: %v", counts)
	}

	policyPath := filepath.Join(dir, "policy.yml")
	const policy = "user_agent: test-bot\nuser_agents: [inline]\nuser_agents_file: agents.json\n"
	if err := os.WriteFile(policyPath, []byte(policy), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("LIANJIA_POLICY_FILE", policyPath)
	cfg, err := LoadPolicyConfig("")
	if err != nil {
		t.Fatal(err)
	}
	switch cfg.UserAgent {
	case "test-bot a1", "test-bot a2", "test-bot b1":
	default:
		t.Fatalf("unexpected UA: %q", cfg.UserAgent)
	}
}

func TestInvalidUserAgentFile(t *testing.T) {
	dir := t.TempDir()
	policyPath := filepath.Join(dir, "policy.yml")
	if err := os.WriteFile(policyPath, []byte("user_agents_file: agents.json"), 0600); err != nil {
		t.Fatal(err)
	}
	for _, contents := range []string{
		"", // file absent
		"{",
		`{"randomize":{}}`,
		`{"randomize":{"0":"a"}}`,
		`{"randomize":{"0":"a"},"browsers":{"a":[]}}`,
		`{"randomize":{"0":"a"},"browsers":{"a":["good","bad\nheader"]}}`,
	} {
		if contents != "" {
			if err := os.WriteFile(filepath.Join(dir, "agents.json"), []byte(contents), 0600); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := LoadPolicyConfig(policyPath); err == nil || !strings.Contains(err.Error(), "agents.json") {
			t.Errorf("expected file error for %q, got %v", contents, err)
		}
	}
}

func TestBundledLianjiaUserAgent(t *testing.T) {
	cfg, err := LoadPolicyConfig(filepath.Join("..", "..", "configs", "lianjia_policy.yml"))
	if err != nil {
		t.Fatal(err)
	}
	prefix := DefaultPolicyConfig().UserAgent + " "
	if !strings.HasPrefix(cfg.UserAgent, prefix) || len(cfg.UserAgent) <= len(prefix) {
		t.Fatalf("missing browser UA in %q", cfg.UserAgent)
	}
}
