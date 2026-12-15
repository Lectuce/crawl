package lianjia

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
)

// Each randomize entry gives its group one chance in the first draw.
func loadWeightedUserAgents(path string) ([][]string, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var pool struct {
		Browsers  map[string][]string `json:"browsers"`
		Randomize map[string]string   `json:"randomize"`
	}
	if err := json.Unmarshal(data, &pool); err != nil {
		return nil, err
	}
	if len(pool.Randomize) == 0 {
		return nil, errors.New("randomize has no entries")
	}
	for browser, group := range pool.Browsers {
		for i, ua := range group {
			if strings.TrimSpace(ua) == "" || strings.ContainsFunc(ua, func(r rune) bool { return r < ' ' || r == 127 }) {
				return nil, fmt.Errorf("invalid UA at browsers[%q][%d]", browser, i)
			}
		}
	}
	groups := make([][]string, 0, len(pool.Randomize))
	for key, browser := range pool.Randomize {
		group := pool.Browsers[browser]
		if len(group) == 0 {
			return nil, fmt.Errorf("randomize[%q] references missing or empty group %q", key, browser)
		}
		groups = append(groups, group)
	}
	return groups, nil
}
