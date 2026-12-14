package lianjia_spider

import "github.com/lizongying/go-crawler-example/internal/lianjia"

// ExtraDiscover carries context for the city entry / district discovery request.
type ExtraDiscover struct {
	RunID        string `json:"run_id"`
	Level        string `json:"level"` // "city" or "district"
	DistrictSlug string `json:"district_slug,omitempty"`
	DistrictName string `json:"district_name,omitempty"`
}

// ExtraList carries shard and page coordinates through list pagination callbacks.
type ExtraList struct {
	RunID      string             `json:"run_id"`
	Shard      lianjia.CrawlShard `json:"shard"`
	Page       int                `json:"page"`
}

// ExtraDetail carries context for an individual house detail request.
type ExtraDetail struct {
	RunID    string `json:"run_id"`
	ShardKey string `json:"shard_key"`
	HouseID  string `json:"house_id"`
	District string `json:"district,omitempty"`
	Block    string `json:"block,omitempty"`
}
