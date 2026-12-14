package lianjia

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sort"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/bson/primitive"
)

// HouseStatus represents the listing lifecycle state derived from complete crawl runs.
type HouseStatus string

const (
	HouseStatusActive           HouseStatus = "active"
	HouseStatusSuspectedOffline HouseStatus = "suspected_offline"
	HouseStatusOffline          HouseStatus = "offline"
	HouseStatusUnknown          HouseStatus = "unknown"
)

// RunStatus represents the completeness state of a crawl run.
type RunStatus string

const (
	RunStatusPlanning RunStatus = "planning"
	RunStatusRunning  RunStatus = "running"
	RunStatusComplete RunStatus = "complete"
	RunStatusPartial  RunStatus = "partial"
	RunStatusAborted  RunStatus = "aborted"
)

// ShardStatus represents the execution state of an individual list shard.
type ShardStatus string

const (
	ShardStatusPending ShardStatus = "pending"
	ShardStatusRunning ShardStatus = "running"
	ShardStatusDone    ShardStatus = "done"
	ShardStatusSplit   ShardStatus = "split"
	ShardStatusFailed  ShardStatus = "failed"
)

// PageClassification categorizes HTTP responses before retry or parsing.
type PageClassification string

const (
	PageNormalList           PageClassification = "normal_list"
	PageNormalDetail         PageClassification = "normal_detail"
	PageEmptyList            PageClassification = "empty_list"
	PageForbidden            PageClassification = "forbidden"
	PageRateLimited          PageClassification = "rate_limited"
	PageVerification         PageClassification = "verification"
	PageNotFound             PageClassification = "not_found"
	PageTransientError       PageClassification = "transient_error"
	PageShellOrLayoutChanged PageClassification = "shell_or_layout_changed"
)

// CrawlRun tracks the completeness of one city-wide scan.
type CrawlRun struct {
	ID              primitive.ObjectID `bson:"_id,omitempty"`
	Source          string             `bson:"source"`
	CityCode        string             `bson:"city_code"`
	StartedAt       time.Time          `bson:"started_at"`
	FinishedAt      *time.Time         `bson:"finished_at,omitempty"`
	PlannedShards   int                `bson:"planned_shards"`
	CompletedShards int                `bson:"completed_shards"`
	FailedShards    int                `bson:"failed_shards"`
	DiscoveredCount int64              `bson:"discovered_count"`
	Status          RunStatus          `bson:"status"`
	RuleVersion     string             `bson:"rule_version"`
}

// CrawlShard tracks one filter slice (district/bizcircle/price/area) within a CrawlRun.
type CrawlShard struct {
	ID           primitive.ObjectID `bson:"_id,omitempty"`
	RunID        primitive.ObjectID `bson:"run_id"`
	ShardKey     string             `bson:"shard_key"`
	ParentKey    string             `bson:"parent_key,omitempty"`
	District     string             `bson:"district,omitempty"`
	Block        string             `bson:"block,omitempty"`
	FilterSlug   string             `bson:"filter_slug"`
	BaseURL      string             `bson:"base_url"`
	Depth        int                `bson:"depth"`
	TotalCount   int                `bson:"total_count"`
	TotalPages   int                `bson:"total_pages"`
	DonePages    int                `bson:"done_pages"`
	Status       ShardStatus        `bson:"status"`
	LastError    string             `bson:"last_error,omitempty"`
	UpdatedAt    time.Time          `bson:"updated_at"`
}

// HouseLocation holds normalized geographic and community identifiers.
type HouseLocation struct {
	District      string `bson:"district" json:"district"`
	Block         string `bson:"block" json:"block"`
	CommunityID   string `bson:"community_id" json:"community_id"`
	CommunityName string `bson:"community_name" json:"community_name"`
}

// HouseAttributes holds normalized structural attributes (strictly excluding agent PII).
type HouseAttributes struct {
	LayoutText    string               `bson:"layout_text" json:"layout_text"`
	AreaSqm       primitive.Decimal128 `bson:"area_sqm" json:"area_sqm"`
	AreaText      string               `bson:"area_text" json:"area_text"`
	Orientation   []string             `bson:"orientation" json:"orientation"`
	Decoration    string               `bson:"decoration" json:"decoration"`
	Floor         string               `bson:"floor" json:"floor"`
	BuildingType  string               `bson:"building_type" json:"building_type"`
	BuiltYear     int                  `bson:"built_year,omitempty" json:"built_year,omitempty"`
	ListingDate   string               `bson:"listing_date,omitempty" json:"listing_date,omitempty"`
	Ownership     string               `bson:"ownership,omitempty" json:"ownership,omitempty"`
	Purpose       string               `bson:"purpose,omitempty" json:"purpose,omitempty"`
	VerifyCode    string               `bson:"verify_code,omitempty" json:"verify_code,omitempty"`
	Tags          []string             `bson:"tags" json:"tags"`
	FollowCount   int                  `bson:"follow_count" json:"follow_count"`
	PublishedText string               `bson:"published_text,omitempty" json:"published_text,omitempty"`
}

// HousePrice stores prices in integer CNY (yuan) to avoid floating-point rounding issues.
type HousePrice struct {
	TotalCNY int64 `bson:"total_cny" json:"total_cny"`
	UnitCNY  int64 `bson:"unit_cny" json:"unit_cny"`
}

// HouseDocument represents the current materialized state in the `houses` collection.
type HouseDocument struct {
	ID                  primitive.ObjectID `bson:"_id,omitempty"`
	Source              string             `bson:"source"`
	CityCode            string             `bson:"city_code"`
	HouseID             string             `bson:"house_id"`
	DetailURL           string             `bson:"detail_url"`
	Title               string             `bson:"title"`
	Location            HouseLocation      `bson:"location"`
	Attributes          HouseAttributes    `bson:"attributes"`
	Price               HousePrice         `bson:"price"`
	Status              HouseStatus        `bson:"status"`
	FirstSeenAt         time.Time          `bson:"first_seen_at"`
	LastSeenAt          time.Time          `bson:"last_seen_at"`
	ObservedAt          time.Time          `bson:"observed_at"`
	DetailRefreshedAt   *time.Time         `bson:"detail_refreshed_at,omitempty"`
	LastCompleteRunID   primitive.ObjectID `bson:"last_complete_run_id,omitempty"`
	MissingCompleteRuns int                `bson:"missing_complete_runs"`
	ContentHash         string             `bson:"content_hash"`
	RawObjectKey        string             `bson:"raw_object_key"`
	RuleVersion         string             `bson:"rule_version"`
	SchemaVersion       int                `bson:"schema_version"`
	HasFullDetail       bool               `bson:"has_full_detail"`
}

// HouseSnapshot records historical state transitions whenever business fields change.
type HouseSnapshot struct {
	ID                  primitive.ObjectID `bson:"_id,omitempty"`
	EventID             string             `bson:"event_id"`
	Source              string             `bson:"source"`
	CityCode            string             `bson:"city_code"`
	HouseID             string             `bson:"house_id"`
	RunID               primitive.ObjectID `bson:"run_id"`
	ObservedAt          time.Time          `bson:"observed_at"`
	Price               HousePrice         `bson:"price"`
	Status              HouseStatus        `bson:"status"`
	PreviousContentHash string             `bson:"previous_content_hash,omitempty"`
	ContentHash         string             `bson:"content_hash"`
	RawObjectKey        string             `bson:"raw_object_key"`
	RuleVersion         string             `bson:"rule_version"`
	SchemaVersion       int                `bson:"schema_version"`
}

// OutboxEvent implements transactional outbox for optional downstream consumers.
type OutboxEvent struct {
	ID        primitive.ObjectID `bson:"_id,omitempty"`
	EventID   string             `bson:"event_id"`
	EventType string             `bson:"event_type"`
	CityCode  string             `bson:"city_code"`
	HouseID   string             `bson:"house_id"`
	RunID     primitive.ObjectID `bson:"run_id"`
	Payload   map[string]any     `bson:"payload"`
	Status    string             `bson:"status"`
	CreatedAt time.Time          `bson:"created_at"`
}

// ParseErrorRecord stores failed or anomalous samples for offline replay.
type ParseErrorRecord struct {
	ID           primitive.ObjectID `bson:"_id,omitempty"`
	TraceID      string             `bson:"trace_id"`
	RunID        primitive.ObjectID `bson:"run_id,omitempty"`
	CityCode     string             `bson:"city_code"`
	PageType     string             `bson:"page_type"`
	URL          string             `bson:"url"`
	HouseID      string             `bson:"house_id,omitempty"`
	RuleVersion  string             `bson:"rule_version"`
	Reason       string             `bson:"reason"`
	RawObjectKey string             `bson:"raw_object_key"`
	Resolved     bool               `bson:"resolved"`
	CreatedAt    time.Time          `bson:"created_at"`
	ExpiresAt    time.Time          `bson:"expires_at"`
}

// ComputeContentHash returns a deterministic SHA-256 hash over canonical business fields.
func (h *HouseDocument) ComputeContentHash() string {
	orient := append([]string(nil), h.Attributes.Orientation...)
	sort.Strings(orient)
	tags := append([]string(nil), h.Attributes.Tags...)
	sort.Strings(tags)

	canonical := strings.Join([]string{
		h.Source,
		h.CityCode,
		h.HouseID,
		strings.TrimSpace(h.Title),
		strings.TrimSpace(h.Location.District),
		strings.TrimSpace(h.Location.Block),
		strings.TrimSpace(h.Location.CommunityID),
		strings.TrimSpace(h.Location.CommunityName),
		strings.TrimSpace(h.Attributes.LayoutText),
		h.Attributes.AreaSqm.String(),
		strings.Join(orient, ","),
		strings.TrimSpace(h.Attributes.Decoration),
		strings.TrimSpace(h.Attributes.Floor),
		strings.TrimSpace(h.Attributes.BuildingType),
		fmt.Sprintf("%d", h.Attributes.BuiltYear),
		strings.TrimSpace(h.Attributes.ListingDate),
		strings.TrimSpace(h.Attributes.Ownership),
		strings.TrimSpace(h.Attributes.Purpose),
		strings.TrimSpace(h.Attributes.VerifyCode),
		strings.Join(tags, ","),
		fmt.Sprintf("%d", h.Price.TotalCNY),
		fmt.Sprintf("%d", h.Price.UnitCNY),
		string(h.Status),
	}, "|")

	sum := sha256.Sum256([]byte(canonical))
	return "sha256:" + hex.EncodeToString(sum[:])
}

// ComputeEventID builds a deterministic idempotency key for house_snapshots and outbox_events.
func ComputeEventID(source, cityCode, houseID string, runID primitive.ObjectID, contentHash string) string {
	raw := fmt.Sprintf("%s|%s|%s|%s|%s", source, cityCode, houseID, runID.Hex(), contentHash)
	sum := sha256.Sum256([]byte(raw))
	return hex.EncodeToString(sum[:])
}
