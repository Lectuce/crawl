package lianjia

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func readRootSample(t *testing.T, name string) []byte {
	t.Helper()
	p := filepath.Join("..", "..", name)
	data, err := os.ReadFile(p)
	if err != nil {
		if os.IsNotExist(err) {
			t.Skipf("optional local HTML sample %s not present: %v", p, err)
		}
		t.Fatalf("read sample %s: %v", p, err)
	}
	return data
}

func TestClassifyPage(t *testing.T) {
	listHTML := readRootSample(t, "南宁二手房房源_南宁二手房出售_买卖_交易信息-南宁链家.html")
	detailHTML := readRootSample(t, "南宁江南区五一路业主自住精装房，保养好，买入即可入住_融晟公園大地B区二手房高楼层3室2厅二手房出售信息-南宁链家.html")

	if got := ClassifyPage(200, "https://nn.lianjia.com/ershoufang/", listHTML); got != PageNormalList {
		t.Fatalf("expected PageNormalList, got %s", got)
	}
	if got := ClassifyPage(200, "https://nn.lianjia.com/ershoufang/105123081462.html", detailHTML); got != PageNormalDetail {
		t.Fatalf("expected PageNormalDetail, got %s", got)
	}
	if got := ClassifyPage(302, "https://hip.lianjia.com/forbidden", []byte("<html></html>")); got != PageForbidden {
		t.Fatalf("expected PageForbidden, got %s", got)
	}
	if got := ClassifyPage(429, "https://nn.lianjia.com/ershoufang/", []byte("too many requests")); got != PageRateLimited {
		t.Fatalf("expected PageRateLimited, got %s", got)
	}
	if got := ClassifyPage(200, "https://nn.lianjia.com/ershoufang/", []byte("<html><body><div>empty shell</div></body></html>")); got != PageShellOrLayoutChanged {
		t.Fatalf("expected PageShellOrLayoutChanged, got %s", got)
	}
	if got := ClassifyPage(404, "https://nn.lianjia.com/ershoufang/105123081462.html", []byte("not found")); got != PageNotFound {
		t.Fatalf("expected PageNotFound, got %s", got)
	}
}

func TestParseListPageSample(t *testing.T) {
	listHTML := readRootSample(t, "南宁二手房房源_南宁二手房出售_买卖_交易信息-南宁链家.html")
	res, err := ParseListPage("https://nn.lianjia.com", listHTML, "", "")
	if err != nil {
		t.Fatalf("ParseListPage failed: %v", err)
	}
	if res.TotalCount != 34125 {
		t.Fatalf("expected TotalCount=34125, got %d", res.TotalCount)
	}
	if res.TotalPage != 100 || res.CurPage != 1 {
		t.Fatalf("expected TotalPage=100 CurPage=1, got %d/%d", res.TotalPage, res.CurPage)
	}
	if len(res.Districts) != 12 {
		t.Fatalf("expected 12 districts, got %d", len(res.Districts))
	}
	if len(res.Cards) == 0 {
		t.Fatalf("expected parsed cards > 0")
	}

	first := res.Cards[0]
	if first.HouseID != "105123081462" {
		t.Fatalf("expected first HouseID=105123081462, got %s", first.HouseID)
	}
	if first.TotalCNY != 415000 {
		t.Fatalf("expected TotalCNY=415000, got %d", first.TotalCNY)
	}
	if first.UnitCNY != 4463 {
		t.Fatalf("expected UnitCNY=4463, got %d", first.UnitCNY)
	}
	if first.CommunityID != "8734136007044623" || first.Block != "五一路" {
		t.Fatalf("unexpected community/block: %+v", first)
	}
}

func TestParseDetailPageSample(t *testing.T) {
	detailHTML := readRootSample(t, "南宁江南区五一路业主自住精装房，保养好，买入即可入住_融晟公園大地B区二手房高楼层3室2厅二手房出售信息-南宁链家.html")
	now := time.Date(2026, 12, 14, 0, 0, 0, 0, time.UTC)

	doc, err := ParseDetailPage("https://nn.lianjia.com", "https://nn.lianjia.com/ershoufang/105123081462.html", "lianjia", "nn", "v1", detailHTML, now)
	if err != nil {
		t.Fatalf("ParseDetailPage failed: %v", err)
	}
	if doc.HouseID != "105123081462" {
		t.Fatalf("expected HouseID=105123081462, got %s", doc.HouseID)
	}
	if doc.Price.TotalCNY != 415000 || doc.Price.UnitCNY != 4463 {
		t.Fatalf("unexpected price: %+v", doc.Price)
	}
	if doc.Location.District != "江南区" || doc.Location.Block != "五一路" || doc.Location.CommunityID != "8734136007044623" {
		t.Fatalf("unexpected location: %+v", doc.Location)
	}
	if doc.Attributes.AreaSqm.String() != "93" {
		t.Fatalf("expected AreaSqm=93, got %s", doc.Attributes.AreaSqm.String())
	}
	if doc.Attributes.ListingDate != "2025-12-16" || doc.Attributes.VerifyCode != "2025091803540" {
		t.Fatalf("unexpected transaction attributes: %+v", doc.Attributes)
	}
	if doc.ContentHash == "" {
		t.Fatalf("expected non-empty ContentHash")
	}
}

func TestBuildSubShards(t *testing.T) {
	policy := DefaultPolicyConfig()
	parent := CrawlShard{
		ShardKey:   "fenglingbei",
		District:   "qingxiuqu",
		Block:      "fenglingbei",
		FilterSlug: "fenglingbei",
		Depth:      1,
	}
	children := BuildSubShards("https://nn.lianjia.com", parent, policy)
	if len(children) != len(policy.PriceSegments) {
		t.Fatalf("expected %d price sub-shards, got %d", len(policy.PriceSegments), len(children))
	}
	if children[0].BaseURL != "https://nn.lianjia.com/ershoufang/fenglingbei/p1/" {
		t.Fatalf("unexpected child BaseURL: %s", children[0].BaseURL)
	}

	// Verify bisecting p2 (50-100) produces bp50ep75 and bp75ep100
	p2 := CrawlShard{
		ShardKey:   "fenglingbei/p2",
		FilterSlug: "fenglingbei/p2",
		Depth:      2,
	}
	bisected := BuildSubShards("https://nn.lianjia.com", p2, policy)
	if len(bisected) != 2 {
		t.Fatalf("expected 2 bisected shards, got %d", len(bisected))
	}
	if bisected[0].FilterSlug != "fenglingbei/bp50ep75" || bisected[1].FilterSlug != "fenglingbei/bp75ep100" {
		t.Fatalf("unexpected bisected slugs: %s, %s", bisected[0].FilterSlug, bisected[1].FilterSlug)
	}
}
