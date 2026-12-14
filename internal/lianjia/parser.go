package lianjia

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/PuerkitoBio/goquery"
	"go.mongodb.org/mongo-driver/bson/primitive"
)

var (
	reHouseIDFromURL     = regexp.MustCompile(`/ershoufang/(\d+)\.html`)
	reCommunityIDFromURL = regexp.MustCompile(`/xiaoqu/(\d+)`)
	reNumber             = regexp.MustCompile(`(\d+(?:\.\d+)?)`)
	reInt                = regexp.MustCompile(`(\d+)`)
	reBuiltYear          = regexp.MustCompile(`(19\d{2}|20\d{2})年建`)
)

// ShardLink represents a discovered geographic/filter link on a Lianjia list page.
type ShardLink struct {
	Name   string
	Slug   string
	URL    string
	Level  string // "district" or "bizcircle"
	Parent string
}

// ListCard represents one house summary extracted from a list page.
type ListCard struct {
	HouseID       string
	DetailURL     string
	Title         string
	District      string
	Block         string
	CommunityID   string
	CommunityName string
	LayoutText    string
	AreaSqm       primitive.Decimal128
	AreaText      string
	Orientation   []string
	Decoration    string
	Floor         string
	BuildingType  string
	FollowCount   int
	PublishedText string
	Tags          []string
	TotalCNY      int64
	UnitCNY       int64
}

// ListParseResult holds parsed metadata and house summaries from a single list page.
type ListParseResult struct {
	TotalCount      int
	TotalPage       int
	CurPage         int
	PageURLTemplate string
	Cards           []ListCard
	Districts       []ShardLink
	Bizcircles      []ShardLink
}

// PageDataAttr matches Lianjia's JSON payload inside div.house-lst-page-box[page-data].
type pageDataAttr struct {
	TotalPage int `json:"totalPage"`
	CurPage   int `json:"curPage"`
}

// ClassifyPage inspects HTTP status, final URL, and body to determine response handling before retry.
func ClassifyPage(statusCode int, finalURL string, body []byte) PageClassification {
	lowerURL := strings.ToLower(finalURL)
	if strings.Contains(lowerURL, "forbidden") || strings.Contains(lowerURL, "hip.lianjia.com") {
		return PageForbidden
	}
	if strings.Contains(lowerURL, "captcha") || strings.Contains(lowerURL, "verify") {
		return PageVerification
	}

	switch statusCode {
	case 403:
		return PageForbidden
	case 429:
		return PageRateLimited
	case 404, 410:
		return PageNotFound
	case 408, 500, 502, 503, 504:
		return PageTransientError
	}
	if statusCode < 200 || statusCode >= 400 {
		return PageTransientError
	}

	bodyStr := string(body)
	lowerBody := strings.ToLower(bodyStr)
	if strings.Contains(lowerBody, "hip.lianjia.com/forbidden") || strings.Contains(bodyStr, "访问异常") {
		return PageForbidden
	}
	if strings.Contains(lowerBody, "captcha") || strings.Contains(bodyStr, "人机验证") || strings.Contains(bodyStr, "滑块") {
		if !strings.Contains(bodyStr, "sellListContent") && !strings.Contains(bodyStr, "aroundInfo") {
			return PageVerification
		}
	}

	doc, err := goquery.NewDocumentFromReader(bytes.NewReader(body))
	if err != nil {
		return PageShellOrLayoutChanged
	}

	if doc.Find("ul.sellListContent").Length() > 0 {
		if doc.Find("ul.sellListContent > li").Length() == 0 {
			if doc.Find(".resultDes .total").Length() > 0 {
				return PageEmptyList
			}
			return PageShellOrLayoutChanged
		}
		return PageNormalList
	}

	if doc.Find(".m-noresult").Length() > 0 || doc.Find(".noresult").Length() > 0 {
		return PageEmptyList
	}

	if doc.Find(".aroundInfo").Length() > 0 && doc.Find("#introduction").Length() > 0 {
		return PageNormalDetail
	}

	if strings.Contains(bodyStr, "房源已下架") || strings.Contains(bodyStr, "已成交") {
		return PageNotFound
	}

	return PageShellOrLayoutChanged
}

// ParseDistrictsAndBizcircles extracts level-1 districts and level-2 bizcircles from a list page.
func ParseDistrictsAndBizcircles(baseURL string, html []byte, currentDistrict string) (districts []ShardLink, bizcircles []ShardLink, err error) {
	doc, err := goquery.NewDocumentFromReader(bytes.NewReader(html))
	if err != nil {
		return nil, nil, err
	}

	divs := doc.Find(`div[data-role="ershoufang"] > div`)
	if divs.Length() >= 1 {
		divs.Eq(0).Find("a").Each(func(_ int, s *goquery.Selection) {
			link := buildShardLink(baseURL, s, "district", "")
			if link.Slug != "" {
				districts = append(districts, link)
			}
		})
	}
	if divs.Length() >= 2 {
		divs.Eq(1).Find("a").Each(func(_ int, s *goquery.Selection) {
			link := buildShardLink(baseURL, s, "bizcircle", currentDistrict)
			if link.Slug != "" && link.Slug != currentDistrict {
				bizcircles = append(bizcircles, link)
			}
		})
	}
	return districts, bizcircles, nil
}

func buildShardLink(baseURL string, s *goquery.Selection, level, parent string) ShardLink {
	href, _ := s.Attr("href")
	name := cleanText(s.Text())
	abs := resolveURL(baseURL, href)
	slug := extractFilterSlug(abs)
	return ShardLink{
		Name:   name,
		Slug:   slug,
		URL:    abs,
		Level:  level,
		Parent: parent,
	}
}

// ParseListPage parses list metadata, pagination, district/bizcircle links, and house cards.
func ParseListPage(baseURL string, html []byte, defaultDistrict, defaultBlock string) (*ListParseResult, error) {
	doc, err := goquery.NewDocumentFromReader(bytes.NewReader(html))
	if err != nil {
		return nil, err
	}

	res := &ListParseResult{}
	totalText := cleanText(doc.Find(".resultDes .total span").First().Text())
	if totalText != "" {
		if n, convErr := strconv.Atoi(strings.ReplaceAll(totalText, ",", "")); convErr == nil {
			res.TotalCount = n
		}
	}

	pageBox := doc.Find("div.house-lst-page-box").First()
	if pageBox.Length() > 0 {
		if rawAttr, ok := pageBox.Attr("page-data"); ok {
			var pd pageDataAttr
			if jsonErr := json.Unmarshal([]byte(rawAttr), &pd); jsonErr == nil {
				res.TotalPage = pd.TotalPage
				res.CurPage = pd.CurPage
			}
		}
		if pageURL, ok := pageBox.Attr("page-url"); ok {
			res.PageURLTemplate = strings.TrimSpace(pageURL)
		}
	}

	districts, bizcircles, err := ParseDistrictsAndBizcircles(baseURL, html, defaultDistrict)
	if err == nil {
		res.Districts = districts
		res.Bizcircles = bizcircles
	}

	doc.Find("ul.sellListContent > li").Each(func(_ int, li *goquery.Selection) {
		card, ok := parseListItem(baseURL, li, defaultDistrict, defaultBlock)
		if ok {
			res.Cards = append(res.Cards, card)
		}
	})

	return res, nil
}

func parseListItem(baseURL string, li *goquery.Selection, defaultDistrict, defaultBlock string) (ListCard, bool) {
	titleLink := li.Find(".info .title a").First()
	if titleLink.Length() == 0 {
		return ListCard{}, false
	}

	href, _ := titleLink.Attr("href")
	detailURL := resolveURL(baseURL, href)
	houseID, _ := titleLink.Attr("data-housecode")
	if houseID == "" {
		houseID, _ = li.Attr("data-lj_action_housedel_id")
	}
	if houseID == "" {
		if m := reHouseIDFromURL.FindStringSubmatch(detailURL); len(m) == 2 {
			houseID = m[1]
		}
	}
	houseID = strings.TrimSpace(houseID)
	if houseID == "" {
		return ListCard{}, false
	}

	card := ListCard{
		HouseID:   houseID,
		DetailURL: detailURL,
		Title:     cleanText(titleLink.Text()),
		District:  defaultDistrict,
		Block:     defaultBlock,
	}

	pos := li.Find(".positionInfo")
	regionLink := pos.Find(`a[data-el="region"]`).First()
	if regionLink.Length() > 0 {
		card.CommunityName = cleanText(regionLink.Text())
		regionHref, _ := regionLink.Attr("href")
		if m := reCommunityIDFromURL.FindStringSubmatch(regionHref); len(m) == 2 {
			card.CommunityID = m[1]
		}
	}
	if card.CommunityID == "" {
		card.CommunityID, _ = li.Attr("data-lj_action_resblock_id")
	}
	pos.Find("a").Each(func(_ int, a *goquery.Selection) {
		if el, _ := a.Attr("data-el"); el == "region" {
			return
		}
		if b := cleanText(a.Text()); b != "" {
			card.Block = b
		}
	})

	houseInfoText := cleanText(li.Find(".address .houseInfo").Text())
	parseHouseInfoSummary(houseInfoText, &card)

	followText := cleanText(li.Find(".followInfo").Text())
	if parts := strings.Split(followText, "/"); len(parts) >= 1 {
		if m := reInt.FindStringSubmatch(parts[0]); len(m) == 2 {
			if n, err := strconv.Atoi(m[1]); err == nil {
				card.FollowCount = n
			}
		}
		if len(parts) >= 2 {
			card.PublishedText = cleanText(parts[1])
		}
	}

	seenTag := make(map[string]struct{})
	addTag := func(t string) {
		t = cleanText(t)
		if t == "" {
			return
		}
		if _, exists := seenTag[t]; !exists {
			seenTag[t] = struct{}{}
			card.Tags = append(card.Tags, t)
		}
	}
	li.Find(".info .title .tagBlock").Each(func(_ int, s *goquery.Selection) {
		addTag(s.Text())
	})
	li.Find(".info .tag span").Each(func(_ int, s *goquery.Selection) {
		addTag(s.Text())
	})

	totalText := cleanText(li.Find(".priceInfo .totalPrice span").First().Text())
	if totalCNY, err := parseWanToCNY(totalText); err == nil {
		card.TotalCNY = totalCNY
	}

	unitNode := li.Find(".priceInfo .unitPrice").First()
	if dataPrice, ok := unitNode.Attr("data-price"); ok && strings.TrimSpace(dataPrice) != "" {
		if n, err := parseYuanToCNY(dataPrice); err == nil {
			card.UnitCNY = n
		}
	}
	if card.UnitCNY == 0 {
		if n, err := parseYuanToCNY(unitNode.Find("span").First().Text()); err == nil {
			card.UnitCNY = n
		}
	}

	return card, true
}

func parseHouseInfoSummary(raw string, card *ListCard) {
	parts := strings.Split(raw, "|")
	for idx, p := range parts {
		p = cleanText(p)
		switch idx {
		case 0:
			card.LayoutText = p
		case 1:
			card.AreaText = p
			if dec, err := parseAreaDecimal128(p); err == nil {
				card.AreaSqm = dec
			}
		case 2:
			card.Orientation = splitOrientations(p)
		case 3:
			card.Decoration = p
		case 4:
			card.Floor = p
		case 5:
			card.BuildingType = p
		}
	}
}

// ParseDetailPage extracts normalized house fields from a Lianjia detail page, excluding agent PII.
func ParseDetailPage(baseURL, pageURL, source, cityCode, ruleVersion string, html []byte, observedAt time.Time) (*HouseDocument, error) {
	doc, err := goquery.NewDocumentFromReader(bytes.NewReader(html))
	if err != nil {
		return nil, err
	}

	houseID := cleanText(doc.Find(".aroundInfo .houseRecord .info").Clone().Children().Remove().End().Text())
	if houseID == "" {
		if m := reHouseIDFromURL.FindStringSubmatch(pageURL); len(m) == 2 {
			houseID = m[1]
		}
	}
	if houseID == "" {
		return nil, errors.New("missing house_id")
	}

	title := cleanText(doc.Find("h1.main").First().Text())
	if title == "" {
		title = cleanText(doc.Find(".title-wrapper .title h1").First().Text())
	}

	totalText := cleanText(doc.Find(".price-container .price .total").First().Text())
	totalCNY, err := parseWanToCNY(totalText)
	if err != nil || totalCNY <= 0 {
		return nil, fmt.Errorf("invalid total price %q: %v", totalText, err)
	}

	unitText := cleanText(doc.Find(".price-container .unitPrice .unitPriceValue").First().Clone().Children().Remove().End().Text())
	unitCNY, _ := parseYuanToCNY(unitText)

	detailURL := resolveURL(baseURL, pageURL)
	if detailURL == "" {
		detailURL = fmt.Sprintf("%s/ershoufang/%s.html", strings.TrimRight(baseURL, "/"), houseID)
	}

	loc := HouseLocation{}
	commLink := doc.Find(".aroundInfo .communityName a.info").First()
	loc.CommunityName = cleanText(commLink.Text())
	if commHref, ok := commLink.Attr("href"); ok {
		if m := reCommunityIDFromURL.FindStringSubmatch(commHref); len(m) == 2 {
			loc.CommunityID = m[1]
		}
	}
	areaLinks := doc.Find(".aroundInfo .areaName .info a")
	if areaLinks.Length() >= 1 {
		loc.District = cleanText(areaLinks.Eq(0).Text())
	}
	if areaLinks.Length() >= 2 {
		loc.Block = cleanText(areaLinks.Eq(1).Text())
	}

	attrs := HouseAttributes{
		LayoutText:   cleanText(doc.Find(".houseInfo .room .mainInfo").First().Text()),
		Floor:        cleanText(doc.Find(".houseInfo .room .subInfo").First().Text()),
		Orientation:  splitOrientations(cleanText(doc.Find(".houseInfo .type .mainInfo").First().Text())),
		AreaText:     cleanText(doc.Find(".houseInfo .area .mainInfo").First().Text()),
		BuildingType: cleanText(doc.Find(".houseInfo .area .subInfo").First().Text()),
	}

	if sub := cleanText(doc.Find(".houseInfo .type .subInfo").First().Text()); sub != "" {
		if parts := strings.Split(sub, "/"); len(parts) == 2 {
			attrs.Decoration = cleanText(parts[1])
		}
	}
	if m := reBuiltYear.FindStringSubmatch(attrs.BuildingType); len(m) == 2 {
		if y, yErr := strconv.Atoi(m[1]); yErr == nil {
			attrs.BuiltYear = y
		}
	}

	// Parse base & transaction key-value pairs cleanly without nested tooltip text.
	doc.Find("#introduction .base .content li, #introduction .transaction .content li").Each(func(_ int, li *goquery.Selection) {
		label := cleanText(li.Find(".label").First().Text())
		clone := li.Clone()
		clone.Find(".label, .icon-box, .jubao").Remove()
		val := cleanText(clone.Text())
		if val == "暂无数据" {
			val = ""
		}
		switch label {
		case "房屋户型":
			if val != "" {
				attrs.LayoutText = val
			}
		case "所在楼层":
			if val != "" {
				attrs.Floor = val
			}
		case "建筑面积":
			if val != "" {
				attrs.AreaText = val
			}
		case "建筑类型":
			if val != "" {
				attrs.BuildingType = val
			}
		case "房屋朝向":
			if val != "" {
				attrs.Orientation = splitOrientations(val)
			}
		case "装修情况":
			if val != "" {
				attrs.Decoration = val
			}
		case "挂牌时间":
			attrs.ListingDate = val
		case "交易权属":
			attrs.Ownership = val
		case "房屋用途":
			attrs.Purpose = val
		case "房源核验码":
			attrs.VerifyCode = val
		}
	})

	areaDec, err := parseAreaDecimal128(attrs.AreaText)
	if err != nil {
		return nil, fmt.Errorf("invalid area %q: %w", attrs.AreaText, err)
	}
	attrs.AreaSqm = areaDec

	seenTag := make(map[string]struct{})
	doc.Find(".introContent.showbasemore .tags a, .introContent.showbasemore .tags span.tag").Each(func(_ int, s *goquery.Selection) {
		t := cleanText(s.Text())
		if t == "" {
			return
		}
		if _, ok := seenTag[t]; !ok {
			seenTag[t] = struct{}{}
			attrs.Tags = append(attrs.Tags, t)
		}
	})

	if fav := cleanText(doc.Find("#favCount").First().Text()); fav != "" {
		if n, convErr := strconv.Atoi(fav); convErr == nil {
			attrs.FollowCount = n
		}
	}

	if title == "" {
		title = fmt.Sprintf("%s %s %s", loc.CommunityName, attrs.LayoutText, attrs.AreaText)
	}

	out := &HouseDocument{
		Source:    source,
		CityCode:  cityCode,
		HouseID:   houseID,
		DetailURL: detailURL,
		Title:     strings.TrimSpace(title),
		Location:  loc,
		Attributes: attrs,
		Price: HousePrice{
			TotalCNY: totalCNY,
			UnitCNY:  unitCNY,
		},
		Status:        HouseStatusActive,
		ObservedAt:    observedAt,
		LastSeenAt:    observedAt,
		RuleVersion:   ruleVersion,
		SchemaVersion: 1,
		HasFullDetail: true,
	}
	out.ContentHash = out.ComputeContentHash()
	return out, nil
}

// BuildHouseFromCard converts a list summary card into a partial HouseDocument.
func BuildHouseFromCard(source, cityCode, ruleVersion string, card ListCard, observedAt time.Time) *HouseDocument {
	doc := &HouseDocument{
		Source:    source,
		CityCode:  cityCode,
		HouseID:   card.HouseID,
		DetailURL: card.DetailURL,
		Title:     card.Title,
		Location: HouseLocation{
			District:      card.District,
			Block:         card.Block,
			CommunityID:   card.CommunityID,
			CommunityName: card.CommunityName,
		},
		Attributes: HouseAttributes{
			LayoutText:    card.LayoutText,
			AreaSqm:       card.AreaSqm,
			AreaText:      card.AreaText,
			Orientation:   card.Orientation,
			Decoration:    card.Decoration,
			Floor:         card.Floor,
			BuildingType:  card.BuildingType,
			Tags:          card.Tags,
			FollowCount:   card.FollowCount,
			PublishedText: card.PublishedText,
		},
		Price: HousePrice{
			TotalCNY: card.TotalCNY,
			UnitCNY:  card.UnitCNY,
		},
		Status:        HouseStatusActive,
		ObservedAt:    observedAt,
		LastSeenAt:    observedAt,
		RuleVersion:   ruleVersion,
		SchemaVersion: 1,
		HasFullDetail: false,
	}
	doc.ContentHash = doc.ComputeContentHash()
	return doc
}

// BuildSubShards generates child shards only when a shard hits the pagination limit.
// Order: bizcircle -> predefined price segments (p1..p11) -> custom price split (bp..ep) -> area segments (a1..a7).
func BuildSubShards(host string, parent CrawlShard, policy *PolicyConfig) []CrawlShard {
	baseHost := strings.TrimRight(host, "/")
	var children []CrawlShard

	// Case 1: parent has no price filter yet -> split by predefined price segments p1..p11.
	if !containsPriceFilter(parent.FilterSlug) {
		for _, p := range policy.PriceSegments {
			slug := joinFilterSlug(parent.FilterSlug, p)
			children = append(children, CrawlShard{
				RunID:      parent.RunID,
				ShardKey:   slug,
				ParentKey:  parent.ShardKey,
				District:   parent.District,
				Block:      parent.Block,
				FilterSlug: slug,
				BaseURL:    fmt.Sprintf("%s/ershoufang/%s/", baseHost, slug),
				Depth:      parent.Depth + 1,
				Status:     ShardStatusPending,
			})
		}
		return children
	}

	// Case 2: parent uses predefined price filter p1..p10 -> bisect numeric price range using bp{min}ep{max}.
	if minP, maxP, ok := priceRangeFromSlug(parent.FilterSlug); ok && maxP-minP >= 20 {
		mid := (minP + maxP) / 2
		ranges := [][2]int{{minP, mid}, {mid, maxP}}
		baseWithoutPrice := stripPriceTokens(parent.FilterSlug)
		for _, r := range ranges {
			token := fmt.Sprintf("bp%dep%d", r[0], r[1])
			slug := joinFilterSlug(baseWithoutPrice, token)
			children = append(children, CrawlShard{
				RunID:      parent.RunID,
				ShardKey:   slug,
				ParentKey:  parent.ShardKey,
				District:   parent.District,
				Block:      parent.Block,
				FilterSlug: slug,
				BaseURL:    fmt.Sprintf("%s/ershoufang/%s/", baseHost, slug),
				Depth:      parent.Depth + 1,
				Status:     ShardStatusPending,
			})
		}
		return children
	}

	// Case 3: fallback to area segments a1..a7 if price is already narrow or open-ended.
	if !containsAreaFilter(parent.FilterSlug) {
		for _, a := range policy.AreaSegments {
			slug := joinFilterSlug(parent.FilterSlug, a)
			children = append(children, CrawlShard{
				RunID:      parent.RunID,
				ShardKey:   slug,
				ParentKey:  parent.ShardKey,
				District:   parent.District,
				Block:      parent.Block,
				FilterSlug: slug,
				BaseURL:    fmt.Sprintf("%s/ershoufang/%s/", baseHost, slug),
				Depth:      parent.Depth + 1,
				Status:     ShardStatusPending,
			})
		}
	}
	return children
}

// BuildPageURL builds a paginated Lianjia URL such as https://nn.lianjia.com/ershoufang/qingxiuqu/pg2/.
func BuildPageURL(shardBaseURL string, page int) string {
	u := strings.TrimRight(shardBaseURL, "/")
	if page <= 1 {
		return u + "/"
	}
	return fmt.Sprintf("%s/pg%d/", u, page)
}

func extractFilterSlug(rawURL string) string {
	u, err := url.Parse(rawURL)
	if err != nil {
		return ""
	}
	p := strings.Trim(u.Path, "/")
	p = strings.TrimPrefix(p, "ershoufang")
	return strings.Trim(p, "/")
}

func joinFilterSlug(baseSlug, extraToken string) string {
	baseSlug = strings.Trim(baseSlug, "/")
	extraToken = strings.Trim(extraToken, "/")
	if baseSlug == "" {
		return extraToken
	}
	// Lianjia combines district/bizcircle path with filter tokens concatenated or slash-separated;
	// e.g. /ershoufang/qingxiuqu/p1/ or /ershoufang/qingxiuqu/p1a2/
	parts := strings.Split(baseSlug, "/")
	if len(parts) == 1 {
		// Check if first segment is already a filter-only token or a geo slug
		if isFilterToken(parts[0]) {
			return parts[0] + extraToken
		}
		return parts[0] + "/" + extraToken
	}
	return parts[0] + "/" + strings.Join(parts[1:], "") + extraToken
}

func isFilterToken(seg string) bool {
	return regexp.MustCompile(`^(p\d+|bp\d+ep\d+|a\d+|l\d+|f\d+|lc\d+)+$`).MatchString(seg)
}

func containsPriceFilter(slug string) bool {
	return regexp.MustCompile(`(?:^|/)(?:p\d+|bp\d+ep\d+)`).MatchString(slug)
}

func containsAreaFilter(slug string) bool {
	return regexp.MustCompile(`a\d+`).MatchString(slug)
}

func stripPriceTokens(slug string) string {
	re := regexp.MustCompile(`(bp\d+ep\d+|p\d+)`)
	parts := strings.Split(slug, "/")
	var kept []string
	for _, p := range parts {
		cleaned := re.ReplaceAllString(p, "")
		if cleaned != "" {
			kept = append(kept, cleaned)
		}
	}
	return strings.Join(kept, "/")
}

func priceRangeFromSlug(slug string) (int, int, bool) {
	if m := regexp.MustCompile(`bp(\d+)ep(\d+)`).FindStringSubmatch(slug); len(m) == 3 {
		lo, _ := strconv.Atoi(m[1])
		hi, _ := strconv.Atoi(m[2])
		return lo, hi, true
	}
	predefined := map[string][2]int{
		"p1":  {0, 50},
		"p2":  {50, 100},
		"p3":  {100, 150},
		"p4":  {150, 200},
		"p5":  {200, 250},
		"p6":  {250, 300},
		"p7":  {300, 350},
		"p8":  {350, 400},
		"p9":  {400, 450},
		"p10": {450, 500},
	}
	for k, r := range predefined {
		if regexp.MustCompile(`(?:^|/)` + k + `(?:$|[^0-9])`).MatchString(slug) {
			return r[0], r[1], true
		}
	}
	return 0, 0, false
}

func parseWanToCNY(text string) (int64, error) {
	m := reNumber.FindStringSubmatch(strings.ReplaceAll(text, ",", ""))
	if len(m) != 2 {
		return 0, fmt.Errorf("no number in %q", text)
	}
	r, ok := new(big.Rat).SetString(m[1])
	if !ok {
		return 0, fmt.Errorf("invalid decimal %q", m[1])
	}
	r.Mul(r, big.NewRat(10000, 1))
	f, _ := r.Float64()
	return int64(f + 0.5), nil
}

func parseYuanToCNY(text string) (int64, error) {
	m := reInt.FindStringSubmatch(strings.ReplaceAll(text, ",", ""))
	if len(m) != 2 {
		return 0, fmt.Errorf("no integer in %q", text)
	}
	return strconv.ParseInt(m[1], 10, 64)
}

func parseAreaDecimal128(text string) (primitive.Decimal128, error) {
	m := reNumber.FindStringSubmatch(strings.ReplaceAll(text, ",", ""))
	if len(m) != 2 {
		return primitive.Decimal128{}, fmt.Errorf("no area number in %q", text)
	}
	return primitive.ParseDecimal128(m[1])
}

func splitOrientations(raw string) []string {
	fields := strings.Fields(cleanText(raw))
	var out []string
	for _, f := range fields {
		if f != "" && f != "暂无数据" {
			out = append(out, f)
		}
	}
	return out
}

func resolveURL(baseURL, href string) string {
	href = strings.TrimSpace(href)
	if href == "" {
		return ""
	}
	u, err := url.Parse(href)
	if err != nil {
		return href
	}
	if u.IsAbs() {
		return u.String()
	}
	base, err := url.Parse(baseURL)
	if err != nil {
		return href
	}
	return base.ResolveReference(u).String()
}

func cleanText(s string) string {
	s = strings.ReplaceAll(s, "\u00a0", " ")
	return strings.Join(strings.Fields(strings.TrimSpace(s)), " ")
}
