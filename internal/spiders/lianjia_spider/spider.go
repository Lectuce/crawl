package lianjia_spider

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	customItems "github.com/lizongying/go-crawler-example/internal/items"
	"github.com/lizongying/go-crawler-example/internal/lianjia"
	customMw "github.com/lizongying/go-crawler-example/internal/middlewares"
	customPl "github.com/lizongying/go-crawler-example/internal/pipelines"
	"github.com/lizongying/go-crawler/pkg"
	crawlerContext "github.com/lizongying/go-crawler/pkg/context"
	"github.com/lizongying/go-crawler/pkg/request"
	"go.mongodb.org/mongo-driver/bson/primitive"
)

type runTracker struct {
	mu               sync.Mutex
	runID            primitive.ObjectID
	discoverPending  int
	shardPendingPage map[string]int
	shardMeta        map[string]lianjia.CrawlShard
	finalized        bool
	discoveredCount  atomic.Int64
}

func newRunTracker(runID primitive.ObjectID) *runTracker {
	return &runTracker{
		runID:            runID,
		discoverPending:  1,
		shardPendingPage: make(map[string]int),
		shardMeta:        make(map[string]lianjia.CrawlShard),
	}
}

type Spider struct {
	pkg.Spider
	logger   pkg.Logger
	policy   *lianjia.PolicyConfig
	repo     *lianjia.MongoRepo
	rawStore *lianjia.RawStore

	initOnce sync.Once
	tracker  *runTracker
	mu       sync.RWMutex
}

func (s *Spider) ensureDeps() error {
	var initErr error
	s.initOnce.Do(func() {
		crawler := s.GetCrawler()
		if crawler == nil {
			initErr = errors.New("crawler not initialized")
			return
		}
		if crawler.GetMongoDb() != nil {
			s.repo = lianjia.NewMongoRepo(crawler.GetMongoDb())
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			if err := s.repo.EnsureIndexes(ctx); err != nil {
				s.logger.Error("ensure mongo indexes failed:", err)
				initErr = err
				return
			}
		}
		s.rawStore = lianjia.NewRawStore(crawler.GetStore(), "")
		lianjia.StartMetricsServer(s.policy.MetricsAddr)
	})
	return initErr
}

// Test is the default go-crawler CLI start func (-f Test) and runs the full crawl flow.
func (s *Spider) Test(ctx pkg.Context, args string) error {
	return s.RunCrawl(ctx, args)
}

// RunCrawl starts a new crawl_run from the city二手房 entry page.
func (s *Spider) RunCrawl(ctx pkg.Context, _ string) error {
	if err := s.ensureDeps(); err != nil {
		return err
	}

	var runID primitive.ObjectID
	if s.repo != nil {
		run, err := s.repo.CreateRun(context.Background(), s.policy.Source, s.policy.CityCode, s.policy.RuleVersion)
		if err != nil {
			return err
		}
		runID = run.ID
	} else {
		runID = primitive.NewObjectID()
	}

	s.mu.Lock()
	s.tracker = newRunTracker(runID)
	s.mu.Unlock()

	if ctx.GetRequest() == nil {
		ctx = new(crawlerContext.Context).
			WithCrawler(ctx.GetCrawler()).
			WithSpider(ctx.GetSpider()).
			WithJob(ctx.GetJob()).
			WithTask(ctx.GetTask()).
			WithRequest(new(crawlerContext.Request).WithContext(context.Background()))
	}

	entryURL := strings.TrimRight(s.policy.Host, "/") + s.policy.EntryPath
	s.logger.Infof("starting crawl_run=%s city=%s entry=%s", runID.Hex(), s.policy.CityCode, entryURL)

	skipFilter := true
	return s.YieldRequest(ctx, request.NewRequest().
		SetUrl(entryURL).
		SetSkipFilter(&skipFilter).
		SetPriority(10).
		SetExtra(&ExtraDiscover{
			RunID: runID.Hex(),
			Level: "city",
		}).
		SetCallBack(s.ParseDiscover).
		SetErrBack(s.ErrDiscover))
}

// Replay runs offline DLQ replay against archived raw responses without touching the live site.
func (s *Spider) Replay(_ pkg.Context, _ string) error {
	if err := s.ensureDeps(); err != nil {
		return err
	}
	stats, err := lianjia.ReplayParseErrors(context.Background(), s.repo, s.rawStore, s.policy, 500)
	s.logger.Infof("replay completed: scanned=%d resolved=%d failed=%d err=%v", stats.Scanned, stats.Resolved, stats.Failed, err)
	return err
}

// ParseDiscover discovers districts on the city page and bizcircles on each district page.
func (s *Spider) ParseDiscover(ctx pkg.Context, resp pkg.Response) error {
	var extra ExtraDiscover
	if err := resp.UnmarshalExtra(&extra); err != nil {
		return err
	}
	defer s.onDiscoverFinished(ctx)

	districts, bizcircles, err := lianjia.ParseDistrictsAndBizcircles(s.policy.Host, resp.BodyBytes(), extra.DistrictSlug)
	if err != nil {
		return err
	}

	if extra.Level == "city" {
		if len(districts) == 0 {
			return errors.New("no districts discovered on city entry page")
		}
		s.tracker.mu.Lock()
		s.tracker.discoverPending += len(districts)
		s.tracker.mu.Unlock()

		skipFilter := true
		for _, d := range districts {
			if yieldErr := s.YieldRequest(ctx, request.NewRequest().
				SetUrl(d.URL).
				SetSkipFilter(&skipFilter).
				SetPriority(10).
				SetExtra(&ExtraDiscover{
					RunID:        extra.RunID,
					Level:        "district",
					DistrictSlug: d.Slug,
					DistrictName: d.Name,
				}).
				SetCallBack(s.ParseDiscover).
				SetErrBack(s.ErrDiscover)); yieldErr != nil {
				s.logger.Error("yield district discover failed:", d.URL, yieldErr)
				s.onDiscoverFinished(ctx)
			}
		}
		return nil
	}

	// District page: prefer bizcircles as initial shards; fallback to district itself if none.
	var shards []lianjia.CrawlShard
	runOID, _ := primitive.ObjectIDFromHex(extra.RunID)
	if len(bizcircles) > 0 {
		for _, b := range bizcircles {
			shards = append(shards, lianjia.CrawlShard{
				RunID:      runOID,
				ShardKey:   b.Slug,
				ParentKey:  extra.DistrictSlug,
				District:   extra.DistrictName,
				Block:      b.Name,
				FilterSlug: b.Slug,
				BaseURL:    b.URL,
				Depth:      1,
				Status:     lianjia.ShardStatusPending,
			})
		}
	} else if extra.DistrictSlug != "" {
		shards = append(shards, lianjia.CrawlShard{
			RunID:      runOID,
			ShardKey:   extra.DistrictSlug,
			District:   extra.DistrictName,
			FilterSlug: extra.DistrictSlug,
			BaseURL:    resp.Url(),
			Depth:      1,
			Status:     lianjia.ShardStatusPending,
		})
	}

	if len(shards) == 0 {
		return nil
	}

	if s.repo != nil {
		if regErr := s.repo.RegisterShards(context.Background(), runOID, shards); regErr != nil {
			s.logger.Error("register shards failed:", regErr)
		}
	}

	skipFilter := true
	for _, sh := range shards {
		s.tracker.mu.Lock()
		s.tracker.shardPendingPage[sh.ShardKey] = 1
		s.tracker.shardMeta[sh.ShardKey] = sh
		s.tracker.mu.Unlock()

		pageURL := lianjia.BuildPageURL(sh.BaseURL, 1)
		if yieldErr := s.YieldRequest(ctx, request.NewRequest().
			SetUrl(pageURL).
			SetSkipFilter(&skipFilter).
			SetPriority(8).
			SetExtra(&ExtraList{
				RunID: extra.RunID,
				Shard: sh,
				Page:  1,
			}).
			SetCallBack(s.ParseList).
			SetErrBack(s.ErrList)); yieldErr != nil {
			s.logger.Error("yield shard page 1 failed:", pageURL, yieldErr)
			s.markShardFailed(sh.ShardKey, yieldErr.Error())
		}
	}
	return nil
}

// ParseList parses a shard list page, dynamically splitting shards that hit the 100-page ceiling.
func (s *Spider) ParseList(ctx pkg.Context, resp pkg.Response) error {
	var extra ExtraList
	if err := resp.UnmarshalExtra(&extra); err != nil {
		return err
	}
	shard := extra.Shard
	runOID, _ := primitive.ObjectIDFromHex(extra.RunID)
	var traceID string
	if resp.GetRequest() != nil {
		traceID = customMw.TraceIDFromContext(resp.GetRequest().RequestContext())
	}

	res, err := lianjia.ParseListPage(s.policy.Host, resp.BodyBytes(), shard.District, shard.Block)
	if err != nil {
		lianjia.GetMetrics().RecordParse(s.policy.RuleVersion, "list", false)
		s.saveListParseError(runOID, traceID, resp, err.Error())
		s.markShardFailed(shard.ShardKey, err.Error())
		return err
	}
	lianjia.GetMetrics().RecordParse(s.policy.RuleVersion, "list", true)

	// Dynamic split only on page 1 when hitting pagination cap (default 100 pages).
	if extra.Page == 1 && res.TotalPage >= s.policy.MaxPagesPerShard && shard.Depth < 4 {
		children := lianjia.BuildSubShards(s.policy.Host, shard, s.policy)
		if len(children) > 0 {
			s.logger.Infof("splitting shard %s (total=%d pages=%d) into %d sub-shards", shard.ShardKey, res.TotalCount, res.TotalPage, len(children))
			if s.repo != nil {
				_ = s.repo.UpdateShardState(context.Background(), runOID, shard.ShardKey, lianjia.ShardStatusSplit, res.TotalCount, res.TotalPage, 0, "")
				_ = s.repo.RegisterShards(context.Background(), runOID, children)
			}

			s.tracker.mu.Lock()
			delete(s.tracker.shardPendingPage, shard.ShardKey)
			for _, ch := range children {
				s.tracker.shardPendingPage[ch.ShardKey] = 1
				s.tracker.shardMeta[ch.ShardKey] = ch
			}
			s.tracker.mu.Unlock()

			skipFilter := true
			for _, ch := range children {
				chURL := lianjia.BuildPageURL(ch.BaseURL, 1)
				if yieldErr := s.YieldRequest(ctx, request.NewRequest().
					SetUrl(chURL).
					SetSkipFilter(&skipFilter).
					SetPriority(8).
					SetExtra(&ExtraList{
						RunID: extra.RunID,
						Shard: ch,
						Page:  1,
					}).
					SetCallBack(s.ParseList).
					SetErrBack(s.ErrList)); yieldErr != nil {
					s.markShardFailed(ch.ShardKey, yieldErr.Error())
				}
			}
			return nil
		}
		s.logger.Warnf("shard %s reached page limit (%d) at max split depth (%d)", shard.ShardKey, res.TotalPage, shard.Depth)
	}

	// Schedule remaining pages on page 1 for leaf shards.
	if extra.Page == 1 {
		totalPages := res.TotalPage
		if totalPages < 1 && len(res.Cards) > 0 {
			totalPages = 1
		}
		if s.repo != nil {
			_ = s.repo.UpdateShardState(context.Background(), runOID, shard.ShardKey, lianjia.ShardStatusRunning, res.TotalCount, totalPages, 1, "")
		}

		if totalPages > 1 {
			s.tracker.mu.Lock()
			s.tracker.shardPendingPage[shard.ShardKey] += (totalPages - 1)
			s.tracker.mu.Unlock()

			skipFilter := true
			for pg := 2; pg <= totalPages; pg++ {
				pgURL := lianjia.BuildPageURL(shard.BaseURL, pg)
				if yieldErr := s.YieldRequest(ctx, request.NewRequest().
					SetUrl(pgURL).
					SetSkipFilter(&skipFilter).
					SetPriority(7).
					SetExtra(&ExtraList{
						RunID: extra.RunID,
						Shard: shard,
						Page:  pg,
					}).
					SetCallBack(s.ParseList).
					SetErrBack(s.ErrList)); yieldErr != nil {
					s.markShardFailed(shard.ShardKey, yieldErr.Error())
				}
			}
		}
	}

	now := time.Now().UTC()
	var listRawKey string
	if s.rawStore != nil && len(res.Cards) > 0 {
		listRawKey, _ = s.rawStore.SaveRaw(s.policy.CityCode, "list", fmt.Sprintf("%s_p%d", shard.ShardKey, extra.Page), traceID, now, resp.BodyBytes())
	}

	for _, card := range res.Cards {
		s.tracker.discoveredCount.Add(1)
		doc := lianjia.BuildHouseFromCard(s.policy.Source, s.policy.CityCode, s.policy.RuleVersion, card, now)
		doc.RawObjectKey = listRawKey

		if err := s.YieldItem(ctx, customItems.NewItemHouse(&customItems.HousePayload{
			Document:   doc,
			RunID:      runOID,
			ShardKey:   shard.ShardKey,
			TraceID:    traceID,
			PageType:   "list",
			ObservedAt: now,
		})); err != nil {
			s.logger.Error("yield list item failed:", card.HouseID, err)
		}

		needDetail := true
		if s.repo != nil {
			need, checkErr := s.repo.NeedsDetailRefresh(context.Background(), s.policy.Source, s.policy.CityCode, card, s.policy.DetailTTL)
			if checkErr == nil {
				needDetail = need
			}
		}
		if needDetail && card.DetailURL != "" {
			filterKey := fmt.Sprintf("detail:%s:%s", extra.RunID, card.HouseID)
			if yieldErr := s.YieldRequest(ctx, request.NewRequest().
				SetUrl(card.DetailURL).
				SetUniqueKey(filterKey).
				SetPriority(5).
				SetExtra(&ExtraDetail{
					RunID:    extra.RunID,
					ShardKey: shard.ShardKey,
					HouseID:  card.HouseID,
					District: shard.District,
					Block:    shard.Block,
				}).
				SetCallBack(s.ParseDetail).
				SetErrBack(s.ErrDetail)); yieldErr != nil {
				s.logger.Error("yield detail failed:", card.DetailURL, yieldErr)
			}
		}
	}

	s.onShardPageDone(shard.ShardKey)
	return nil
}

// ParseDetail parses a full house detail page and yields the complete HouseDocument to the pipeline.
func (s *Spider) ParseDetail(ctx pkg.Context, resp pkg.Response) error {
	var extra ExtraDetail
	if err := resp.UnmarshalExtra(&extra); err != nil {
		return err
	}
	runOID, _ := primitive.ObjectIDFromHex(extra.RunID)
	var traceID string
	if resp.GetRequest() != nil {
		traceID = customMw.TraceIDFromContext(resp.GetRequest().RequestContext())
	}
	now := time.Now().UTC()

	doc, err := lianjia.ParseDetailPage(s.policy.Host, resp.Url(), s.policy.Source, s.policy.CityCode, s.policy.RuleVersion, resp.BodyBytes(), now)
	if err != nil {
		lianjia.GetMetrics().RecordParse(s.policy.RuleVersion, "detail", false)
		s.saveDetailParseError(runOID, traceID, extra.HouseID, resp, err.Error())
		return err
	}
	lianjia.GetMetrics().RecordParse(s.policy.RuleVersion, "detail", true)
	recordDetailFieldMetrics(doc, s.policy.RuleVersion)

	if doc.Location.District == "" {
		doc.Location.District = extra.District
	}
	if doc.Location.Block == "" {
		doc.Location.Block = extra.Block
	}

	return s.YieldItem(ctx, customItems.NewItemHouse(&customItems.HousePayload{
		Document:      doc,
		RunID:         runOID,
		ShardKey:      extra.ShardKey,
		TraceID:       traceID,
		PageType:      "detail",
		RawHTML:       resp.BodyBytes(),
		PendingFilter: resp.UniqueKey(),
		ObservedAt:    now,
	}))
}

func (s *Spider) ErrDiscover(ctx pkg.Context, _ pkg.Response, err error) {
	s.logger.Error("discover request failed:", err)
	s.onDiscoverFinished(ctx)
}

func (s *Spider) ErrList(_ pkg.Context, resp pkg.Response, err error) {
	if resp == nil || resp.GetRequest() == nil {
		return
	}
	var extra ExtraList
	if uErr := resp.UnmarshalExtra(&extra); uErr == nil {
		s.markShardFailed(extra.Shard.ShardKey, err.Error())
	}
}

func (s *Spider) ErrDetail(_ pkg.Context, resp pkg.Response, err error) {
	if errors.Is(err, customMw.ErrResourceNotFound) && resp != nil && s.repo != nil {
		var extra ExtraDetail
		if uErr := resp.UnmarshalExtra(&extra); uErr == nil && extra.HouseID != "" {
			_ = s.repo.MarkHouseOfflineImmediately(context.Background(), s.policy.Source, s.policy.CityCode, extra.HouseID)
		}
	}
}

func (s *Spider) onDiscoverFinished(_ pkg.Context) {
	s.tracker.mu.Lock()
	s.tracker.discoverPending--
	s.tracker.mu.Unlock()
	s.tryFinalizeRun()
}

func (s *Spider) onShardPageDone(shardKey string) {
	s.tracker.mu.Lock()
	rem := s.tracker.shardPendingPage[shardKey] - 1
	if rem <= 0 {
		delete(s.tracker.shardPendingPage, shardKey)
	} else {
		s.tracker.shardPendingPage[shardKey] = rem
	}
	runID := s.tracker.runID
	s.tracker.mu.Unlock()

	if rem <= 0 && s.repo != nil {
		_ = s.repo.UpdateShardState(context.Background(), runID, shardKey, lianjia.ShardStatusDone, 0, 0, 0, "")
	}
	s.tryFinalizeRun()
}

func (s *Spider) markShardFailed(shardKey, reason string) {
	s.tracker.mu.Lock()
	delete(s.tracker.shardPendingPage, shardKey)
	runID := s.tracker.runID
	s.tracker.mu.Unlock()

	if s.repo != nil {
		_ = s.repo.UpdateShardState(context.Background(), runID, shardKey, lianjia.ShardStatusFailed, 0, 0, 0, reason)
	}
	s.tryFinalizeRun()
}

func (s *Spider) tryFinalizeRun() {
	s.tracker.mu.Lock()
	if s.tracker.finalized || s.tracker.discoverPending > 0 || len(s.tracker.shardPendingPage) > 0 {
		s.tracker.mu.Unlock()
		return
	}
	s.tracker.finalized = true
	runID := s.tracker.runID
	discovered := s.tracker.discoveredCount.Load()
	s.tracker.mu.Unlock()

	if s.repo == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	status, coverage, err := s.repo.FinalizeRun(ctx, runID, s.policy.Source, s.policy.CityCode)
	if err != nil {
		s.logger.Error("finalize run failed:", err)
		return
	}
	lianjia.GetMetrics().SetRunCoverage(s.policy.CityCode, coverage)
	s.logger.Infof("crawl_run=%s finalized status=%s coverage=%.4f discovered=%d", runID.Hex(), status, coverage, discovered)

	if median, mErr := s.repo.RecentCompleteMedianCount(ctx, s.policy.Source, s.policy.CityCode); mErr == nil && median > 0 {
		diff := float64(discovered-median) / float64(median)
		if diff < 0 {
			diff = -diff
		}
		if diff > 0.30 {
			s.logger.Warnf("discovered count anomaly: current=%d recent_median=%d diff=%.1f%%", discovered, median, diff*100)
		}
	}
}

func (s *Spider) saveListParseError(runID primitive.ObjectID, traceID string, resp pkg.Response, reason string) {
	if s.rawStore == nil || s.repo == nil {
		return
	}
	rawKey, _ := s.rawStore.SaveRaw(s.policy.CityCode, "list_error", resp.UniqueKey(), traceID, time.Now().UTC(), resp.BodyBytes())
	_ = s.repo.RecordParseError(context.Background(), lianjia.ParseErrorRecord{
		TraceID:      traceID,
		RunID:        runID,
		CityCode:     s.policy.CityCode,
		PageType:     "list",
		URL:          resp.Url(),
		RuleVersion:  s.policy.RuleVersion,
		Reason:       reason,
		RawObjectKey: rawKey,
		Resolved:     false,
	}, s.policy.RawTTL)
	lianjia.GetMetrics().IncDLQ("list_parse_error")
}

func (s *Spider) saveDetailParseError(runID primitive.ObjectID, traceID, houseID string, resp pkg.Response, reason string) {
	if s.rawStore == nil || s.repo == nil {
		return
	}
	rawKey, _ := s.rawStore.SaveRaw(s.policy.CityCode, "detail_error", houseID, traceID, time.Now().UTC(), resp.BodyBytes())
	_ = s.repo.RecordParseError(context.Background(), lianjia.ParseErrorRecord{
		TraceID:      traceID,
		RunID:        runID,
		CityCode:     s.policy.CityCode,
		PageType:     "detail",
		URL:          resp.Url(),
		HouseID:      houseID,
		RuleVersion:  s.policy.RuleVersion,
		Reason:       reason,
		RawObjectKey: rawKey,
		Resolved:     false,
	}, s.policy.RawTTL)
	lianjia.GetMetrics().IncDLQ("detail_parse_error")
}

func recordDetailFieldMetrics(doc *lianjia.HouseDocument, ruleVersion string) {
	m := lianjia.GetMetrics()
	m.RecordField("title", ruleVersion, doc.Title == "")
	m.RecordField("total_cny", ruleVersion, doc.Price.TotalCNY <= 0)
	m.RecordField("area_sqm", ruleVersion, doc.Attributes.AreaSqm.String() == "" || doc.Attributes.AreaSqm.String() == "0")
	m.RecordField("community_name", ruleVersion, doc.Location.CommunityName == "")
	m.RecordField("district", ruleVersion, doc.Location.District == "")
}

// NewSpider constructs the production Lianjia Spider with ordered middlewares and transactional pipeline.
func NewSpider(baseSpider pkg.Spider) (pkg.Spider, error) {
	policy, err := lianjia.LoadPolicyConfig("")
	if err != nil {
		return nil, err
	}

	s := &Spider{
		Spider: baseSpider,
		logger: baseSpider.GetLogger(),
		policy: policy,
	}

	interval := time.Duration(float64(time.Second) / policy.HostRPS)
	if interval < time.Second {
		interval = time.Second
	}

	circuit := customMw.NewCircuitState(nil)
	proxy := lianjia.NewSessionProxy(policy.ProxyPoolURL)
	options := []pkg.SpiderOption{
		pkg.WithName("lianjia"),
		pkg.WithHost(policy.Host),
		pkg.WithOkHttpCodes(200, 304),
		pkg.WithRetryMaxTimes(policy.RetryMaxTimes),
		pkg.WithRedirectMaxTimes(3),
		pkg.WithRequestRate("*", interval, 1),
		pkg.WithRequestRate("nn.lianjia.com", interval, 1),
		pkg.WithMiddleware(customMw.NewLianjiaGateMiddleware(policy, circuit, proxy), 5),
		pkg.WithMiddleware(customMw.NewLianjiaClassifierMiddleware(policy, circuit, nil, nil).WithProxy(proxy), 15),
		pkg.WithPipeline(customPl.NewLianjiaMongoPipeline(policy, nil, nil), 110),
	}
	if policy.EnableRobots {
		options = append(options, pkg.WithMiddleware(customMw.NewLianjiaRobotsMiddleware(policy, proxy), 49))
	}
	s.WithOptions(options...)
	return s, nil
}
