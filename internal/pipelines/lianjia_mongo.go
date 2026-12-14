package pipelines

import (
	"context"
	"errors"
	"fmt"
	"time"

	customItems "github.com/lizongying/go-crawler-example/internal/items"
	"github.com/lizongying/go-crawler-example/internal/lianjia"
	"github.com/lizongying/go-crawler/pkg"
	crawlerContext "github.com/lizongying/go-crawler/pkg/context"
)

// LianjiaMongoPipeline archives raw HTML, validates required fields, writes houses/snapshots/outbox
// inside a MongoDB Replica Set transaction, and only then records request deduplication in Filter.
type LianjiaMongoPipeline struct {
	pkg.UnimplementedPipeline
	spider   pkg.Spider
	logger   pkg.Logger
	filter   pkg.Filter
	policy   *lianjia.PolicyConfig
	repo     *lianjia.MongoRepo
	rawStore *lianjia.RawStore
}

func NewLianjiaMongoPipeline(policy *lianjia.PolicyConfig, repo *lianjia.MongoRepo, rawStore *lianjia.RawStore) *LianjiaMongoPipeline {
	return &LianjiaMongoPipeline{
		policy:   policy,
		repo:     repo,
		rawStore: rawStore,
	}
}

func (p *LianjiaMongoPipeline) ProcessItem(item pkg.Item) error {
	if item == nil {
		return errors.New("nil item")
	}
	if item.Name() != customItems.LianjiaHouse {
		return nil
	}

	task := item.GetContext().GetTask()
	payload, ok := item.Data().(*customItems.HousePayload)
	if !ok || payload == nil || payload.Document == nil {
		if task != nil {
			task.IncItemError()
		}
		return errors.New("invalid HousePayload")
	}

	doc := payload.Document
	if err := validateHouseDocument(doc); err != nil {
		if task != nil {
			task.IncItemError()
		}
		p.recordDLQ(payload, "validation_failed:"+err.Error())
		return err
	}

	observedAt := payload.ObservedAt
	if observedAt.IsZero() {
		observedAt = time.Now().UTC()
	}

	if len(payload.RawHTML) > 0 && p.rawStore != nil && doc.RawObjectKey == "" {
		key, err := p.rawStore.SaveRaw(doc.CityCode, payload.PageType, doc.HouseID, payload.TraceID, observedAt, payload.RawHTML)
		if err != nil {
			p.logger.Warn("raw archive failed:", err)
		} else {
			doc.RawObjectKey = key
		}
	}

	if p.repo == nil {
		if task != nil {
			task.IncItemIgnore()
		}
		return errors.New("mongo repo not initialized")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	changeType, err := p.repo.SaveHouseTx(ctx, doc, payload.RunID)
	if err != nil {
		if task != nil {
			task.IncItemError()
		}
		p.logger.Error("mongo tx upsert failed", "house_id:", doc.HouseID, "err:", err)
		return err
	}

	lianjia.GetMetrics().IncItemSaved(changeType)
	item.GetContext().GetItem().WithSaved(true)

	// Confirm filter key ONLY after MongoDB transaction commits successfully.
	if payload.PendingFilter != "" && p.filter != nil {
		filterCtx := new(crawlerContext.Context).
			WithCrawler(item.GetContext().GetCrawler()).
			WithSpider(item.GetContext().GetSpider()).
			WithJob(item.GetContext().GetJob()).
			WithTask(item.GetContext().GetTask()).
			WithRequest(new(crawlerContext.Request).WithContext(ctx))
		if fErr := p.filter.Store(filterCtx, payload.PendingFilter); fErr != nil {
			p.logger.Warn("filter store failed after tx commit:", fErr)
		}
	}

	if task != nil {
		task.IncItemSuccess()
	}
	p.logger.Infof("saved house %s (%s) total=%d unit=%d", doc.HouseID, changeType, doc.Price.TotalCNY, doc.Price.UnitCNY)
	return nil
}

func (p *LianjiaMongoPipeline) recordDLQ(payload *customItems.HousePayload, reason string) {
	if p.repo == nil {
		return
	}
	var rawKey string
	if p.rawStore != nil && len(payload.RawHTML) > 0 {
		rawKey, _ = p.rawStore.SaveRaw(payload.Document.CityCode, payload.PageType+"_invalid", payload.Document.HouseID, payload.TraceID, time.Now().UTC(), payload.RawHTML)
	}
	_ = p.repo.RecordParseError(context.Background(), lianjia.ParseErrorRecord{
		TraceID:      payload.TraceID,
		RunID:        payload.RunID,
		CityCode:     payload.Document.CityCode,
		PageType:     payload.PageType,
		URL:          payload.Document.DetailURL,
		HouseID:      payload.Document.HouseID,
		RuleVersion:  payload.Document.RuleVersion,
		Reason:       reason,
		RawObjectKey: rawKey,
		Resolved:     false,
	}, p.policy.RawTTL)
	lianjia.GetMetrics().IncDLQ(reason)
}

func validateHouseDocument(doc *lianjia.HouseDocument) error {
	if doc.Source == "" || doc.CityCode == "" || doc.HouseID == "" {
		return errors.New("missing source/city_code/house_id")
	}
	if doc.Price.TotalCNY <= 0 {
		return fmt.Errorf("invalid total_cny=%d", doc.Price.TotalCNY)
	}
	if doc.Title == "" {
		return errors.New("missing title")
	}
	return nil
}

func (p *LianjiaMongoPipeline) FromSpider(spider pkg.Spider) error {
	if p == nil {
		return new(LianjiaMongoPipeline).FromSpider(spider)
	}
	if err := p.UnimplementedPipeline.FromSpider(spider); err != nil {
		return err
	}
	p.spider = spider
	p.logger = spider.GetLogger()
	p.filter = spider.GetFilter()
	if p.policy == nil {
		p.policy = lianjia.DefaultPolicyConfig()
	}
	if crawler := spider.GetCrawler(); crawler != nil {
		if p.repo == nil && crawler.GetMongoDb() != nil {
			p.repo = lianjia.NewMongoRepo(crawler.GetMongoDb())
		}
		if p.rawStore == nil {
			p.rawStore = lianjia.NewRawStore(crawler.GetStore(), "")
		}
	}
	return nil
}
