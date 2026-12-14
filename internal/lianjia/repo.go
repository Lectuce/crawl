package lianjia

import (
	"context"
	"errors"
	"fmt"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

const (
	ColHouses         = "houses"
	ColHouseSnapshots = "house_snapshots"
	ColCrawlRuns      = "crawl_runs"
	ColCrawlShards    = "crawl_shards"
	ColParseErrors    = "parse_errors"
	ColOutboxEvents   = "outbox_events"
)

// MongoRepo encapsulates MongoDB persistence, indexes, transactional upserts, and run completeness.
type MongoRepo struct {
	db *mongo.Database
}

// NewMongoRepo constructs a MongoRepo around go-crawler's *mongo.Database.
func NewMongoRepo(db *mongo.Database) *MongoRepo {
	return &MongoRepo{db: db}
}

// EnsureIndexes idempotently creates required unique and query indexes.
func (r *MongoRepo) EnsureIndexes(ctx context.Context) error {
	if r.db == nil {
		return errors.New("mongo database is nil")
	}

	_, err := r.db.Collection(ColHouses).Indexes().CreateMany(ctx, []mongo.IndexModel{
		{
			Keys:    bson.D{{Key: "source", Value: 1}, {Key: "city_code", Value: 1}, {Key: "house_id", Value: 1}},
			Options: options.Index().SetUnique(true).SetName("uk_source_city_house"),
		},
		{
			Keys:    bson.D{{Key: "city_code", Value: 1}, {Key: "status", Value: 1}, {Key: "last_seen_at", Value: 1}},
			Options: options.Index().SetName("idx_city_status_last_seen"),
		},
	})
	if err != nil {
		return fmt.Errorf("create houses indexes: %w", err)
	}

	_, err = r.db.Collection(ColHouseSnapshots).Indexes().CreateMany(ctx, []mongo.IndexModel{
		{
			Keys:    bson.D{{Key: "event_id", Value: 1}},
			Options: options.Index().SetUnique(true).SetName("uk_snapshot_event"),
		},
		{
			Keys:    bson.D{{Key: "source", Value: 1}, {Key: "city_code", Value: 1}, {Key: "house_id", Value: 1}, {Key: "observed_at", Value: -1}},
			Options: options.Index().SetName("idx_house_history"),
		},
	})
	if err != nil {
		return fmt.Errorf("create house_snapshots indexes: %w", err)
	}

	_, err = r.db.Collection(ColCrawlRuns).Indexes().CreateOne(ctx, mongo.IndexModel{
		Keys:    bson.D{{Key: "source", Value: 1}, {Key: "city_code", Value: 1}, {Key: "started_at", Value: -1}},
		Options: options.Index().SetName("idx_run_city_time"),
	})
	if err != nil {
		return fmt.Errorf("create crawl_runs indexes: %w", err)
	}

	_, err = r.db.Collection(ColCrawlShards).Indexes().CreateMany(ctx, []mongo.IndexModel{
		{
			Keys:    bson.D{{Key: "run_id", Value: 1}, {Key: "shard_key", Value: 1}},
			Options: options.Index().SetUnique(true).SetName("uk_run_shard"),
		},
		{
			Keys:    bson.D{{Key: "run_id", Value: 1}, {Key: "status", Value: 1}},
			Options: options.Index().SetName("idx_run_shard_status"),
		},
	})
	if err != nil {
		return fmt.Errorf("create crawl_shards indexes: %w", err)
	}

	_, err = r.db.Collection(ColParseErrors).Indexes().CreateOne(ctx, mongo.IndexModel{
		Keys:    bson.D{{Key: "expires_at", Value: 1}},
		Options: options.Index().SetExpireAfterSeconds(0).SetName("ttl_parse_errors"),
	})
	if err != nil {
		return fmt.Errorf("create parse_errors indexes: %w", err)
	}

	_, err = r.db.Collection(ColOutboxEvents).Indexes().CreateMany(ctx, []mongo.IndexModel{
		{
			Keys:    bson.D{{Key: "event_id", Value: 1}},
			Options: options.Index().SetUnique(true).SetName("uk_outbox_event"),
		},
		{
			Keys:    bson.D{{Key: "status", Value: 1}, {Key: "created_at", Value: 1}},
			Options: options.Index().SetName("idx_outbox_status_created"),
		},
	})
	if err != nil {
		return fmt.Errorf("create outbox_events indexes: %w", err)
	}

	return nil
}

// CreateRun inserts a new crawl_run document in planning status.
func (r *MongoRepo) CreateRun(ctx context.Context, source, cityCode, ruleVersion string) (*CrawlRun, error) {
	run := &CrawlRun{
		ID:          primitive.NewObjectID(),
		Source:      source,
		CityCode:    cityCode,
		StartedAt:   time.Now().UTC(),
		Status:      RunStatusPlanning,
		RuleVersion: ruleVersion,
	}
	if _, err := r.db.Collection(ColCrawlRuns).InsertOne(ctx, run); err != nil {
		return nil, err
	}
	return run, nil
}

// RegisterShards idempotently inserts shards and updates planned_shards on the run.
func (r *MongoRepo) RegisterShards(ctx context.Context, runID primitive.ObjectID, shards []CrawlShard) error {
	now := time.Now().UTC()
	for _, s := range shards {
		filter := bson.M{"run_id": runID, "shard_key": s.ShardKey}
		update := bson.M{
			"$setOnInsert": bson.M{
				"run_id":      runID,
				"shard_key":   s.ShardKey,
				"parent_key":  s.ParentKey,
				"district":    s.District,
				"block":       s.Block,
				"filter_slug": s.FilterSlug,
				"base_url":    s.BaseURL,
				"depth":       s.Depth,
				"status":      ShardStatusPending,
			},
			"$set": bson.M{"updated_at": now},
		}
		if _, err := r.db.Collection(ColCrawlShards).UpdateOne(ctx, filter, update, options.Update().SetUpsert(true)); err != nil {
			return err
		}
	}
	return r.SyncRunShardCounts(ctx, runID)
}

// UpdateShardState updates a shard's status, page totals, and optional error message.
func (r *MongoRepo) UpdateShardState(ctx context.Context, runID primitive.ObjectID, shardKey string, status ShardStatus, totalCount, totalPages, donePages int, lastErr string) error {
	set := bson.M{
		"status":     status,
		"updated_at": time.Now().UTC(),
	}
	if totalCount > 0 {
		set["total_count"] = totalCount
	}
	if totalPages > 0 {
		set["total_pages"] = totalPages
	}
	if donePages > 0 {
		set["done_pages"] = donePages
	}
	if lastErr != "" {
		set["last_error"] = lastErr
	}
	_, err := r.db.Collection(ColCrawlShards).UpdateOne(
		ctx,
		bson.M{"run_id": runID, "shard_key": shardKey},
		bson.M{"$set": set},
	)
	if err != nil {
		return err
	}
	return r.SyncRunShardCounts(ctx, runID)
}

// SyncRunShardCounts recomputes planned_shards (excluding split parent shards) and completed_shards.
func (r *MongoRepo) SyncRunShardCounts(ctx context.Context, runID primitive.ObjectID) error {
	col := r.db.Collection(ColCrawlShards)
	planned, err := col.CountDocuments(ctx, bson.M{"run_id": runID, "status": bson.M{"$ne": ShardStatusSplit}})
	if err != nil {
		return err
	}
	completed, err := col.CountDocuments(ctx, bson.M{"run_id": runID, "status": ShardStatusDone})
	if err != nil {
		return err
	}
	failed, err := col.CountDocuments(ctx, bson.M{"run_id": runID, "status": ShardStatusFailed})
	if err != nil {
		return err
	}
	_, err = r.db.Collection(ColCrawlRuns).UpdateOne(
		ctx,
		bson.M{"_id": runID},
		bson.M{"$set": bson.M{
			"planned_shards":   int(planned),
			"completed_shards": int(completed),
			"failed_shards":    int(failed),
			"status":           RunStatusRunning,
		}},
	)
	return err
}

// NeedsDetailRefresh checks whether a house discovered on a list page needs a full detail fetch.
func (r *MongoRepo) NeedsDetailRefresh(ctx context.Context, source, cityCode string, card ListCard, detailTTL time.Duration) (bool, error) {
	if r.db == nil {
		return true, nil
	}
	var existing HouseDocument
	err := r.db.Collection(ColHouses).FindOne(
		ctx,
		bson.M{"source": source, "city_code": cityCode, "house_id": card.HouseID},
		options.FindOne().SetProjection(bson.M{
			"price":               1,
			"title":               1,
			"has_full_detail":     1,
			"detail_refreshed_at": 1,
		}),
	).Decode(&existing)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return true, nil
	}
	if err != nil {
		return true, err
	}
	if !existing.HasFullDetail || existing.DetailRefreshedAt == nil {
		return true, nil
	}
	if existing.Price.TotalCNY != card.TotalCNY || existing.Price.UnitCNY != card.UnitCNY || existing.Title != card.Title {
		return true, nil
	}
	if time.Since(*existing.DetailRefreshedAt) >= detailTTL {
		return true, nil
	}
	return false, nil
}

// SaveHouseTx atomically upserts `houses` and writes `house_snapshots` + `outbox_events` on change.
// Requires MongoDB Replica Set or Sharded Cluster for multi-document transactions.
func (r *MongoRepo) SaveHouseTx(ctx context.Context, doc *HouseDocument, runID primitive.ObjectID) (changeType string, err error) {
	if r.db == nil {
		return "", errors.New("mongo database is nil")
	}
	if doc == nil || doc.HouseID == "" || doc.Price.TotalCNY <= 0 {
		return "", errors.New("invalid house document")
	}

	txCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()

	session, err := r.db.Client().StartSession()
	if err != nil {
		return "", fmt.Errorf("start mongo session: %w", err)
	}
	defer session.EndSession(txCtx)

	_, err = session.WithTransaction(txCtx, func(sc mongo.SessionContext) (any, error) {
		housesCol := r.db.Collection(ColHouses)
		snapshotsCol := r.db.Collection(ColHouseSnapshots)
		outboxCol := r.db.Collection(ColOutboxEvents)

		filter := bson.M{
			"source":    doc.Source,
			"city_code": doc.CityCode,
			"house_id":  doc.HouseID,
		}

		var prev HouseDocument
		findErr := housesCol.FindOne(sc, filter).Decode(&prev)
		isNew := errors.Is(findErr, mongo.ErrNoDocuments)
		if findErr != nil && !isNew {
			return nil, findErr
		}

		now := doc.ObservedAt
		if now.IsZero() {
			now = time.Now().UTC()
		}

		// Preserve full detail fields when an item comes only from list observation.
		merged := *doc
		if !isNew && !doc.HasFullDetail && prev.HasFullDetail {
			merged.HasFullDetail = prev.HasFullDetail
			merged.DetailRefreshedAt = prev.DetailRefreshedAt
			if merged.Location.District == "" {
				merged.Location.District = prev.Location.District
			}
			if merged.Attributes.ListingDate == "" {
				merged.Attributes.ListingDate = prev.Attributes.ListingDate
			}
			if merged.Attributes.Ownership == "" {
				merged.Attributes.Ownership = prev.Attributes.Ownership
			}
			if merged.Attributes.Purpose == "" {
				merged.Attributes.Purpose = prev.Attributes.Purpose
			}
			if merged.Attributes.VerifyCode == "" {
				merged.Attributes.VerifyCode = prev.Attributes.VerifyCode
			}
			if merged.Attributes.BuiltYear == 0 {
				merged.Attributes.BuiltYear = prev.Attributes.BuiltYear
			}
			merged.ContentHash = merged.ComputeContentHash()
		} else if merged.HasFullDetail {
			t := now
			merged.DetailRefreshedAt = &t
		}

		setFields := bson.M{
			"detail_url":            merged.DetailURL,
			"title":                 merged.Title,
			"location":              merged.Location,
			"attributes":            merged.Attributes,
			"price":                 merged.Price,
			"status":                HouseStatusActive,
			"last_seen_at":          now,
			"observed_at":           now,
			"missing_complete_runs": 0,
			"content_hash":          merged.ContentHash,
			"raw_object_key":        merged.RawObjectKey,
			"rule_version":          merged.RuleVersion,
			"schema_version":        merged.SchemaVersion,
			"has_full_detail":       merged.HasFullDetail,
		}
		if !runID.IsZero() {
			setFields["last_complete_run_id"] = runID
		}
		if merged.DetailRefreshedAt != nil {
			setFields["detail_refreshed_at"] = merged.DetailRefreshedAt
		}

		update := bson.M{
			"$set": setFields,
			"$setOnInsert": bson.M{
				"source":        merged.Source,
				"city_code":     merged.CityCode,
				"house_id":      merged.HouseID,
				"first_seen_at": now,
			},
		}
		if _, err := housesCol.UpdateOne(sc, filter, update, options.Update().SetUpsert(true)); err != nil {
			return nil, err
		}

		changed := isNew || prev.ContentHash != merged.ContentHash
		if !changed {
			changeType = "unchanged"
			return nil, nil
		}
		if isNew {
			changeType = "created"
		} else {
			changeType = "updated"
		}

		eventID := ComputeEventID(merged.Source, merged.CityCode, merged.HouseID, runID, merged.ContentHash)
		snapshot := HouseSnapshot{
			EventID:             eventID,
			Source:              merged.Source,
			CityCode:            merged.CityCode,
			HouseID:             merged.HouseID,
			RunID:               runID,
			ObservedAt:          now,
			Price:               merged.Price,
			Status:              HouseStatusActive,
			PreviousContentHash: prev.ContentHash,
			ContentHash:         merged.ContentHash,
			RawObjectKey:        merged.RawObjectKey,
			RuleVersion:         merged.RuleVersion,
			SchemaVersion:       merged.SchemaVersion,
		}
		if _, err := snapshotsCol.InsertOne(sc, snapshot); err != nil && !mongo.IsDuplicateKeyError(err) {
			return nil, err
		}

		outbox := OutboxEvent{
			EventID:   eventID,
			EventType: "house." + changeType,
			CityCode:  merged.CityCode,
			HouseID:   merged.HouseID,
			RunID:     runID,
			Payload: map[string]any{
				"total_cny":    merged.Price.TotalCNY,
				"unit_cny":     merged.Price.UnitCNY,
				"status":       HouseStatusActive,
				"content_hash": merged.ContentHash,
			},
			Status:    "pending",
			CreatedAt: now,
		}
		if _, err := outboxCol.InsertOne(sc, outbox); err != nil && !mongo.IsDuplicateKeyError(err) {
			return nil, err
		}

		return nil, nil
	})

	return changeType, err
}

// FinalizeRun evaluates shard completeness and ONLY advances offline state if all planned shards succeeded.
func (r *MongoRepo) FinalizeRun(ctx context.Context, runID primitive.ObjectID, source, cityCode string) (RunStatus, float64, error) {
	if r.db == nil {
		return RunStatusPartial, 0, nil
	}
	if err := r.SyncRunShardCounts(ctx, runID); err != nil {
		return RunStatusPartial, 0, err
	}

	var run CrawlRun
	if err := r.db.Collection(ColCrawlRuns).FindOne(ctx, bson.M{"_id": runID}).Decode(&run); err != nil {
		return RunStatusPartial, 0, err
	}

	var coverage float64
	if run.PlannedShards > 0 {
		coverage = float64(run.CompletedShards) / float64(run.PlannedShards)
	}

	now := time.Now().UTC()
	finalStatus := RunStatusPartial
	if run.PlannedShards > 0 && run.CompletedShards == run.PlannedShards && run.FailedShards == 0 {
		finalStatus = RunStatusComplete
	}

	_, err := r.db.Collection(ColCrawlRuns).UpdateOne(
		ctx,
		bson.M{"_id": runID},
		bson.M{"$set": bson.M{"status": finalStatus, "finished_at": now}},
	)
	if err != nil {
		return finalStatus, coverage, err
	}

	// Only complete runs are allowed to advance missing_complete_runs and offline states.
	if finalStatus != RunStatusComplete {
		return finalStatus, coverage, nil
	}

	housesCol := r.db.Collection(ColHouses)
	missingFilter := bson.M{
		"source":               source,
		"city_code":            cityCode,
		"status":               bson.M{"$in": []HouseStatus{HouseStatusActive, HouseStatusSuspectedOffline}},
		"last_complete_run_id": bson.M{"$ne": runID},
	}

	if _, err := housesCol.UpdateMany(ctx, missingFilter, bson.M{"$inc": bson.M{"missing_complete_runs": 1}}); err != nil {
		return finalStatus, coverage, err
	}

	if _, err := housesCol.UpdateMany(
		ctx,
		bson.M{"source": source, "city_code": cityCode, "missing_complete_runs": 2, "status": HouseStatusActive},
		bson.M{"$set": bson.M{"status": HouseStatusSuspectedOffline}},
	); err != nil {
		return finalStatus, coverage, err
	}

	if _, err := housesCol.UpdateMany(
		ctx,
		bson.M{"source": source, "city_code": cityCode, "missing_complete_runs": bson.M{"$gte": 3}, "status": bson.M{"$ne": HouseStatusOffline}},
		bson.M{"$set": bson.M{"status": HouseStatusOffline}},
	); err != nil {
		return finalStatus, coverage, err
	}

	return finalStatus, coverage, nil
}

// MarkHouseOfflineImmediately marks a listing offline when detail explicitly returns 404 / removed.
func (r *MongoRepo) MarkHouseOfflineImmediately(ctx context.Context, source, cityCode, houseID string) error {
	if r.db == nil || houseID == "" {
		return nil
	}
	_, err := r.db.Collection(ColHouses).UpdateOne(
		ctx,
		bson.M{"source": source, "city_code": cityCode, "house_id": houseID},
		bson.M{"$set": bson.M{"status": HouseStatusOffline, "last_seen_at": time.Now().UTC()}},
	)
	return err
}

// RecordParseError saves a failed or anomalous response reference into the DLQ collection.
func (r *MongoRepo) RecordParseError(ctx context.Context, rec ParseErrorRecord, ttl time.Duration) error {
	if r.db == nil {
		return nil
	}
	now := time.Now().UTC()
	rec.CreatedAt = now
	if ttl <= 0 {
		ttl = 30 * 24 * time.Hour
	}
	rec.ExpiresAt = now.Add(ttl)
	_, err := r.db.Collection(ColParseErrors).InsertOne(ctx, rec)
	return err
}

// RecentCompleteMedianCount returns the median discovered_count over up to 7 recent complete runs.
func (r *MongoRepo) RecentCompleteMedianCount(ctx context.Context, source, cityCode string) (int64, error) {
	if r.db == nil {
		return 0, nil
	}
	cur, err := r.db.Collection(ColCrawlRuns).Find(
		ctx,
		bson.M{"source": source, "city_code": cityCode, "status": RunStatusComplete, "discovered_count": bson.M{"$gt": 0}},
		options.Find().SetSort(bson.D{{Key: "started_at", Value: -1}}).SetLimit(7),
	)
	if err != nil {
		return 0, err
	}
	defer cur.Close(ctx)

	var counts []int64
	for cur.Next(ctx) {
		var run CrawlRun
		if decodeErr := cur.Decode(&run); decodeErr == nil {
			counts = append(counts, run.DiscoveredCount)
		}
	}
	if len(counts) == 0 {
		return 0, nil
	}
	// Simple insertion sort for <= 7 elements
	for i := 1; i < len(counts); i++ {
		for j := i; j > 0 && counts[j] < counts[j-1]; j-- {
			counts[j], counts[j-1] = counts[j-1], counts[j]
		}
	}
	return counts[len(counts)/2], nil
}
