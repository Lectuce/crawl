package lianjia

import (
	"context"
	"fmt"
	"time"

	"go.mongodb.org/mongo-driver/bson"
)

// ReplayStats summarizes an offline DLQ replay run.
type ReplayStats struct {
	Scanned  int
	Resolved int
	Failed   int
}

// ReplayParseErrors re-parses unresolved DLQ samples from RawStore without touching the live site.
func ReplayParseErrors(ctx context.Context, repo *MongoRepo, rawStore *RawStore, policy *PolicyConfig, limit int64) (ReplayStats, error) {
	var stats ReplayStats
	if repo == nil || repo.db == nil || rawStore == nil {
		return stats, fmt.Errorf("repo or rawStore is nil")
	}

	cur, err := repo.db.Collection(ColParseErrors).Find(
		ctx,
		bson.M{"resolved": false, "city_code": policy.CityCode},
	)
	if err != nil {
		return stats, err
	}
	defer cur.Close(ctx)

	for cur.Next(ctx) {
		if limit > 0 && int64(stats.Scanned) >= limit {
			break
		}
		var rec ParseErrorRecord
		if err := cur.Decode(&rec); err != nil {
			stats.Failed++
			continue
		}
		stats.Scanned++

		htmlBytes, err := rawStore.LoadRaw(ctx, rec.RawObjectKey)
		if err != nil {
			stats.Failed++
			continue
		}

		now := time.Now().UTC()
		switch rec.PageType {
		case "detail":
			doc, parseErr := ParseDetailPage(policy.Host, rec.URL, policy.Source, policy.CityCode, policy.RuleVersion, htmlBytes, now)
			if parseErr != nil {
				stats.Failed++
				continue
			}
			doc.RawObjectKey = rec.RawObjectKey
			if _, saveErr := repo.SaveHouseTx(ctx, doc, rec.RunID); saveErr != nil {
				stats.Failed++
				continue
			}
		case "list":
			res, parseErr := ParseListPage(policy.Host, htmlBytes, "", "")
			if parseErr != nil {
				stats.Failed++
				continue
			}
			ok := true
			for _, card := range res.Cards {
				doc := BuildHouseFromCard(policy.Source, policy.CityCode, policy.RuleVersion, card, now)
				doc.RawObjectKey = rec.RawObjectKey
				if _, saveErr := repo.SaveHouseTx(ctx, doc, rec.RunID); saveErr != nil {
					ok = false
					break
				}
			}
			if !ok {
				stats.Failed++
				continue
			}
		default:
			stats.Failed++
			continue
		}

		_, _ = repo.db.Collection(ColParseErrors).UpdateOne(
			ctx,
			bson.M{"_id": rec.ID},
			bson.M{"$set": bson.M{"resolved": true}},
		)
		stats.Resolved++
	}

	return stats, cur.Err()
}
