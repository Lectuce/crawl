package items

import (
	"time"

	"github.com/lizongying/go-crawler-example/internal/lianjia"
	"github.com/lizongying/go-crawler/pkg"
	"go.mongodb.org/mongo-driver/bson/primitive"
)

const LianjiaHouse pkg.ItemName = "lianjia_house"

// HousePayload carries the parsed house document and raw archival metadata through the pipeline.
type HousePayload struct {
	Document        *lianjia.HouseDocument
	RunID           primitive.ObjectID
	ShardKey        string
	TraceID         string
	PageType        string
	RawHTML         []byte
	PendingFilter   string
	ObservedAt      time.Time
}

// ItemHouse wraps HousePayload as a go-crawler pkg.Item.
type ItemHouse struct {
	pkg.ItemUnimplemented
}

// NewItemHouse constructs an ItemHouse for the custom transactional MongoDB pipeline.
func NewItemHouse(payload *HousePayload) pkg.Item {
	item := &ItemHouse{}
	item.SetName(LianjiaHouse)
	item.SetItem(item)
	if payload != nil && payload.Document != nil {
		item.SetId(payload.Document.HouseID)
	}
	item.SetData(payload)
	return item
}
