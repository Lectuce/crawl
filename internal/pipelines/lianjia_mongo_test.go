package pipelines

import (
	"testing"

	customItems "github.com/lizongying/go-crawler-example/internal/items"
	"github.com/lizongying/go-crawler-example/internal/lianjia"
)

func TestValidateHouseDocument(t *testing.T) {
	valid := &lianjia.HouseDocument{
		Source:   "lianjia",
		CityCode: "nn",
		HouseID:  "105123081462",
		Title:    "test title",
		Price:    lianjia.HousePrice{TotalCNY: 415000, UnitCNY: 4463},
	}
	if err := validateHouseDocument(valid); err != nil {
		t.Fatalf("expected valid document, got %v", err)
	}

	invalidPrice := *valid
	invalidPrice.Price.TotalCNY = 0
	if err := validateHouseDocument(&invalidPrice); err == nil {
		t.Fatalf("expected error for TotalCNY=0")
	}

	invalidID := *valid
	invalidID.HouseID = ""
	if err := validateHouseDocument(&invalidID); err == nil {
		t.Fatalf("expected error for empty HouseID")
	}

	item := customItems.NewItemHouse(&customItems.HousePayload{Document: valid})
	if item.Name() != customItems.LianjiaHouse || item.Id() != "105123081462" {
		t.Fatalf("unexpected ItemHouse metadata: name=%s id=%v", item.Name(), item.Id())
	}
}
