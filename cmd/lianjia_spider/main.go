package main

import (
	"github.com/lizongying/go-crawler-example/internal/spiders/lianjia_spider"
	"github.com/lizongying/go-crawler/pkg/app"
)

// go run cmd/lianjia_spider/*.go -c configs/lianjia.yml -n lianjia -f RunCrawl -m once
// go run cmd/lianjia_spider/*.go -c configs/lianjia.yml -n lianjia -f Replay -m once
func main() {
	app.NewApp(
		lianjia_spider.NewSpider,
	).Run()
}
