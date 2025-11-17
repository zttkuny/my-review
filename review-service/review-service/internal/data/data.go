package data

import (
	"github.com/elastic/go-elasticsearch/v8"
	"github.com/go-kratos/kratos/v2/log"
	"github.com/google/wire"
	"github.com/redis/go-redis/v9"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"review-service/internal/conf"
	"review-service/internal/data/query"
)

// ProviderSet is data providers.
var ProviderSet = wire.NewSet(NewData, NewReviewRepo, NewDB, NewEsClient, NewRedisClient)

// Data .
type Data struct {
	// TODO wrapped database client
	query *query.Query
	log   *log.Helper
	es    *elasticsearch.TypedClient
	redis *redis.Client
}

// NewData .
func NewData(db *gorm.DB, logger log.Logger, client *elasticsearch.TypedClient, redis *redis.Client) (*Data, func(), error) {
	cleanup := func() {
		log.NewHelper(logger).Info("closing the data resources")
	}
	// 为生成的query代码指定数据库对象
	query.SetDefault(db)

	return &Data{query: query.Q, log: log.NewHelper(logger), es: client, redis: redis}, cleanup, nil
}

// 创建一个数据库连接对象
func NewDB(c *conf.Data) (*gorm.DB, error) {
	return gorm.Open(mysql.Open(c.Database.Source), &gorm.Config{})
}

// 创建一个elasticsearch客户端
func NewEsClient(conf *conf.Elasticsearch) (*elasticsearch.TypedClient, error) {
	config := elasticsearch.Config{Addresses: conf.Addresses}
	client, err := elasticsearch.NewTypedClient(config)
	if err != nil {
		return nil, err
	}
	return client, nil
}

// 创建一个redis客户端
func NewRedisClient(conf *conf.Data_Redis) *redis.Client {
	return redis.NewClient(&redis.Options{
		Addr:         conf.Addr,
		Password:     "", // 密码
		DB:           0,  // 数据库
		PoolSize:     20,
		WriteTimeout: conf.GetWriteTimeout().AsDuration(),
		ReadTimeout:  conf.ReadTimeout.AsDuration(),
	})
}
