package data

import (
	"context"
	"fmt"
	consul "github.com/go-kratos/kratos/contrib/registry/consul/v2"
	"github.com/go-kratos/kratos/v2/log"
	"github.com/go-kratos/kratos/v2/middleware/recovery"
	"github.com/go-kratos/kratos/v2/middleware/validate"
	"github.com/go-kratos/kratos/v2/registry"
	"github.com/go-kratos/kratos/v2/transport/grpc"
	"github.com/google/wire"
	"github.com/hashicorp/consul/api"
	pb "review-b/api/review/v1"
	"review-b/internal/conf"
)

// ProviderSet is data providers.
var ProviderSet = wire.NewSet(NewData, NewBusinessRepo, NewClient, NewDiscovery)

// Data .
type Data struct {
	// TODO wrapped database client
	//  在service端嵌入的是db或者query对象进行数据库操作
	// 嵌入grpc client调用service端的grpc方法
	client pb.ReviewClient
	log    *log.Helper
}

// NewData .
func NewData(client pb.ReviewClient, logger log.Logger) (*Data, func(), error) {

	cleanup := func() {
		log.NewHelper(logger).Info("closing the data resources")
	}
	return &Data{client: client, log: log.NewHelper(logger)}, cleanup, nil
}

func NewClient(discovery registry.Discovery) (pb.ReviewClient, error) {
	conn, err := grpc.DialInsecure(
		context.Background(),
		grpc.WithEndpoint("discovery:///review-service"),
		grpc.WithMiddleware(
			recovery.Recovery(),
			validate.Validator(),
		),
		grpc.WithDiscovery(discovery),
	)
	if err != nil {
		return nil, err
	}
	fmt.Printf("服务发现成功\n")
	return pb.NewReviewClient(conn), nil
}

func NewDiscovery(conf *conf.Consul) (registry.Discovery, error) {
	config := api.DefaultConfig()
	config.Address = conf.Address
	config.Scheme = conf.Scheme

	client, err := api.NewClient(config)
	if err != nil {
		return nil, err
	}
	// new dis with consul client
	return consul.New(client), nil
}
