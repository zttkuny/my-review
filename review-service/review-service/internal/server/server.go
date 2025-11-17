package server

import (
	consul "github.com/go-kratos/kratos/contrib/registry/consul/v2"
	"github.com/go-kratos/kratos/v2/registry"
	"github.com/google/wire"
	"github.com/hashicorp/consul/api"
	"review-service/internal/conf"
)

// ProviderSet is server providers.
var ProviderSet = wire.NewSet(NewGRPCServer, NewHTTPServer, NewRegistry)

// 创建一个consul注册实例
func NewRegistry(conf *conf.Consul) (registry.Registrar, error) {
	config := api.DefaultConfig()
	config.Address = conf.Address
	config.Scheme = conf.Scheme
	cli, err := api.NewClient(config)
	if err != nil {
		return nil, err
	}
	return consul.New(cli, consul.WithHealthCheck(true)), nil
}
