package job

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/elastic/go-elasticsearch/v8"
	"github.com/go-kratos/kratos/v2/errors"
	"github.com/go-kratos/kratos/v2/log"
	"github.com/google/wire"
	"github.com/segmentio/kafka-go"
	"review-job/internal/conf"
)

// review-job作用，自动读取kafka中的消息然后写入elasticsearch

// ProviderSet is data providers.
var ProviderSet = wire.NewSet(NewReader, NewEs, NewJobWorker)

// 执行job的结构体，实现了transport.Server接口
type JobWorker struct {
	Reader *kafka.Reader
	Es     Es
	log    *log.Helper
}

type Es struct {
	Client *elasticsearch.TypedClient
	index  string
}

// Msg 定义kafka中接收到的数据
type Msg struct {
	Type     string                   `json:"type"`
	Database string                   `json:"database"`
	Table    string                   `json:"table"`
	Data     []map[string]interface{} `json:"data"`
	IsDdl    bool                     `json:"isDdl"`
}

func NewJobWorker(reader *kafka.Reader, es *Es, log1 log.Logger) *JobWorker {
	return &JobWorker{
		Reader: reader,
		Es:     *es,
		log:    log.NewHelper(log1),
	}
}

func NewReader(conf *conf.Kafka) *kafka.Reader {
	return kafka.NewReader(kafka.ReaderConfig{
		Brokers: conf.Brokers,
		Topic:   conf.Topic,
		GroupID: conf.GetGroupId(),
	})
}
func NewEs(conf *conf.Elastisearch) (*Es, error) {
	client, err := elasticsearch.NewTypedClient(elasticsearch.Config{
		Addresses: conf.Addresses,
	})
	if err != nil {
		return nil, err
	}
	return &Es{
		Client: client,
		index:  conf.Index,
	}, nil
}

// 用来启动job worker服务
func (jw *JobWorker) Start(ctx context.Context) error {
	jw.log.Infof("start job worker")
	// 接收消息
	for {
		m, err := jw.Reader.ReadMessage(context.Background())
		if errors.Is(err, context.Canceled) {
			return nil
		}

		if err != nil {
			break
		}
		fmt.Printf("message at topic/partition/offset %v/%v/%v: %s = %s\n", m.Topic, m.Partition, m.Offset, string(m.Key), string(m.Value))

		// 实际业务中，可能还需要从多个表中拼接数据

		// 将从kafka读取到的消息写入elasticsearch中
		mes := new(Msg)
		if err := json.Unmarshal(m.Value, mes); err != nil {
			jw.log.Errorf("json.Unmarshal msg err:%v", err)
			continue
		}

		if mes.Type == "INSERT" {
			for ids := range mes.Data {
				if err := jw.indexDocument(mes.Data[ids]); err != nil {
					return err
				}
			}

		} else {
			for ids := range mes.Data {
				if err := jw.updateDocument(mes.Data[ids]); err != nil {
					return err
				}
			}
		}

	}
	return nil
}

// 用来停止jobWorker服务
func (jw *JobWorker) Stop(ctx context.Context) error {
	jw.log.Infof("stop job worker")
	if err := jw.Reader.Close(); err != nil {
		return err
	}
	return nil
}

// 创建文档
// indexDocument 索引文档
func (jw *JobWorker) indexDocument(data map[string]interface{}) error {
	// 定义 document 结构体对象
	reviewid, ok := data["review_id"].(string)
	if !ok {
		return errors.New(500, "", "data[\"review_id\"]读取错误")
	}

	// 添加文档
	resp, err := jw.Es.Client.Index(jw.Es.index).
		Id(reviewid).
		Document(data).
		Do(context.Background())
	if err != nil {
		fmt.Printf("indexing document failed, err:%v\n", err)
		return err
	}
	fmt.Printf("result:%#v\n", resp.Result)
	return nil
}

// 更新文档
// updateDocument 更新文档
func (jw *JobWorker) updateDocument(data map[string]interface{}) error {
	review_id, ok := data["review_id"].(string)
	if !ok {
		return errors.New(404, "", "data[\"review_id\"].(string)失败")
	}

	resp, err := jw.Es.Client.Update(jw.Es.index, review_id).
		Doc(data). // 使用map更新变量
		Do(context.Background())
	if err != nil {
		fmt.Printf("update document failed, err:%v\n", err)
		return err
	}
	fmt.Printf("result:%v\n", resp.Result)
	return nil
}
