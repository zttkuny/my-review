package data

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/elastic/go-elasticsearch/v8/typedapi/types"
	"github.com/redis/go-redis/v9"
	"golang.org/x/sync/singleflight"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
	"review-service/internal/data/model"
	"review-service/internal/data/query"
	"review-service/pkg/snowflake"
	"strconv"
	"strings"
	"time"

	"review-service/internal/biz"

	"github.com/go-kratos/kratos/v2/log"
)

type ReviewRepo struct {
	data *Data
	log  *log.Helper
}

// NewReviewRepo .
func NewReviewRepo(data *Data, logger log.Logger) biz.ReviewRepo {
	return &ReviewRepo{
		data: data,
		log:  log.NewHelper(logger),
	}
}

func (r *ReviewRepo) Save(ctx context.Context, g *model.ReviewInfo) (*model.ReviewInfo, error) {
	if err := r.data.query.ReviewInfo.WithContext(ctx).Create(g); err != nil {
		r.log.Error(err)
		return nil, err
	}
	return g, nil
}

func (r *ReviewRepo) Update(ctx context.Context, g *model.ReviewInfo) (*model.ReviewInfo, error) {
	return g, nil
}

func (r *ReviewRepo) FindByID(context.Context, int64) (*model.ReviewInfo, error) {
	return nil, nil
}

func (r *ReviewRepo) ListByHello(context.Context, string) ([]*model.ReviewInfo, error) {
	return nil, nil
}

func (r *ReviewRepo) ListAll(context.Context) ([]*model.ReviewInfo, error) {
	return nil, nil
}

func (r *ReviewRepo) GetReviewByOrderID(ctx context.Context, orderID int64) ([]*model.ReviewInfo, error) {
	reviews, err := r.data.query.ReviewInfo.WithContext(ctx).
		Where(r.data.query.ReviewInfo.OrderID.
			Eq(orderID)).
		Find()
	if err != nil {
		return nil, err
	}
	return reviews, nil
}

// 保存评价回复
func (r *ReviewRepo) SaveReviewReply(ctx context.Context, relpy *model.ReviewReplyInfo) (*model.ReviewReplyInfo, error) {
	// 1.1.数据合法性校验，已经回复的评价不能再回复
	review, err := r.data.query.ReviewInfo.WithContext(ctx).GetByReviewID(relpy.ReviewID)
	if err != nil {
		return nil, err
	}
	if review.HasReply == 1 {
		return nil, errors.New("评价已经回复了，不能再回复了")
	}

	//2.2 越权校验，商家只能回复自己的评价
	if review.StoreID != relpy.StoreID {
		return nil, errors.New("商家不能回复其它店铺的评价")
	}

	if err := r.data.query.Transaction(func(tx *query.Query) error {
		//回复表插入一条数据
		if err := tx.ReviewReplyInfo.WithContext(ctx).Save(relpy); err != nil {
			r.log.WithContext(ctx).Errorf("save review reply error: %v", err)
			return err
		}

		// 更新评价表中的HasReply标记
		if _, err := tx.ReviewInfo.WithContext(ctx).
			Where(tx.ReviewInfo.ReviewID.Eq(relpy.ReviewID)).
			Update(tx.ReviewInfo.HasReply, 1); err != nil {
			return err
		}
		return nil
	}); err != nil {
		return nil, err
	}

	return relpy, nil
}

// 商家端可以申诉评价
func (r *ReviewRepo) AppealReview(ctx context.Context, param *biz.AppealParam) (*model.ReviewAppealInfo, error) {
	// 1.先查看该评价是否已经存在申诉或者虽然已经申诉但是还在待审核状态
	ret, err := r.data.query.ReviewAppealInfo.
		WithContext(ctx).
		Where(query.ReviewAppealInfo.ReviewID.Eq(param.ReviewID), //
			query.ReviewAppealInfo.StoreID.Eq(param.StoreID), // 防止水平越权
		).
		First()
	r.log.Debugf("ret: %#v \nerr:%#v\n", ret, err)
	if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) { //如果出现错误且不是数据不存在
		return nil, err
	}

	if ret != nil && ret.Status > 10 { // 申诉存在且状态已经不是待审核状态了
		return nil, errors.New("申诉存在已经不是待审核状态，无法再重新申诉")
	}

	appeal := &model.ReviewAppealInfo{ //申诉存在则更新申诉或者创建申诉
		ReviewID:  param.ReviewID,
		StoreID:   param.StoreID,
		Status:    10,
		Reason:    param.Reason,
		Content:   param.Content,
		PicInfo:   param.PicInfo,
		VideoInfo: param.VideoInfo,
	}
	// 申诉存在则复用AppealID，否则用雪花算法自己生成
	if ret != nil {
		appeal.AppealID = ret.AppealID
	} else {
		appeal.AppealID = snowflake.GenID()
	}

	// 执行插入语句，如果指定的唯一键冲突则执行更新语句
	err = query.ReviewAppealInfo.WithContext(ctx).
		Clauses(clause.OnConflict{
			Columns: []clause.Column{{Name: "review_id"}},
			DoUpdates: clause.Assignments(map[string]interface{}{
				"status":     appeal.Status,
				"content":    appeal.Content,
				"reason":     appeal.Reason,
				"pic_info":   appeal.PicInfo,
				"video_info": appeal.VideoInfo,
			}),
		}).Create(appeal)
	if err != nil {
		return nil, err
	}
	return appeal, err
}

var g singleflight.Group

// 运营端对商家的申诉进行审核，审核通过会隐藏该评价
func (r *ReviewRepo) AuditAppeal(ctx context.Context, param *biz.AuditAppealParam) error {
	// 如果审核通过需要同时修改评价表和申诉表，通过事务保证原子性
	return r.data.query.Transaction(func(tx *query.Query) error {
		// 先修改申诉表
		_, err := tx.ReviewAppealInfo.WithContext(ctx).Debug().
			Where(tx.ReviewAppealInfo.AppealID.Eq(param.AppealID)).
			Updates(map[string]interface{}{
				"status":  param.Status,
				"op_user": param.OpUser,
			}) //修改状态
		if err != nil {
			return err
		}

		// 如果修改的状态是通过，需要隐藏评价
		if param.Status == 20 {
			_, err := tx.ReviewInfo.WithContext(ctx).
				Where(tx.ReviewInfo.ReviewID.Eq(param.ReviewID)).
				Update(tx.ReviewInfo.Status, 40) //修改为隐藏状态
			if err != nil {
				return err
			}
		}
		return nil
	})
}

func (r *ReviewRepo) ListReviewByStoreID(ctx context.Context, storeID int64, page, size int32) ([]*biz.MyReviewInfo, error) {
	// 通过ES去搜索，不再直接去查mysql
	res, err := r.data.es.Search().
		Index("review").
		From(int((page - 1) * size)).
		Size(int(size)).
		Query(&types.Query{
			Bool: &types.BoolQuery{
				Filter: []types.Query{
					{
						Term: map[string]types.TermQuery{
							"store_id": {Value: storeID},
						},
					},
				},
			},
		}).Do(ctx)
	if err != nil {
		return nil, err
	}

	fmt.Printf("查询到的数据是：%#v\n", res.Hits.Hits)

	reviews := make([]*biz.MyReviewInfo, 0, res.Hits.Total.Value)

	// 将数据反序列化到结构体中
	for _, v := range res.Hits.Hits {
		tmp := &biz.MyReviewInfo{}
		if err := json.Unmarshal(v.Source_, tmp); err != nil {
			r.log.Errorf("Unmarshal err: %v", err)
			return nil, err
		}
		reviews = append(reviews, tmp)
	}
	return reviews, nil
}

func (r *ReviewRepo) getData(ctx context.Context, orderID int64, page, size int32) ([]*biz.MyReviewInfo, error) {
	data, err := r.getDataBySingleFlight(ctx, orderID, page, size)
	if err != nil {
		return nil, err
	}

	// 反序列化二进制数据
	hmp := new(types.HitsMetadata)
	if err := json.Unmarshal(data, hmp); err != nil {
		return nil, err
	}

	reviews := make([]*biz.MyReviewInfo, 0, hmp.Total.Value)

	// 将数据反序列化到结构体中
	for _, v := range hmp.Hits {
		tmp := &biz.MyReviewInfo{}
		if err := json.Unmarshal(v.Source_, tmp); err != nil {
			r.log.Errorf("Unmarshal err: %v", err)
			return nil, err
		}
		reviews = append(reviews, tmp)
	}
	return reviews, nil
}

// 增加redis缓存
func (r *ReviewRepo) getDataBySingleFlight(ctx context.Context, storeID int64, page, size int32) ([]byte, error) {
	key := fmt.Sprintf("%s:%d:%d:%d", "review", storeID, page, size)
	v, err, _ := g.Do(key, func() (interface{}, error) {
		// 1.先查询缓存
		// 2.如果缓存没有命中再查询Es
		// 3.通过singleflight合并并发重复请求，使得查询重复数据的请求合并为一条

		b, err := r.getDataFromCache(ctx, key)

		// 如果缓存不为空，直接返回
		if err == nil {
			return b, nil
		}
		if err != nil {
			if errors.Is(err, redis.Nil) {
				// 如果缓存为空的话，查询Es
				b, err := r.getDataFromEs(ctx, key)
				if err != nil {
					return nil, err
				}
				//设置缓存
				if err := r.setCache(ctx, key, b); err != nil {
					return nil, err
				}
				return b, nil
			}
		}
		return nil, nil
	})
	if err != nil {
		return nil, err
	}
	return v.([]byte), nil
}

func (r *ReviewRepo) getDataFromCache(ctx context.Context, key string) ([]byte, error) {
	res, err := r.data.redis.Get(ctx, key).Bytes()
	if err != nil {
		return nil, err
	}
	return res, nil
}

func (r *ReviewRepo) getDataFromEs(ctx context.Context, key string) ([]byte, error) {
	value := strings.Split(key, ":")
	index := value[0]
	storeID, err := strconv.Atoi(value[1])
	if err != nil {
		return nil, err
	}

	page, err := strconv.Atoi(value[2])
	if err != nil {
		return nil, err
	}

	size, err := strconv.Atoi(value[2])
	if err != nil {
		return nil, err
	}

	res, err := r.data.es.Search().Index(index).
		From((page - 1) * size).
		Size(size).Query(
		&types.Query{
			Bool: &types.BoolQuery{
				Filter: []types.Query{
					{
						Term: map[string]types.TermQuery{
							"store_id": {Value: storeID},
						},
					},
				},
			},
		}).Do(ctx)
	if err != nil {
		return nil, err
	}
	return json.Marshal(res.Hits)
}

// 缓存失效的时候设置缓存
func (r *ReviewRepo) setCache(ctx context.Context, key string, data []byte) error {
	if err := r.data.redis.Set(ctx, key, data, time.Second*10).Err(); err != nil {
		return err
	}
	return nil
}
