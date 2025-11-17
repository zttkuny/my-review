package biz

import (
	"context"
	"fmt"
	"review-service/internal/data/model"
	"review-service/pkg/snowflake"
	"strings"
	"time"

	oerrors "errors"
	"github.com/go-kratos/kratos/v2/log"
	v1 "review-service/api/review/v1"
)

// ReviewRepo 对data层提出的数据库操作要求
type ReviewRepo interface {
	Save(context.Context, *model.ReviewInfo) (*model.ReviewInfo, error)
	Update(context.Context, *model.ReviewInfo) (*model.ReviewInfo, error)
	FindByID(context.Context, int64) (*model.ReviewInfo, error)
	ListByHello(context.Context, string) ([]*model.ReviewInfo, error)
	ListAll(context.Context) ([]*model.ReviewInfo, error)
	GetReviewByOrderID(context.Context, int64) ([]*model.ReviewInfo, error)
	SaveReviewReply(context.Context, *model.ReviewReplyInfo) (*model.ReviewReplyInfo, error)
	AppealReview(ctx context.Context, param *AppealParam) (*model.ReviewAppealInfo, error)
	AuditAppeal(context.Context, *AuditAppealParam) error
	ListReviewByStoreID(ctx context.Context, storeID int64, page, size int32) ([]*MyReviewInfo, error)
}

// ReviewUsecase is a Review usecase.
type ReviewUsecase struct {
	repo ReviewRepo
	log  *log.Helper
}

// NewReviewUsecase new a Review usecase.
func NewReviewUsecase(repo ReviewRepo, logger log.Logger) *ReviewUsecase {
	return &ReviewUsecase{repo: repo, log: log.NewHelper(logger)}
}

// CreateReview creates a Review, and returns the new Review.
func (uc *ReviewUsecase) CreateReview(ctx context.Context, review *model.ReviewInfo) (*model.ReviewInfo, error) {

	uc.log.WithContext(ctx).Debugf("[biz] CreateReview, req:%v", review)
	// 1、数据校验
	//1.1 参数基础校验：正常来说不应该放在这一层，你在上一层或者框架层都应该能拦住（通过validate插件
	// 1.2 参数业务校验：带业务逻辑的参数校验，比如已经评价过的订单不能再创建评价
	reviews, err := uc.repo.GetReviewByOrderID(ctx, review.OrderID)
	if err != nil {
		return nil, oerrors.New("根据ID获取订单失败")
	}
	if len(reviews) > 0 {
		// 已经评价过
		fmt.Printf("订单已评价, len(reviews):%d\n", len(reviews))
		fmt.Errorf("订单:%d已评价", review.OrderID)
		return nil, v1.ErrorOrderReviewed("订单已经重复提交了")
	}
	// 2、生成review ID
	// 这里可以使用雪花算法自己生成
	// 也可以直接接入公司内部的分布式ID生成服务（前提是公司内部有这种服务）
	review.ReviewID = snowflake.GenID()
	// 3、查询订单和商品快照信息
	// 实际业务场景下就需要查询订单服务和商家服务（比如说通过RPC调用订单服务和商家服务）

	return uc.repo.Save(ctx, review)
}

// 回复评价的相关业务逻辑函数
func (uc *ReviewUsecase) CreateReply(ctx context.Context, review *model.ReviewReplyInfo) (*model.ReviewReplyInfo, error) {
	return uc.repo.SaveReviewReply(ctx, review)
}

// 商家申诉评价
func (uc *ReviewUsecase) AppealReview(ctx context.Context, param *AppealParam) (*model.ReviewAppealInfo, error) {
	return uc.repo.AppealReview(ctx, param)
}

// AuditAppeal 审核申诉
func (uc ReviewUsecase) AuditAppeal(ctx context.Context, param *AuditAppealParam) error {
	uc.log.WithContext(ctx).Debugf("[biz] AuditAppeal param:%v", param)
	return uc.repo.AuditAppeal(ctx, param)
}

// 按照商家id分页查询
func (uc *ReviewUsecase) ListReviewByOrderID(ctx context.Context, storeID int64, page, size int32) ([]*MyReviewInfo, error) {
	return uc.repo.ListReviewByStoreID(ctx, storeID, page, size)
}

type MyReviewInfo struct {
	*model.ReviewInfo
	CreateAt     MyTime `json:"create_at"` // 创建时间
	UpdateAt     MyTime `json:"update_at"` // 创建时间
	Anonymous    int32  `json:"anonymous,string"`
	Score        int32  `json:"score,string"`
	ServiceScore int32  `json:"service_score,string"`
	ExpressScore int32  `json:"express_score,string"`
	HasMedia     int32  `json:"has_media,string"`
	Status       int32  `json:"status,string"`
	IsDefault    int32  `json:"is_default,string"`
	HasReply     int32  `json:"has_reply,string"`
	ID           int64  `json:"id,string"`
	Version      int32  `json:"version,string"`
	ReviewID     int64  `json:"review_id,string"`
	OrderID      int64  `json:"order_id,string"`
	SkuID        int64  `json:"sku_id,string"`
	SpuID        int64  `json:"spu_id,string"`
	StoreID      int64  `json:"store_id,string"`
	UserID       int64  `json:"user_id,string"`
}

type MyTime time.Time

// json.Unmarshal的时候会自动调用对应字段的UnmarshalJSON
func (t *MyTime) UnmarshalJSON(data []byte) error {
	// data = "\"2023-12-17 14:20:18\""
	s := strings.Trim(string(data), `"`)
	tmp, err := time.Parse(time.DateTime, s)
	if err != nil {
		return err
	}
	*t = MyTime(tmp)
	return nil
}
