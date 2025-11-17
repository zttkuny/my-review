package biz

import (
	"context"

	"github.com/go-kratos/kratos/v2/log"
)

// Business is a Business model.
type ReplyParam struct {
	ReviewID  int64
	StoreID   int64
	Content   string
	PicInfo   string
	VideoInfo string
}

// BusinessRepo is a Greater repo.
type BusinessRepo interface {
	Reply(context.Context, *ReplyParam) (int64, error)
}

// BusinessUsecase is a Business usecase.
type BusinessUsecase struct {
	repo BusinessRepo
	log  *log.Helper
}

// NewBusinessUsecase new a Business usecase.
func NewBusinessUsecase(repo BusinessRepo, logger log.Logger) *BusinessUsecase {
	return &BusinessUsecase{repo: repo, log: log.NewHelper(logger)}
}

// CreateBusiness creates a Business, and returns the new Business.
func (uc *BusinessUsecase) Reply(ctx context.Context, reply *ReplyParam) (int64, error) {
	uc.log.WithContext(ctx).Infof("[biz] repo: %#v\n", *reply)

	return uc.repo.Reply(ctx, reply)
}
