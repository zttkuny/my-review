package data

import (
	"context"
	pb "review-b/api/review/v1"

	"review-b/internal/biz"

	"github.com/go-kratos/kratos/v2/log"
)

type greeterRepo struct {
	data *Data
	log  *log.Helper
}

// NewGreeterRepo .
func NewBusinessRepo(data *Data, logger log.Logger) biz.BusinessRepo {
	return &greeterRepo{
		data: data,
		log:  log.NewHelper(logger),
	}
}

func (r *greeterRepo) Reply(ctx context.Context, g *biz.ReplyParam) (int64, error) {

	r.log.WithContext(ctx).Infof("[data]Reply:%#v\n", g)
	reply, err := r.data.client.ReplyReview(ctx, &pb.ReplyReviewRequest{
		ReviewID:  g.ReviewID,
		StoreID:   g.StoreID,
		Content:   g.Content,
		PicInfo:   g.PicInfo,
		VideoInfo: g.VideoInfo,
	})
	if err != nil {
		return 0, err
	}
	return reply.ReplyID, nil
}
