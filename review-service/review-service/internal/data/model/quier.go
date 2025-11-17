// dal/model/querier.go

package model

import "gorm.io/gen"

// 通过添加注释生成自定义方法

type Querier interface {
	// SELECT * FROM @@table WHERE review_id=@id
	GetByReviewID(id int64) (*gen.T, error) // 返回结构体和error

	// SELECT * FROM @@table WHERE order_id=@id
	GetByOrderID(id int64) (*gen.T, error) // 返回结构体和error

}
