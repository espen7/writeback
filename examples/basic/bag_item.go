package main

import (
	"fmt"

	"github.com/espen7/writeback/pkg/writeback"
)

//go:generate go run ../../cmd/dirtygen -type=BagItem

// ItemAttr demonstrates a zero-dependency encoding.BinaryMarshaler composite field.
type ItemAttr struct {
	Level int
	Bind  bool
}

// MarshalBinary implements encoding.BinaryMarshaler.
func (a *ItemAttr) MarshalBinary() ([]byte, error) {
	bind := byte(0)
	if a.Bind {
		bind = 1
	}
	return []byte{byte(a.Level), bind}, nil
}

// BagItem demonstrates composite primary keys (player_id, item_id) and codec:"binary".
//
//writeback:entity table=bag_item
type BagItem struct {
	playerID int64    `db:"player_id,pk"`
	itemID   int32    `db:"item_id,pk"`
	qty      int64    `db:"qty"`
	attr     ItemAttr `db:"attr" codec:"binary"`

	dirty writeback.BitSet
}

func (e *BagItem) String() string {
	return fmt.Sprintf("%s(qty=%d)", e.PrimaryKey(), e.qty)
}
