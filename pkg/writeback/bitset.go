package writeback

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"slices"
	"strings"
)

// BitSet 是支持任意列数（突破 64 列限制）的轻量脏位图。
// 仅在进程内使用，不持久化到数据库，表结构演进调整位号无兼容包袱。
type BitSet struct {
	words []uint64
}

// NewBitSet 创建可容纳至少 size 位的零值位图。
func NewBitSet(size int) BitSet {
	if size <= 0 {
		return BitSet{}
	}
	return BitSet{words: make([]uint64, (size+63)/64)}
}

// Set 将第 index 位标记为脏。
func (b *BitSet) Set(index int) {
	if index < 0 {
		panic(fmt.Sprintf("writeback: negative bit index %d", index))
	}
	wordIdx := index / 64
	if wordIdx >= len(b.words) {
		grown := make([]uint64, wordIdx+1)
		copy(grown, b.words)
		b.words = grown
	}
	b.words[wordIdx] |= uint64(1) << (index % 64)
}

// SetAll 将 [0, size) 全部标记为脏。
func (b *BitSet) SetAll(size int) {
	if size <= 0 {
		return
	}
	need := (size + 63) / 64
	if need > len(b.words) {
		grown := make([]uint64, need)
		copy(grown, b.words)
		b.words = grown
	}
	fullWords := size / 64
	for i := 0; i < fullWords; i++ {
		b.words[i] = ^uint64(0)
	}
	if rem := size % 64; rem > 0 {
		b.words[fullWords] = (uint64(1) << rem) - 1
	}
}

// Has 判断第 index 位是否已置脏。
func (b BitSet) Has(index int) bool {
	if index < 0 {
		return false
	}
	wordIdx := index / 64
	if wordIdx >= len(b.words) {
		return false
	}
	return b.words[wordIdx]&(uint64(1)<<(index%64)) != 0
}

// IsZero 判断是否没有任何脏位。
func (b BitSet) IsZero() bool {
	for _, w := range b.words {
		if w != 0 {
			return false
		}
	}
	return true
}

// Count 返回当前置脏的位数。
func (b BitSet) Count() int {
	total := 0
	for _, w := range b.words {
		for w != 0 {
			w &= w - 1
			total++
		}
	}
	return total
}

// Reset 清零所有脏位，保留底层切片容量以减少重复分配。
func (b *BitSet) Reset() {
	for i := range b.words {
		b.words[i] = 0
	}
}

// Clone 返回独立的深拷贝快照，防止提交后内存修改污染在途 Mutation。
func (b BitSet) Clone() BitSet {
	if b.IsZero() {
		return BitSet{}
	}
	return BitSet{words: slices.Clone(b.words)}
}

// Or 将 other 的脏位按位并入当前位图。
func (b *BitSet) Or(other BitSet) {
	if len(other.words) == 0 {
		return
	}
	if len(other.words) > len(b.words) {
		grown := make([]uint64, len(other.words))
		copy(grown, b.words)
		b.words = grown
	}
	for i, w := range other.words {
		b.words[i] |= w
	}
}

// Key 生成规范化的分桶键，去除尾部全零 word，确保不同容量但语义相同的位图落入同一桶。
func (b BitSet) Key() string {
	end := len(b.words)
	for end > 0 && b.words[end-1] == 0 {
		end--
	}
	if end == 0 {
		return "0"
	}
	var buf bytes.Buffer
	var raw [8]byte
	for i := 0; i < end; i++ {
		binary.LittleEndian.PutUint64(raw[:], b.words[i])
		buf.Write(raw[:])
	}
	return hex.EncodeToString(buf.Bytes())
}

// String 输出便于日志与调试查看的十六进制掩码（高位在前）。
func (b BitSet) String() string {
	end := len(b.words)
	for end > 0 && b.words[end-1] == 0 {
		end--
	}
	if end == 0 {
		return "0x0"
	}
	var sb strings.Builder
	sb.WriteString("0x")
	for i := end - 1; i >= 0; i-- {
		if i == end-1 {
			fmt.Fprintf(&sb, "%x", b.words[i])
		} else {
			fmt.Fprintf(&sb, "%016x", b.words[i])
		}
	}
	return sb.String()
}
