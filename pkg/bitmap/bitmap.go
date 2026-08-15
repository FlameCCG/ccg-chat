package bitmap

type Bitmap struct {
	bits []byte // 字节数
	size int    // 位数
}

func NewBitmap(size int) *Bitmap {
	if size <= 0 {
		size = 250
	}
	return &Bitmap{
		bits: make([]byte, size),
		size: size * 8,
	}
}

func (b *Bitmap) Set(id string) {
	// bob
	// id在哪個bit
	idx := hash(id) % b.size // 3
	// 計算在哪個byte
	byteIdx := idx / 8 // 0
	// 計算在這個byte的哪個位置
	bitIdx := idx % 8 // 3
	//00000000 | 00001000 這樣就是00001000
	// 假如在第4位，第0個字節，第四個位置，就是：
	// 00001000 | 00010000 = 00011000
	// 从而就会叠加到原本的位元組上
	b.bits[byteIdx] |= 1 << uint(bitIdx)
}

func (b *Bitmap) IsSet(id string) bool {
	// bob
	// id在哪個bit
	idx := hash(id) % b.size // 3
	// 計算在哪個byte
	byteIdx := idx / 8 // 0
	// 計算在這個byte的哪個位置
	bitIdx := idx % 8 // 3
	//00001000 & 00001000 這樣就是00001000
	// 1 != 0  這樣就是true
	return (b.bits[byteIdx] & (1 << bitIdx)) != 0
}

func (b *Bitmap) Export() []byte {
	return b.bits
}

func Load(bits []byte) *Bitmap {
	if len(bits) == 0 {
		return NewBitmap(0)
	}
	return &Bitmap{
		bits: bits,
		size: len(bits) * 8,
	}
}

func IsBitmapEmpty(bits []byte) bool {
	for _, b := range bits {
		if b != 0 {
			return false
		}
	}
	return true
}

func hash(id string) int {
	// 使用BKDRHash算法计算id的哈希值
	seed := 131313
	hashId := 0
	for _, c := range id {
		hashId = hashId*seed + int(c)
	}
	return hashId & 0x7fffffff
}
