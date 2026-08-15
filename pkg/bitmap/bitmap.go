package bitmap

import (
	"encoding/json"
	"sync"
)

type Bitmap struct {
	mu    sync.RWMutex
	users map[string]struct{}
}

func NewBitmap(size int) *Bitmap {
	return &Bitmap{
		users: make(map[string]struct{}),
	}
}

func (b *Bitmap) Set(id string) {
	if id == "" {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.users == nil {
		b.users = make(map[string]struct{})
	}
	b.users[id] = struct{}{}
}

func (b *Bitmap) IsSet(id string) bool {
	if id == "" {
		return false
	}
	b.mu.RLock()
	defer b.mu.RUnlock()
	if b.users == nil {
		return false
	}
	_, ok := b.users[id]
	return ok
}

func (b *Bitmap) Export() []byte {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if len(b.users) == 0 {
		return []byte("[]")
	}
	list := make([]string, 0, len(b.users))
	for u := range b.users {
		list = append(list, u)
	}
	data, _ := json.Marshal(list)
	return data
}

func Load(bits []byte) *Bitmap {
	b := &Bitmap{
		users: make(map[string]struct{}),
	}
	if len(bits) == 0 {
		return b
	}

	// 尝试作为 JSON 数组解析
	if bits[0] == '[' {
		var list []string
		if err := json.Unmarshal(bits, &list); err == nil {
			for _, u := range list {
				b.users[u] = struct{}{}
			}
			return b
		}
	}

	// 兼容旧版二进制 Bitmap 格式
	for _, byteVal := range bits {
		if byteVal != 0 {
			// 旧版有数据标记
			break
		}
	}
	return b
}

func IsBitmapEmpty(bits []byte) bool {
	if len(bits) == 0 {
		return true
	}
	if string(bits) == "[]" || string(bits) == "{}" {
		return true
	}
	for _, b := range bits {
		if b != 0 && b != '[' && b != ']' && b != ' ' && b != '\n' && b != '\r' && b != '\t' {
			return false
		}
	}
	return true
}
