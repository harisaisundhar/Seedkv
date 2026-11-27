package engine

import (
	"bytes"
	"encoding/binary"
	"hash/fnv"
)

// Data block (LevelDB table_format): prefix-compressed entries, a restart
// point every 16 keys, then the restart offsets and count. key is the
// internal key; a restart forces shared = 0 so a reader can binary search.
const restartEvery = 16

type blockBuilder struct {
	buf      []byte
	restarts []uint32
	last     []byte
	n        int
}

func (b *blockBuilder) reset() { *b = blockBuilder{} }

func (b *blockBuilder) add(key, val []byte) {
	shared := 0
	if b.n%restartEvery != 0 {
		for shared < len(b.last) && shared < len(key) && b.last[shared] == key[shared] {
			shared++
		}
	} else {
		b.restarts = append(b.restarts, uint32(len(b.buf)))
	}
	var hdr [30]byte
	n := binary.PutUvarint(hdr[:], uint64(shared))
	n += binary.PutUvarint(hdr[n:], uint64(len(key)-shared))
	n += binary.PutUvarint(hdr[n:], uint64(len(val)))
	b.buf = append(b.buf, hdr[:n]...)
	b.buf = append(b.buf, key[shared:]...)
	b.buf = append(b.buf, val...)
	b.last = append(b.last[:0], key...)
	b.n++
}

func (b *blockBuilder) full() bool { return len(b.buf) >= 4<<10 }

// finish returns the block payload (entries + restart trailer).
func (b *blockBuilder) finish() []byte {
	for _, r := range b.restarts {
		var u [4]byte
		binary.LittleEndian.PutUint32(u[:], r)
		b.buf = append(b.buf, u[:]...)
	}
	var u [4]byte
	binary.LittleEndian.PutUint32(u[:], uint32(len(b.restarts)))
	return append(b.buf, u[:]...)
}

func blockTrailer(block []byte) (restarts []int, end int, ok bool) {
	if len(block) < 4 {
		return nil, 0, false
	}
	n := int(binary.LittleEndian.Uint32(block[len(block)-4:]))
	if n <= 0 || len(block) < 4+n*4 {
		return nil, 0, false
	}
	end = len(block) - 4 - n*4
	restarts = make([]int, n)
	for i := range restarts {
		restarts[i] = int(binary.LittleEndian.Uint32(block[end+4*i:]))
		if restarts[i] > end {
			return nil, 0, false
		}
	}
	return restarts, end, true
}

func readEntry(block []byte, off, end int, prev []byte) (key, val []byte, next int, ok bool) {
	if off >= end {
		return nil, nil, 0, false
	}
	shared, n1 := binary.Uvarint(block[off:end])
	if n1 <= 0 {
		return nil, nil, 0, false
	}
	unshared, n2 := binary.Uvarint(block[off+n1 : end])
	if n2 <= 0 {
		return nil, nil, 0, false
	}
	vlen, n3 := binary.Uvarint(block[off+n1+n2 : end])
	if n3 <= 0 {
		return nil, nil, 0, false
	}
	i := off + n1 + n2 + n3
	if int(shared) > len(prev) || i+int(unshared)+int(vlen) > end {
		return nil, nil, 0, false
	}
	key = make([]byte, 0, int(shared)+int(unshared))
	key = append(key, prev[:shared]...)
	key = append(key, block[i:i+int(unshared)]...)
	val = append([]byte(nil), block[i+int(unshared):i+int(unshared)+int(vlen)]...)
	return key, val, i + int(unshared) + int(vlen), true
}

// seekGE returns the first entry with key >= target.
func seekGE(block, target []byte) (key, val []byte, ok bool) {
	restarts, end, good := blockTrailer(block)
	if !good {
		return nil, nil, false
	}
	i := 0
	for lo, hi := 0, len(restarts)-1; lo <= hi; {
		mid := (lo + hi) / 2
		k, _, _, good := readEntry(block, restarts[mid], end, nil)
		if !good {
			return nil, nil, false
		}
		if bytes.Compare(k, target) <= 0 {
			i = mid
			lo = mid + 1
		} else {
			hi = mid - 1
		}
	}
	off := restarts[i]
	var prev []byte
	for off < end {
		k, v, next, good := readEntry(block, off, end, prev)
		if !good {
			return nil, nil, false
		}
		if bytes.Compare(k, target) >= 0 {
			return k, v, true
		}
		prev, off = k, next
	}
	return nil, nil, false
}

// Bloom filter: 10 bits per key, k = 7, double hashing (LevelDB bloom.cc).
// The last byte stores k. Hashing is fnv-1a, which is deterministic.
func bloomBuild(keys [][]byte) []byte {
	bits := len(keys) * 10
	if bits < 64 {
		bits = 64
	}
	n := (bits + 7) / 8
	f := make([]byte, n+1)
	f[n] = 7
	for _, k := range keys {
		h := fnv32(k)
		delta := (h >> 17) | (h << 15)
		for i := 0; i < 7; i++ {
			bit := h % uint32(bits)
			f[bit/8] |= 1 << (bit % 8)
			h += delta
		}
	}
	return f
}

func bloomMay(f, key []byte) bool {
	if len(f) < 2 {
		return true
	}
	k := int(f[len(f)-1])
	bits := (len(f) - 1) * 8
	h := fnv32(key)
	delta := (h >> 17) | (h << 15)
	for i := 0; i < k; i++ {
		bit := h % uint32(bits)
		if f[bit/8]&(1<<(bit%8)) == 0 {
			return false
		}
		h += delta
	}
	return true
}

func fnv32(b []byte) uint32 {
	h := fnv.New64a()
	h.Write(b)
	return uint32(h.Sum64())
}
