package engine

import (
	"encoding/binary"
	"hash/crc32"
)

// A manifest is an append-only log of edits. Each record is
// u32 length | u32 crc32c | payload. A short or bad final record is a torn
// tail and is ignored; a bad record with bytes after it is corruption.
// CURRENT names the live manifest and is replaced atomically.
type edit struct {
	adds    []fileMeta
	dels    []fileRef
	flush   bool
	flushed uint64
	next    uint64
}

type fileMeta struct {
	level    int
	num      uint64
	size     int64
	smallest []byte
	largest  []byte
}

type fileRef struct {
	level int
	num   uint64
}

func encodeEdit(e edit) []byte {
	var p []byte
	p = appendUvarint(p, uint64(len(e.adds)))
	for _, a := range e.adds {
		p = append(p, byte(a.level))
		p = putU64(p, a.num)
		p = putU64(p, uint64(a.size))
		p = putBytes(p, a.smallest)
		p = putBytes(p, a.largest)
	}
	p = appendUvarint(p, uint64(len(e.dels)))
	for _, d := range e.dels {
		p = append(p, byte(d.level))
		p = putU64(p, d.num)
	}
	flags := byte(0)
	if e.flush {
		flags |= 1
	}
	if e.next != 0 {
		flags |= 2
	}
	p = append(p, flags)
	if e.flush {
		p = putU64(p, e.flushed)
	}
	if e.next != 0 {
		p = putU64(p, e.next)
	}
	sum := crc32.Checksum(p, castagnoli)
	var hdr [8]byte
	binary.LittleEndian.PutUint32(hdr[0:4], uint32(len(p)))
	binary.LittleEndian.PutUint32(hdr[4:8], sum)
	return append(hdr[:], p...)
}

func decodeEdits(data []byte) ([]edit, error) {
	var out []edit
	for len(data) > 0 {
		if len(data) < 8 {
			return out, nil
		}
		n := int(binary.LittleEndian.Uint32(data[0:4]))
		sum := binary.LittleEndian.Uint32(data[4:8])
		if 8+n > len(data) {
			return out, nil
		}
		p := data[8 : 8+n]
		if crc32.Checksum(p, castagnoli) != sum {
			if 8+n < len(data) {
				return nil, ErrCorrupt
			}
			return out, nil
		}
		e, ok := decodeEdit(p)
		if !ok {
			return nil, ErrCorrupt
		}
		out = append(out, e)
		data = data[8+n:]
	}
	return out, nil
}

func decodeEdit(p []byte) (edit, bool) {
	var e edit
	n, p, ok := takeUvarint(p)
	if !ok {
		return e, false
	}
	for i := uint64(0); i < n; i++ {
		if len(p) < 1+8+8 {
			return e, false
		}
		a := fileMeta{level: int(p[0]), num: binary.LittleEndian.Uint64(p[1:9])}
		a.size = int64(binary.LittleEndian.Uint64(p[9:17]))
		p = p[17:]
		if a.smallest, p, ok = takeBytes(p); !ok {
			return e, false
		}
		if a.largest, p, ok = takeBytes(p); !ok {
			return e, false
		}
		e.adds = append(e.adds, a)
	}
	if n, p, ok = takeUvarint(p); !ok {
		return e, false
	}
	for i := uint64(0); i < n; i++ {
		if len(p) < 9 {
			return e, false
		}
		e.dels = append(e.dels, fileRef{int(p[0]), binary.LittleEndian.Uint64(p[1:9])})
		p = p[9:]
	}
	if len(p) < 1 {
		return e, false
	}
	flags := p[0]
	p = p[1:]
	if flags&1 != 0 {
		if len(p) < 8 {
			return e, false
		}
		e.flush, e.flushed = true, binary.LittleEndian.Uint64(p[:8])
		p = p[8:]
	}
	if flags&2 != 0 {
		if len(p) < 8 {
			return e, false
		}
		e.next = binary.LittleEndian.Uint64(p[:8])
	}
	return e, true
}

func appendUvarint(p []byte, v uint64) []byte {
	var b [10]byte
	n := binary.PutUvarint(b[:], v)
	return append(p, b[:n]...)
}

func putU64(p []byte, v uint64) []byte {
	var b [8]byte
	binary.LittleEndian.PutUint64(b[:], v)
	return append(p, b[:]...)
}

func putBytes(p, b []byte) []byte { return append(appendUvarint(p, uint64(len(b))), b...) }

func takeUvarint(p []byte) (uint64, []byte, bool) {
	v, n := binary.Uvarint(p)
	if n <= 0 {
		return 0, nil, false
	}
	return v, p[n:], true
}

func takeBytes(p []byte) ([]byte, []byte, bool) {
	n, rest, ok := takeUvarint(p)
	if !ok || uint64(len(rest)) < n {
		return nil, nil, false
	}
	return append([]byte(nil), rest[:n]...), rest[n:], true
}
