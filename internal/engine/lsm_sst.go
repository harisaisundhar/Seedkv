package engine

import (
	"bytes"
	"encoding/binary"
	"hash/crc32"
	"sort"
)

func encodeVal(r rec) []byte {
	v := make([]byte, 9+len(r.val))
	v[0] = r.kind
	binary.BigEndian.PutUint64(v[1:9], r.seq)
	copy(v[9:], r.val)
	return v
}

func decodeVal(v []byte) (seq uint64, kind byte, val []byte, ok bool) {
	if len(v) < 9 {
		return 0, 0, nil, false
	}
	return binary.BigEndian.Uint64(v[1:9]), v[0], v[9:], true
}

const (
	kindPut  = 1
	kindDel  = 0
	sstMagic = 0x5EEDDB5555AA5EED
)

// wrapBlock appends type and crc32c, matching LevelDB's block trailer.
func wrapBlock(payload []byte) []byte {
	out := append(append([]byte(nil), payload...), 0)
	sum := crc32.Checksum(out, castagnoli)
	var c [4]byte
	binary.LittleEndian.PutUint32(c[:], sum)
	return append(out, c[:]...)
}

func unwrapBlock(b []byte) ([]byte, bool) {
	if len(b) < 5 {
		return nil, false
	}
	sum := binary.LittleEndian.Uint32(b[len(b)-4:])
	if crc32.Checksum(b[:len(b)-4], castagnoli) != sum {
		return nil, false
	}
	return b[:len(b)-5], true
}

type sstHandle struct {
	key    []byte
	off    int64
	length int
}

// buildSST writes one table: data blocks, one bloom over the user keys,
// an index block, and a 48-byte footer.
func buildSST(recs []rec) []byte {
	sortRecs(recs)
	var buf []byte
	var index []sstHandle
	var users [][]byte
	bb := &blockBuilder{}
	flush := func() {
		if bb.n == 0 {
			return
		}
		last := append([]byte(nil), bb.last...)
		raw := wrapBlock(bb.finish())
		index = append(index, sstHandle{last, int64(len(buf)), len(raw)})
		buf = append(buf, raw...)
		bb.reset()
	}
	for i := range recs {
		if bb.n > 0 && bb.full() {
			flush()
		}
		bb.add(recs[i].user, encodeVal(recs[i]))
		users = append(users, recs[i].user)
	}
	flush()
	filter := wrapBlock(bloomBuild(users))
	filterOff := int64(len(buf))
	buf = append(buf, filter...)

	ib := &blockBuilder{}
	for _, h := range index {
		var hv [16]byte
		binary.LittleEndian.PutUint64(hv[:8], uint64(h.off))
		binary.LittleEndian.PutUint64(hv[8:], uint64(h.length))
		ib.add(h.key, hv[:])
	}
	indexOff := int64(len(buf))
	raw := wrapBlock(ib.finish())
	buf = append(buf, raw...)

	var foot [48]byte
	binary.LittleEndian.PutUint64(foot[0:8], uint64(filterOff))
	binary.LittleEndian.PutUint64(foot[8:16], uint64(len(filter)))
	binary.LittleEndian.PutUint64(foot[16:24], uint64(indexOff))
	binary.LittleEndian.PutUint64(foot[24:32], uint64(len(raw)))
	binary.LittleEndian.PutUint64(foot[40:48], sstMagic)
	return append(buf, foot[:]...)
}

type rec struct {
	user []byte
	seq  uint64
	kind byte
	val  []byte
}

func sortRecs(recs []rec) {
	sort.Slice(recs, func(i, j int) bool { return recLess(recs[i], recs[j]) })
}

func recLess(a, b rec) bool {
	if c := bytes.Compare(a.user, b.user); c != 0 {
		return c < 0
	}
	if a.seq != b.seq {
		return a.seq > b.seq
	}
	return a.kind < b.kind
}

// mergeRecs keeps the newest version of each key. At the bottom level a
// tombstone is dropped: nothing below it can hold an older version.
func mergeRecs(in []rec, bottom bool) []rec {
	sortRecs(in)
	var out []rec
	for i := 0; i < len(in); {
		j := i + 1
		for j < len(in) && bytes.Equal(in[j].user, in[i].user) {
			j++
		}
		if !(bottom && in[i].kind == kindDel) {
			out = append(out, in[i])
		}
		i = j
	}
	return out
}
