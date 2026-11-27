package logstore

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"

	"github.com/harisaisundhar/seedkv/internal/raft"
)

// On-disk layout, all little-endian:
//
//	dir/hardstate.0, dir/hardstate.1   two 512-byte slots; the valid one with the higher seq wins
//	dir/logmeta                        (index, term) of the entry just before FirstIndex
//	dir/wal/<first index, 20 digits>.seg
//
// Segment header (32 bytes):
//
//	0:8 "SEEDLOG1" | 8:4 version=1 | 12:4 reserved | 16:8 firstIndex | 24:4 crc32c(0:24) | 28:4 reserved
//
// Record (8-byte aligned; 16-byte header, payload, zero padding):
//
//	0:4 magic 0x5EED10C5 | 4:1 type=1 | 5:3 reserved | 8:4 payload length | 12:4 crc32c(4:12 ++ payload)
//	payload: term u64 | index u64 | entry type u8 | data
const (
	segMagic    = "SEEDLOG1"
	segHeader   = 32
	recMagic    = 0x5EED10C5
	recHeader   = 16
	recEntry    = 1
	maxRecord   = 64 << 20
	hsMagic     = "SEEDHS01"
	hsSlot      = 512
	hsBody      = 32
	metaMagic   = "SEEDLM01"
	metaSize    = 28
	segmentDir  = "wal"
	defaultSize = 64 << 20
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

func segName(first uint64) string { return fmt.Sprintf("%s/%020d.seg", segmentDir, first) }

func encodeSegHeader(first uint64) []byte {
	b := make([]byte, segHeader)
	copy(b, segMagic)
	binary.LittleEndian.PutUint32(b[8:], 1)
	binary.LittleEndian.PutUint64(b[16:], first)
	binary.LittleEndian.PutUint32(b[24:], crc32.Checksum(b[:24], castagnoli))
	return b
}

func decodeSegHeader(b []byte) (uint64, bool) {
	if len(b) < segHeader || string(b[:8]) != segMagic || binary.LittleEndian.Uint32(b[8:]) != 1 {
		return 0, false
	}
	if binary.LittleEndian.Uint32(b[24:]) != crc32.Checksum(b[:24], castagnoli) {
		return 0, false
	}
	return binary.LittleEndian.Uint64(b[16:]), true
}

func padded(n int) int { return (n + 7) &^ 7 }

func encodeRecord(e raft.Entry) []byte {
	plen := 17 + len(e.Data)
	b := make([]byte, recHeader+padded(plen))
	binary.LittleEndian.PutUint32(b[0:], recMagic)
	b[4] = recEntry
	binary.LittleEndian.PutUint32(b[8:], uint32(plen))
	p := b[recHeader:]
	binary.LittleEndian.PutUint64(p[0:], e.Term)
	binary.LittleEndian.PutUint64(p[8:], e.Index)
	p[16] = e.Type
	copy(p[17:], e.Data)
	binary.LittleEndian.PutUint32(b[12:], recordCRC(b[4:12], p[:plen]))
	return b
}

func recordCRC(head, payload []byte) uint32 {
	c := crc32.Update(0, castagnoli, head)
	return crc32.Update(c, castagnoli, payload)
}

// decodeRecord parses the record at b[0:]. size is its length on disk.
// checkCRC is false only under bug B17.
func decodeRecord(b []byte, checkCRC bool) (e raft.Entry, size int, ok bool) {
	if len(b) < recHeader || binary.LittleEndian.Uint32(b) != recMagic || b[4] != recEntry {
		return e, 0, false
	}
	plen := int(binary.LittleEndian.Uint32(b[8:]))
	if plen < 17 || plen > maxRecord || recHeader+padded(plen) > len(b) {
		return e, 0, false
	}
	p := b[recHeader : recHeader+plen]
	if checkCRC && binary.LittleEndian.Uint32(b[12:]) != recordCRC(b[4:12], p) {
		return e, 0, false
	}
	e = raft.Entry{
		Term:  binary.LittleEndian.Uint64(p[0:]),
		Index: binary.LittleEndian.Uint64(p[8:]),
		Type:  p[16],
		Data:  append([]byte(nil), p[17:]...),
	}
	return e, recHeader + padded(plen), true
}

type hardState struct {
	seq, term, vote uint64
}

func encodeSlot(h hardState) []byte {
	b := make([]byte, hsSlot)
	copy(b, hsMagic)
	binary.LittleEndian.PutUint64(b[8:], h.seq)
	binary.LittleEndian.PutUint64(b[16:], h.term)
	binary.LittleEndian.PutUint64(b[24:], h.vote)
	binary.LittleEndian.PutUint32(b[hsBody:], crc32.Checksum(b[:hsBody], castagnoli))
	return b
}

func decodeSlot(b []byte) (hardState, bool) {
	if len(b) < hsBody+4 || string(b[:8]) != hsMagic {
		return hardState{}, false
	}
	if binary.LittleEndian.Uint32(b[hsBody:]) != crc32.Checksum(b[:hsBody], castagnoli) {
		return hardState{}, false
	}
	return hardState{
		seq:  binary.LittleEndian.Uint64(b[8:]),
		term: binary.LittleEndian.Uint64(b[16:]),
		vote: binary.LittleEndian.Uint64(b[24:]),
	}, true
}

func encodeMeta(index, term uint64) []byte {
	b := make([]byte, metaSize)
	copy(b, metaMagic)
	binary.LittleEndian.PutUint64(b[8:], index)
	binary.LittleEndian.PutUint64(b[16:], term)
	binary.LittleEndian.PutUint32(b[24:], crc32.Checksum(b[:24], castagnoli))
	return b
}

func decodeMeta(b []byte) (index, term uint64, ok bool) {
	if len(b) != metaSize || string(b[:8]) != metaMagic {
		return 0, 0, false
	}
	if binary.LittleEndian.Uint32(b[24:]) != crc32.Checksum(b[:24], castagnoli) {
		return 0, 0, false
	}
	return binary.LittleEndian.Uint64(b[8:]), binary.LittleEndian.Uint64(b[16:]), true
}
