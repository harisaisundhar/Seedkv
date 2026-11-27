package engine

import (
	"bytes"
	"errors"
	"fmt"
	"testing"

	"github.com/harisaisundhar/seedkv/vfs"
	"github.com/harisaisundhar/seedkv/vfs/osfs"
)

func TestBlockRoundTrip(t *testing.T) {
	b := &blockBuilder{}
	for i := 0; i < 300; i++ {
		b.add([]byte(fmt.Sprintf("key-%03d", i)), []byte("v"))
		if b.full() {
			checkBlock(t, b.finish())
			b.reset()
		}
	}
	if b.n > 0 {
		checkBlock(t, b.finish())
	}
}

func checkBlock(t *testing.T, payload []byte) {
	t.Helper()
	restarts, end, ok := blockTrailer(payload)
	if !ok || len(restarts) == 0 {
		t.Fatal("bad trailer")
	}
	off, prev, n := 0, []byte(nil), 0
	var last []byte
	for off < end {
		k, v, next, good := readEntry(payload, off, end, prev)
		if !good || !bytes.Equal(v, []byte("v")) || bytes.Compare(k, last) <= 0 && n > 0 {
			t.Fatalf("entry %d at %d", n, off)
		}
		got, _, ok := seekGE(payload, k)
		if !ok || !bytes.Equal(got, k) {
			t.Fatalf("seek %s", k)
		}
		last, prev, off, n = k, k, next, n+1
	}
	if n == 0 {
		t.Fatal("empty block")
	}
}

func TestBloomNoFalseNegative(t *testing.T) {
	var keys [][]byte
	for i := 0; i < 200; i++ {
		keys = append(keys, []byte(fmt.Sprintf("k%04d", i)))
	}
	f := bloomBuild(keys)
	for _, k := range keys {
		if !bloomMay(f, k) {
			t.Fatalf("false negative %s", k)
		}
	}
	miss := 0
	for i := 0; i < 200; i++ {
		if bloomMay(f, []byte(fmt.Sprintf("absent-%d", i))) {
			miss++
		}
	}
	if miss == 200 {
		t.Fatal("bloom says yes to everything")
	}
}

func TestMergeKeepsNewestAndDropsBottomTombstone(t *testing.T) {
	in := []rec{
		{[]byte("a"), 1, kindPut, []byte("old")},
		{[]byte("a"), 3, kindDel, nil},
		{[]byte("b"), 2, kindPut, []byte("b")},
		{[]byte("b"), 4, kindPut, []byte("new")},
	}
	got := mergeRecs(append([]rec(nil), in...), false)
	if len(got) != 2 || got[0].kind != kindDel || !bytes.Equal(got[1].val, []byte("new")) {
		t.Fatalf("merge = %+v", got)
	}
	got = mergeRecs(append([]rec(nil), in...), true)
	if len(got) != 1 || !bytes.Equal(got[0].val, []byte("new")) {
		t.Fatalf("bottom merge = %+v", got)
	}
}

func TestLSMFlushReopenCompact(t *testing.T) {
	fs := osfs.New(t.TempDir())
	db := openTestLSM(t, fs)
	for i := 0; i < 8; i++ {
		put(t, db, fmt.Sprintf("k%02d", i), "v", uint64(i+1))
	}
	put(t, db, "k03", "", 9) // delete, version 9, but Apply Delete
	if err := db.Apply(Batch{Ops: []Op{{Kind: Delete, Key: []byte("k03"), Version: 20}}}, 20); err != nil {
		t.Fatal(err)
	}
	stepAll(t, db)
	if _, _, ok := db.Get([]byte("k03")); ok {
		t.Fatal("deleted key still visible")
	}
	if v, _, ok := db.Get([]byte("k07")); !ok || string(v) != "v" {
		t.Fatalf("k07 = %q %v", v, ok)
	}
	flushed := db.FlushedIndex()
	if flushed < 20 {
		t.Fatalf("flushed index %d", flushed)
	}
	db.Close()

	db = openTestLSM(t, fs)
	defer db.Close()
	if db.FlushedIndex() != flushed {
		t.Fatalf("reopen flushed %d, want %d", db.FlushedIndex(), flushed)
	}
	if v, _, ok := db.Get([]byte("k00")); !ok || string(v) != "v" {
		t.Fatalf("reopen k00 = %q %v", v, ok)
	}
	for db.pick() >= 0 {
		if _, err := db.Step(); err != nil {
			t.Fatal(err)
		}
	}
	for lvl := 1; lvl < lsmLevels; lvl++ {
		for i := 1; i < len(db.files[lvl]); i++ {
			if bytes.Compare(db.files[lvl][i-1].largest, db.files[lvl][i].smallest) >= 0 {
				t.Fatalf("L%d overlap", lvl)
			}
		}
	}
	if v, _, ok := db.Get([]byte("k07")); !ok || string(v) != "v" {
		t.Fatalf("after compact k07 = %q %v", v, ok)
	}
}

func TestManifestIgnoresTornTail(t *testing.T) {
	e := encodeEdit(edit{flush: true, flushed: 7, next: 3})
	got, err := decodeEdits(append(append([]byte(nil), e...), 0x01, 0x02))
	if err != nil || len(got) != 1 || got[0].flushed != 7 {
		t.Fatalf("%v %+v", err, got)
	}
	bad := append([]byte(nil), e...)
	bad[6] ^= 0xff // crc of a record that is followed by another byte
	bad = append(bad, e...)
	if _, err := decodeEdits(bad); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("err = %v", err)
	}
}

func openTestLSM(t *testing.T, fs vfs.FS) *LSM {
	t.Helper()
	db, err := OpenLSM(fs, "data", LSMOptions{MemtableBytes: 1, CacheBytes: 1 << 20, Rand: func() uint32 { return 1 }})
	if err != nil {
		t.Fatal(err)
	}
	return db
}

func put(t *testing.T, db *LSM, key, val string, ver uint64) {
	t.Helper()
	op := Op{Kind: Put, Key: []byte(key), Value: []byte(val), Version: ver}
	err := db.Apply(Batch{Ops: []Op{op}}, ver)
	if errors.Is(err, ErrNeedsStep) {
		if _, err := db.Step(); err != nil {
			t.Fatal(err)
		}
		err = db.Apply(Batch{Ops: []Op{op}}, ver)
	}
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Step(); err != nil {
		t.Fatal(err)
	}
}

func stepAll(t *testing.T, db *LSM) {
	t.Helper()
	for i := 0; i < 4; i++ {
		if _, err := db.Step(); err != nil {
			t.Fatal(err)
		}
	}
}
