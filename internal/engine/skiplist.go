package engine

import "bytes"

const (
	maxHeight = 12
	branching = 4 // p = 1/4, as in goleveldb's memdb
)

type slNode struct {
	key, value []byte
	version    uint64
	tombstone  bool
	next       [maxHeight]*slNode
}

// skiplist is an ordered map from key to (value, version). Single-threaded.
type skiplist struct {
	head   slNode
	height int
	live   int
	rand   func() uint32
}

func newSkiplist(rand func() uint32) *skiplist {
	return &skiplist{height: 1, rand: rand}
}

func (s *skiplist) randomHeight() int {
	h := 1
	for h < maxHeight && s.rand()%branching == 0 {
		h++
	}
	return h
}

// seek returns the first node with key >= key, filling prev with the
// rightmost node before it at every level.
func (s *skiplist) seek(key []byte, prev *[maxHeight]*slNode) *slNode {
	x := &s.head
	for lvl := s.height - 1; lvl >= 0; lvl-- {
		for x.next[lvl] != nil && bytes.Compare(x.next[lvl].key, key) < 0 {
			x = x.next[lvl]
		}
		if prev != nil {
			prev[lvl] = x
		}
	}
	return x.next[0]
}

func (s *skiplist) put(key, value []byte, version uint64, tombstone bool) {
	var prev [maxHeight]*slNode
	n := s.seek(key, &prev)
	if n != nil && bytes.Equal(n.key, key) {
		if n.tombstone && !tombstone {
			s.live++
		} else if !n.tombstone && tombstone {
			s.live--
		}
		n.value, n.version, n.tombstone = value, version, tombstone
		return
	}
	h := s.randomHeight()
	if h > s.height {
		for lvl := s.height; lvl < h; lvl++ {
			prev[lvl] = &s.head
		}
		s.height = h
	}
	n = &slNode{key: key, value: value, version: version, tombstone: tombstone}
	for lvl := 0; lvl < h; lvl++ {
		n.next[lvl] = prev[lvl].next[lvl]
		prev[lvl].next[lvl] = n
	}
	if !tombstone {
		s.live++
	}
}

// lookup reports a key whether or not it is a tombstone. found is false when absent.
func (s *skiplist) lookup(key []byte) (value []byte, version uint64, tombstone, found bool) {
	n := s.seek(key, nil)
	if n == nil || !bytes.Equal(n.key, key) {
		return nil, 0, false, false
	}
	return n.value, n.version, n.tombstone, true
}

func (s *skiplist) get(key []byte) *slNode {
	n := s.seek(key, nil)
	if n != nil && bytes.Equal(n.key, key) && !n.tombstone {
		return n
	}
	return nil
}
