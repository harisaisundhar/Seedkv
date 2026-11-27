package kv

import (
	"encoding/binary"
	"errors"
	"fmt"
)

// Kind is the command type.
type Kind uint8

const (
	Register Kind = iota + 1
	Put
	Delete
	CAS
	Noop
)

const (
	MaxKey   = 4 << 10
	MaxValue = 1 << 20
)

const codecVersion byte = 2

// Command is one replicated write. ClientID 0 means no session: the command
// is applied without deduplication.
type Command struct {
	ClientID, Seq uint64
	Kind          Kind
	Key, Value    []byte
	Expect        []byte
	ExpectAbsent  bool
	ExpectVersion uint64 // 0 means any version
	// LeaderTimeUnixMs is stamped by the leader before Propose. Session expiry
	// reads it, never a local clock, so every replica expires the same sessions.
	LeaderTimeUnixMs int64
}

// ErrBadKey is returned for keys that are empty, too long, or reserved.
var ErrBadKey = errors.New("kv: key must be 1 to 4096 bytes and must not start with 0x00")

// ErrTooLarge is returned for values over MaxValue.
var ErrTooLarge = errors.New("kv: value over 1 MiB")

// CheckKey validates a user key.
func CheckKey(k []byte) error {
	if len(k) == 0 || len(k) > MaxKey || k[0] == 0 {
		return ErrBadKey
	}
	return nil
}

func (c Command) check() error {
	switch c.Kind {
	case Register, Noop:
		return nil
	case Put, Delete, CAS:
	default:
		return fmt.Errorf("kv: bad kind %d", c.Kind)
	}
	if err := CheckKey(c.Key); err != nil {
		return err
	}
	if len(c.Value) > MaxValue || len(c.Expect) > MaxValue {
		return ErrTooLarge
	}
	return nil
}

// Encode is the log format: version | kind | clientID | seq | ts | flags |
// expectVersion | key | value | expect, with varints and length prefixes.
func Encode(c Command) ([]byte, error) {
	if err := c.check(); err != nil {
		return nil, err
	}
	b := make([]byte, 0, 3+5*binary.MaxVarintLen64+len(c.Key)+len(c.Value)+len(c.Expect))
	b = append(b, codecVersion, byte(c.Kind))
	b = binary.AppendUvarint(b, c.ClientID)
	b = binary.AppendUvarint(b, c.Seq)
	b = binary.AppendVarint(b, c.LeaderTimeUnixMs)
	var flags byte
	if c.ExpectAbsent {
		flags |= 1
	}
	b = append(b, flags)
	b = binary.AppendUvarint(b, c.ExpectVersion)
	b = appendBytes(b, c.Key)
	b = appendBytes(b, c.Value)
	b = appendBytes(b, c.Expect)
	return b, nil
}

// Decode parses a command written by Encode.
func Decode(b []byte) (Command, error) {
	var c Command
	if len(b) < 2 || b[0] != codecVersion {
		return c, errors.New("kv: bad command header")
	}
	c.Kind = Kind(b[1])
	r := reader{b: b[2:]}
	c.ClientID = r.uvarint()
	c.Seq = r.uvarint()
	c.LeaderTimeUnixMs = r.varint()
	flags := r.byte()
	c.ExpectAbsent = flags&1 != 0
	c.ExpectVersion = r.uvarint()
	c.Key = r.bytes(MaxKey)
	c.Value = r.bytes(MaxValue)
	c.Expect = r.bytes(MaxValue)
	if r.err || len(r.b) != 0 || flags > 1 {
		return Command{}, errors.New("kv: bad command")
	}
	if err := c.check(); err != nil {
		return Command{}, err
	}
	return c, nil
}

func appendBytes(b, s []byte) []byte {
	b = binary.AppendUvarint(b, uint64(len(s)))
	return append(b, s...)
}

type reader struct {
	b   []byte
	err bool
}

func (r *reader) uvarint() uint64 {
	v, n := binary.Uvarint(r.b)
	if n <= 0 {
		r.err = true
		return 0
	}
	r.b = r.b[n:]
	return v
}

func (r *reader) varint() int64 {
	v, n := binary.Varint(r.b)
	if n <= 0 {
		r.err = true
		return 0
	}
	r.b = r.b[n:]
	return v
}

func (r *reader) byte() byte {
	if len(r.b) == 0 {
		r.err = true
		return 0
	}
	v := r.b[0]
	r.b = r.b[1:]
	return v
}

func (r *reader) bytes(max int) []byte {
	n := r.uvarint()
	if r.err || n > uint64(max) || n > uint64(len(r.b)) {
		r.err = true
		return nil
	}
	if n == 0 {
		return nil
	}
	s := append([]byte(nil), r.b[:n]...)
	r.b = r.b[n:]
	return s
}
