package upperstore

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
)

// Kind is the type of a node.
type Kind uint8

const (
	KindFile Kind = iota + 1
	KindDir
	KindSymlink
	KindSpecial
)

const (
	attrMode = 1 << iota
	attrSize
	attrTimes
	attrAtime
	attrMtime
)

// Type is the type of a record.
type Type uint8

const (
	TypeCreate Type = iota + 1
	TypeRemove
	TypeRename
	TypeSetattr
	TypeWrite
	TypeCopyup
	TypeXattr
	TypeOpaque
	TypeEpoch
	TypeXattrRemove
)

const (
	recHeader    = 18
	flagMore     = 1
	flagTime     = 2
	maxPayload   = 2 << 20
	writeDataOff = 24
	// MaxWrite is the most bytes that one write record carries.
	MaxWrite = 1 << 20
)

var (
	castagnoli = crc32.MakeTable(crc32.Castagnoli)
	errTorn    = errors.New("upperstore: torn or damaged record")
)

// Record is a decoded journal record.
type Record struct {
	Seq     uint64
	More    bool
	Type    Type
	Payload []byte
	// Time is the time of the operation in nanoseconds, or zero when the record carries none.
	Time int64
}

// timed is a payload whose record carries the time of the operation. A pinned create is pinned as it is
// applied, so a later record of the same group can detach the node and it stays readable.
type timed struct {
	payload
	at  int64
	pin bool
}

// unwrap returns the payload, its time and whether the node that it makes is pinned.
func unwrap(p payload) (payload, int64, bool) {
	if t, ok := p.(timed); ok {
		return t.payload, t.at, t.pin
	}
	return p, 0, false
}

type payload interface {
	typ() Type
	put(*enc)
}

type createP struct {
	Dir, Unode     uint64
	Name           string
	Kind           Kind
	Mode           uint32
	Origin, Target string
	FileID         uint64
}

type removeP struct {
	Dir      uint64
	Name     string
	Whiteout bool
}

type renameP struct {
	OldDir   uint64
	OldName  string
	NewDir   uint64
	NewName  string
	Replaced uint64
}

type setattrP struct {
	Unode        uint64
	Fields       uint8
	Mode         uint32
	Size         int64
	Atime, Mtime int64
}

type writeP struct {
	Unode   uint64
	Off     int64
	NewSize int64
	Data    []byte
}

type copyupP struct {
	Unode uint64
	File  string
	Size  int64
	CRC   uint32
}

type xattrP struct {
	Unode uint64
	Name  string
	Value []byte
}

type xattrRemoveP struct {
	Unode uint64
	Name  string
}

type opaqueP struct{ Dir uint64 }

type epochP struct{ Boot string }

func (createP) typ() Type      { return TypeCreate }
func (removeP) typ() Type      { return TypeRemove }
func (renameP) typ() Type      { return TypeRename }
func (setattrP) typ() Type     { return TypeSetattr }
func (writeP) typ() Type       { return TypeWrite }
func (copyupP) typ() Type      { return TypeCopyup }
func (xattrP) typ() Type       { return TypeXattr }
func (opaqueP) typ() Type      { return TypeOpaque }
func (epochP) typ() Type       { return TypeEpoch }
func (xattrRemoveP) typ() Type { return TypeXattrRemove }

func (p createP) put(e *enc) {
	e.u64(p.Dir).str(p.Name).u64(p.Unode).u8(uint8(p.Kind)).u32(p.Mode).str(p.Origin).str(p.Target).u64(p.FileID)
}

func (p *createP) get(d *dec) {
	p.Dir, p.Name, p.Unode, p.Kind = d.u64(), d.str(), d.u64(), Kind(d.u8())
	p.Mode, p.Origin, p.Target = d.u32(), d.str(), d.str()
	if len(d.b) > 0 {
		p.FileID = d.u64()
	}
}

func (p removeP) put(e *enc) { e.u64(p.Dir).str(p.Name).bool(p.Whiteout) }

func (p *removeP) get(d *dec) { p.Dir, p.Name, p.Whiteout = d.u64(), d.str(), d.bool() }

func (p renameP) put(e *enc) {
	e.u64(p.OldDir).str(p.OldName).u64(p.NewDir).str(p.NewName).u64(p.Replaced)
}

func (p *renameP) get(d *dec) {
	p.OldDir, p.OldName, p.NewDir, p.NewName, p.Replaced = d.u64(), d.str(), d.u64(), d.str(), d.u64()
}

func (p setattrP) put(e *enc) {
	e.u64(p.Unode).u8(p.Fields).u32(p.Mode).u64(uint64(p.Size)).u64(uint64(p.Atime)).u64(uint64(p.Mtime))
}

func (p *setattrP) get(d *dec) {
	p.Unode, p.Fields, p.Mode, p.Size = d.u64(), d.u8(), d.u32(), int64(d.u64())
	p.Atime, p.Mtime = int64(d.u64()), int64(d.u64())
}

func (p writeP) put(e *enc) { e.u64(p.Unode).u64(uint64(p.Off)).u64(uint64(p.NewSize)).raw(p.Data) }

func (p *writeP) get(d *dec) {
	p.Unode, p.Off, p.NewSize = d.u64(), int64(d.u64()), int64(d.u64())
	p.Data = d.rest()
}

func (p copyupP) put(e *enc) { e.u64(p.Unode).str(p.File).u64(uint64(p.Size)).u32(p.CRC) }

func (p *copyupP) get(d *dec) {
	p.Unode, p.File, p.Size, p.CRC = d.u64(), d.str(), int64(d.u64()), d.u32()
}

func (p xattrP) put(e *enc) { e.u64(p.Unode).str(p.Name).raw(p.Value) }

func (p *xattrP) get(d *dec) { p.Unode, p.Name, p.Value = d.u64(), d.str(), d.rest() }

func (p xattrRemoveP) put(e *enc) { e.u64(p.Unode).str(p.Name) }

func (p *xattrRemoveP) get(d *dec) { p.Unode, p.Name = d.u64(), d.str() }

func (p opaqueP) put(e *enc) { e.u64(p.Dir) }

func (p *opaqueP) get(d *dec) { p.Dir = d.u64() }

func (p epochP) put(e *enc) { e.str(p.Boot) }

func (p *epochP) get(d *dec) { p.Boot = d.str() }

type enc struct{ b []byte }

func (e *enc) u8(v uint8) *enc   { e.b = append(e.b, v); return e }
func (e *enc) u32(v uint32) *enc { e.b = binary.LittleEndian.AppendUint32(e.b, v); return e }
func (e *enc) u64(v uint64) *enc { e.b = binary.LittleEndian.AppendUint64(e.b, v); return e }
func (e *enc) raw(v []byte) *enc { e.b = append(e.b, v...); return e }
func (e *enc) str(v string) *enc { return e.u32(uint32(len(v))).raw([]byte(v)) }
func (e *enc) bool(v bool) *enc {
	if v {
		return e.u8(1)
	}
	return e.u8(0)
}

type dec struct {
	b   []byte
	bad bool
}

func (d *dec) take(n int) []byte {
	if d.bad || len(d.b) < n {
		d.bad = true
		return make([]byte, n)
	}
	v := d.b[:n]
	d.b = d.b[n:]
	return v
}

func (d *dec) u8() uint8    { return d.take(1)[0] }
func (d *dec) bool() bool   { return d.u8() != 0 }
func (d *dec) u32() uint32  { return binary.LittleEndian.Uint32(d.take(4)) }
func (d *dec) u64() uint64  { return binary.LittleEndian.Uint64(d.take(8)) }
func (d *dec) str() string  { return string(d.take(int(d.u32()))) }
func (d *dec) rest() []byte { v := d.b; d.b = nil; return v }

func encodeRecord(seq uint64, more bool, p payload) []byte { return encodeTimed(seq, more, p, 0) }

// encodeTimed makes a record that carries the time at, unless it is zero. The time is the first 8 bytes of the
// payload, and the flag flagTime says so; a reader that does not know the flag finds no record it can decode.
func encodeTimed(seq uint64, more bool, p payload, at int64) []byte {
	e := &enc{b: make([]byte, recHeader, recHeader+64)}
	if at != 0 {
		e.u64(uint64(at))
	}
	p.put(e)
	b := e.b
	binary.LittleEndian.PutUint32(b[0:], uint32(len(b)-recHeader))
	binary.LittleEndian.PutUint64(b[8:], seq)
	if more {
		b[16] |= flagMore
	}
	if at != 0 {
		b[16] |= flagTime
	}
	b[17] = byte(p.typ())
	binary.LittleEndian.PutUint32(b[4:], crc32.Checksum(b[8:], castagnoli))
	return b
}

// decodeRecord reads the record at the start of b and returns its length. The payload aliases b.
func decodeRecord(b []byte) (Record, int, error) {
	if len(b) < recHeader {
		return Record{}, 0, errTorn
	}
	n := int(binary.LittleEndian.Uint32(b))
	if n > maxPayload || len(b) < recHeader+n {
		return Record{}, 0, errTorn
	}
	if crc32.Checksum(b[8:recHeader+n], castagnoli) != binary.LittleEndian.Uint32(b[4:]) {
		return Record{}, 0, errTorn
	}
	r := Record{
		Seq: binary.LittleEndian.Uint64(b[8:]), More: b[16]&flagMore != 0, Type: Type(b[17]),
		Payload: b[recHeader : recHeader+n],
	}
	if b[16]&flagTime != 0 {
		if n < 8 {
			return Record{}, 0, errTorn
		}
		r.Time, r.Payload = int64(binary.LittleEndian.Uint64(r.Payload)), r.Payload[8:]
	}
	return r, recHeader + n, nil
}

func decodePayload(t Type, b []byte) (payload, error) {
	switch t {
	case TypeCreate:
		return read[createP](b)
	case TypeRemove:
		return read[removeP](b)
	case TypeRename:
		return read[renameP](b)
	case TypeSetattr:
		return read[setattrP](b)
	case TypeWrite:
		return read[writeP](b)
	case TypeCopyup:
		return read[copyupP](b)
	case TypeXattr:
		return read[xattrP](b)
	case TypeOpaque:
		return read[opaqueP](b)
	case TypeEpoch:
		return read[epochP](b)
	case TypeXattrRemove:
		return read[xattrRemoveP](b)
	}
	return nil, fmt.Errorf("upperstore: unknown record type %d", t)
}

func read[T payload, P interface {
	*T
	get(*dec)
}](b []byte) (payload, error) {
	var v T
	d := &dec{b: b}
	P(&v).get(d)
	if d.bad {
		return nil, errTorn
	}
	return v, nil
}
