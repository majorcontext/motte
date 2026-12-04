package fskitwire

import (
	"crypto/sha256"
	"encoding/hex"
	"time"
)

// The ops of a request.
const (
	OpHello      = "hello"
	OpActivate   = "activate"
	OpLookup     = "lookup"
	OpGetAttr    = "getattr"
	OpSetAttr    = "setattr"
	OpReadDir    = "readdir"
	OpCreate     = "create"
	OpSymlink    = "symlink"
	OpReadLink   = "readlink"
	OpRename     = "rename"
	OpRemove     = "remove"
	OpRead       = "read"
	OpWrite      = "write"
	OpXattrGet   = "xattr_get"
	OpXattrSet   = "xattr_set"
	OpXattrList  = "xattr_list"
	OpOpen       = "open"
	OpClose      = "close"
	OpSync       = "sync"
	OpForget     = "forget"
	OpMounted    = "mounted"
	OpUnmounted  = "unmounted"
	OpDeactivate = "deactivate"
)

// The item types of an attribute answer, a create request and a directory entry.
const (
	TypeFile    = "file"
	TypeDir     = "dir"
	TypeSymlink = "symlink"
	TypeSocket  = "socket"
)

// Code is the err of an answer. The list is closed.
type Code string

const (
	ENOENT       Code = "ENOENT"
	EEXIST       Code = "EEXIST"
	ENOTDIR      Code = "ENOTDIR"
	EISDIR       Code = "EISDIR"
	ENOTEMPTY    Code = "ENOTEMPTY"
	EINVAL       Code = "EINVAL"
	EACCES       Code = "EACCES"
	EPERM        Code = "EPERM"
	EROFS        Code = "EROFS"
	EFBIG        Code = "EFBIG"
	ENOSPC       Code = "ENOSPC"
	ENAMETOOLONG Code = "ENAMETOOLONG"
	ENOTSUP      Code = "ENOTSUP"
	ENODATA      Code = "ENODATA"
	EIO          Code = "EIO"
	EBUSY        Code = "EBUSY"
	ESTALE       Code = "ESTALE"
	EBADCOOKIE   Code = "EBADCOOKIE"
)

var Codes = []Code{ENOENT, EEXIST, ENOTDIR, EISDIR, ENOTEMPTY, EINVAL, EACCES, EPERM, EROFS, EFBIG, ENOSPC,
	ENAMETOOLONG, ENOTSUP, ENODATA, EIO, EBUSY, ESTALE, EBADCOOKIE}

// Time is seconds and nanoseconds since the epoch.
type Time [2]int64

func TimeOf(ns int64) Time {
	t := time.Unix(0, ns)
	return Time{t.Unix(), int64(t.Nanosecond())}
}

func (t Time) Nanos() int64 { return time.Unix(t[0], t[1]).UnixNano() }

// Request is the header of a request. A field that the op does not use is absent. A name, a link target and a
// xattr name are bytes, and JSON writes bytes as base64.
type Request struct {
	ID uint64 `json:"id"`
	Op string `json:"op"`

	Proto int    `json:"proto,omitempty"`
	OS    string `json:"os,omitempty"`
	API   string `json:"api,omitempty"`

	Node   uint64 `json:"node,omitempty"`
	Dir    uint64 `json:"dir,omitempty"`
	ToDir  uint64 `json:"to_dir,omitempty"`
	Name   []byte `json:"name,omitempty"`
	ToName []byte `json:"to_name,omitempty"`
	Target []byte `json:"target,omitempty"`
	Type   string `json:"type,omitempty"`

	Mode  *uint32 `json:"mode,omitempty"`
	Size  *int64  `json:"size,omitempty"`
	Atime *Time   `json:"atime,omitempty"`
	Mtime *Time   `json:"mtime,omitempty"`
	UID   *uint32 `json:"uid,omitempty"`
	GID   *uint32 `json:"gid,omitempty"`
	Flags *uint32 `json:"flags,omitempty"`

	// Delete makes xattr_set remove the attribute.
	Delete bool  `json:"delete,omitempty"`
	Offset int64 `json:"offset,omitempty"`
	Length int   `json:"length,omitempty"`

	// Want names the attributes of an answer. Cookie, Verifier and Budget belong to readdir.
	Want     []string `json:"want,omitempty"`
	Cookie   uint64   `json:"cookie,omitempty"`
	Verifier uint64   `json:"verifier,omitempty"`
	Budget   int      `json:"budget,omitempty"`
}

// Attr is the attributes of an item. An answer holds the fields that the request named.
type Attr struct {
	Ino    *uint64 `json:"ino,omitempty"`
	Type   *string `json:"type,omitempty"`
	Mode   *uint32 `json:"mode,omitempty"`
	Nlink  *uint32 `json:"nlink,omitempty"`
	UID    *uint32 `json:"uid,omitempty"`
	GID    *uint32 `json:"gid,omitempty"`
	Size   *uint64 `json:"size,omitempty"`
	Alloc  *uint64 `json:"alloc,omitempty"`
	Atime  *Time   `json:"atime,omitempty"`
	Mtime  *Time   `json:"mtime,omitempty"`
	Ctime  *Time   `json:"ctime,omitempty"`
	Btime  *Time   `json:"btime,omitempty"`
	Flags  *uint32 `json:"flags,omitempty"`
	Parent *uint64 `json:"parent,omitempty"`
}

// Only returns the fields of a that want names.
func (a Attr) Only(want []string) Attr {
	var o Attr
	for _, w := range want {
		switch w {
		case "ino":
			o.Ino = a.Ino
		case "type":
			o.Type = a.Type
		case "mode":
			o.Mode = a.Mode
		case "nlink":
			o.Nlink = a.Nlink
		case "uid":
			o.UID = a.UID
		case "gid":
			o.GID = a.GID
		case "size":
			o.Size = a.Size
		case "alloc":
			o.Alloc = a.Alloc
		case "atime":
			o.Atime = a.Atime
		case "mtime":
			o.Mtime = a.Mtime
		case "ctime":
			o.Ctime = a.Ctime
		case "btime":
			o.Btime = a.Btime
		case "flags":
			o.Flags = a.Flags
		case "parent":
			o.Parent = a.Parent
		}
	}
	return o
}

// DirEntry is one entry of a readdir answer. Cookie is the position of the entry in the listing.
type DirEntry struct {
	Name   []byte `json:"name"`
	Type   string `json:"type"`
	Ino    uint64 `json:"ino"`
	Cookie uint64 `json:"cookie"`
	Attr   *Attr  `json:"attr,omitempty"`
}

// The cost of an entry in the budget of a readdir request.
const (
	EntryBase = 24
	AttrCost  = 128
)

// EntryCost is the part of the budget of a readdir request that one entry uses.
func EntryCost(name int, attrs bool) int {
	if attrs {
		return EntryBase + name + AttrCost
	}
	return EntryBase + name
}

// The answers. Each starts with the id of its request. An answer with no field is Answer.
type (
	Answer struct {
		ID uint64 `json:"id"`
	}
	ErrAnswer struct {
		ID  uint64 `json:"id"`
		Err Code   `json:"err"`
		Msg string `json:"msg"`
	}
	HelloAnswer struct {
		ID       uint64 `json:"id"`
		Proto    int    `json:"proto"`
		Boot     string `json:"boot"`
		MaxFrame int    `json:"max_frame"`
		Root     uint64 `json:"root"`
	}
	NodeAnswer struct {
		ID   uint64 `json:"id"`
		Node uint64 `json:"node"`
		Attr Attr   `json:"attr"`
	}
	AttrAnswer struct {
		ID   uint64 `json:"id"`
		Attr Attr   `json:"attr"`
	}
	SetAttrAnswer struct {
		ID       uint64   `json:"id"`
		Attr     Attr     `json:"attr"`
		Consumed []string `json:"consumed"`
	}
	ReadDirAnswer struct {
		ID       uint64     `json:"id"`
		Verifier uint64     `json:"verifier"`
		Entries  []DirEntry `json:"entries"`
		EOF      bool       `json:"eof"`
	}
	TargetAnswer struct {
		ID     uint64 `json:"id"`
		Target []byte `json:"target"`
	}
	WriteAnswer struct {
		ID uint64 `json:"id"`
		N  int    `json:"n"`
	}
	NamesAnswer struct {
		ID    uint64   `json:"id"`
		Names [][]byte `json:"names"`
	}
)

// SocketName is the name of the socket file of a workspace in the group container directory. The path of a unix
// socket is at most 103 bytes on macOS, so the name is a hash of the workspace.
func SocketName(workspace string) string {
	sum := sha256.Sum256([]byte(workspace))
	return hex.EncodeToString(sum[:8]) + ".sock"
}

// Ops lists the ops of a request.
var Ops = []string{OpHello, OpActivate, OpLookup, OpGetAttr, OpSetAttr, OpReadDir, OpCreate, OpSymlink, OpReadLink,
	OpRename, OpRemove, OpRead, OpWrite, OpXattrGet, OpXattrSet, OpXattrList, OpOpen, OpClose, OpSync, OpForget,
	OpMounted, OpUnmounted, OpDeactivate}
