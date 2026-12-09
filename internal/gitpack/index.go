package gitpack

import (
	"context"
	"hash/crc32"
	"sort"
)

type Indexed struct {
	Name SHA
	Type Type
	Size int64
}

// IndexPack checks a whole pack and writes its v2 index. It never takes the names from a sender: it resolves every delta
// inside the pack and hashes each object. A thin pack, a repeated object, a bad trailer and an object over the bounds of
// Unpack are errors. The returned objects are in the order of the pack.
func IndexPack(ctx context.Context, pack []byte) ([]byte, []Indexed, error) {
	if int64(len(pack)) >= 1<<31 {
		return nil, nil, ErrTooLarge
	}
	objs, err := Unpack(ctx, pack, func(SHA) (Type, []byte, error) { return 0, nil, ErrNotFound })
	if err != nil {
		return nil, nil, err
	}
	spans, err := Scan(pack)
	if err != nil || len(spans) != len(objs) {
		return nil, nil, ErrCorrupt
	}
	out := make([]Indexed, len(objs))
	entries := make([]IdxEntry, len(objs))
	seen := make(map[SHA]struct{}, len(objs))
	for i, o := range objs {
		name := Hash(o.Type, o.Data)
		if _, dup := seen[name]; dup {
			return nil, nil, ErrCorrupt
		}
		seen[name] = struct{}{}
		out[i] = Indexed{Name: name, Type: o.Type, Size: int64(len(o.Data))}
		entries[i] = IdxEntry{Name: name, CRC: crc32.ChecksumIEEE(pack[spans[i].Off:spans[i].End]), Off: uint32(spans[i].Off)}
	}
	sort.Slice(entries, func(i, j int) bool { return string(entries[i].Name[:]) < string(entries[j].Name[:]) })
	var sum [20]byte
	copy(sum[:], pack[len(pack)-20:])
	return BuildIdx(entries, sum), out, nil
}
