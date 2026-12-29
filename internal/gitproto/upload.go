package gitproto

import (
	"bufio"
	"context"
	"errors"
	"io"
	"slices"
	"strings"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/pktline"
)

const (
	maxWants = 10000
	maxHaves = 100000
	// maxPrefixes is the most ref-prefix lines that choose the refs of an answer. With more, the answer holds every ref,
	// as that of git does: a client takes from it what it asked for.
	maxPrefixes = 65536
)

// Upload serves the protocol v2 commands ls-refs and fetch of one repository.
type Upload struct {
	Objects Objects
	// Refs are the refs under their git names.
	Refs []Ref
	// Head is the git name of the ref that HEAD names, or empty.
	Head string
	// Track, when set, is called with the objects that a fetch holds in its sets, before it holds them, each time
	// that count grows. An error of Track stops the fetch.
	Track func(objects int) error
	// Phase, when set, is called with the name of each phase of a fetch as it ends: has_wants, has_haves, commit_walk,
	// edge_trees, tree_walk and pack_write.
	Phase func(name string)
}

// AdvertiseUpload writes the protocol v2 capability advertisement.
func AdvertiseUpload(w io.Writer) error {
	pw := pktline.NewWriter(w)
	pw.Linef("version 2\n")
	pw.Linef("agent=%s\n", Agent)
	pw.Linef("ls-refs\n")
	pw.Linef("fetch=filter\n")
	pw.Linef("object-format=sha1\n")
	pw.Flush()
	return pw.Err()
}

// Serve answers one command from body. An error before the first byte of w is a refusal. After the first byte it
// is a failure that the caller must report by closing the connection.
func (u *Upload) Serve(ctx context.Context, w io.Writer, body io.Reader) error {
	pr := pktline.NewReader(body)
	var command string
	var req request
	for {
		line, kind, err := pr.Next()
		if err != nil {
			return RequestError("malformed upload-pack request")
		}
		if kind == pktline.Flush {
			break
		}
		if kind == pktline.Delim && req == nil {
			if req, err = u.request(command); err != nil {
				return err
			}
			continue
		}
		if kind != pktline.Data {
			return RequestError("malformed upload-pack request")
		}
		text := strings.TrimSuffix(string(line), "\n")
		switch {
		case req != nil:
			if err := req.arg(text); err != nil {
				return err
			}
		case strings.HasPrefix(text, "command="):
			command = strings.TrimPrefix(text, "command=")
		case strings.HasPrefix(text, "object-format=") && text != "object-format=sha1":
			return RequestError("only sha1 repositories are served")
		}
	}
	if req == nil {
		var err error
		if req, err = u.request(command); err != nil {
			return err
		}
	}
	return req.serve(ctx, w)
}

// request is one command. It takes its arguments one at a time, so a refusal comes at the line that causes it.
type request interface {
	arg(text string) error
	serve(ctx context.Context, w io.Writer) error
}

func (u *Upload) request(command string) (request, error) {
	switch command {
	case "ls-refs":
		return &lsRefsRequest{u: u}, nil
	case "fetch":
		return &fetchRequest{u: u}, nil
	}
	return nil, RequestError("unsupported command")
}

// prefixSet is a sorted list of prefixes of which none starts with another one. A nil set matches every name.
type prefixSet []string

func newPrefixSet(prefixes []string) prefixSet {
	slices.Sort(prefixes)
	var set prefixSet
	for _, p := range prefixes {
		if len(set) == 0 || !strings.HasPrefix(p, set[len(set)-1]) {
			set = append(set, p)
		}
	}
	return set
}

// match looks only at the last prefix that is not after name: each text between a prefix of name and name starts with
// that prefix too, so the set has no other one there.
func (s prefixSet) match(name string) bool {
	if len(s) == 0 {
		return true
	}
	i, found := slices.BinarySearch(s, name)
	return found || i > 0 && strings.HasPrefix(name, s[i-1])
}

type lsRefsRequest struct {
	u                  *Upload
	symrefs, peel, all bool
	prefixes           []string
}

func (r *lsRefsRequest) arg(text string) error {
	prefix, isPrefix := strings.CutPrefix(text, "ref-prefix ")
	switch {
	case text == "symrefs":
		r.symrefs = true
	case text == "peel":
		r.peel = true
	case text == "unborn":
	case !isPrefix:
		return RequestError("unsupported ls-refs argument")
	case r.all:
	case len(r.prefixes) == maxPrefixes:
		r.all, r.prefixes = true, nil
	default:
		r.prefixes = append(r.prefixes, prefix)
	}
	return nil
}

func (r *lsRefsRequest) serve(ctx context.Context, w io.Writer) error {
	u, symrefs, peel := r.u, r.symrefs, r.peel
	match := newPrefixSet(r.prefixes).match
	type line struct {
		name, text string
		sha        gitpack.SHA
	}
	var lines []line
	for _, r := range u.Refs {
		if r.Name == u.Head && match("HEAD") {
			text := ""
			if symrefs {
				text = " symref-target:" + u.Head
			}
			lines = append(lines, line{"HEAD", text, r.SHA})
		}
	}
	for _, r := range u.Refs {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !match(r.Name) {
			continue
		}
		text := ""
		if peel && strings.HasPrefix(r.Name, "refs/tags/") {
			target, err := u.peel(ctx, r.SHA)
			if err != nil {
				return err
			}
			if target != r.SHA {
				text = " peeled:" + target.String()
			}
		}
		lines = append(lines, line{r.Name, text, r.SHA})
	}
	pw := pktline.NewWriter(w)
	for _, l := range lines {
		pw.Linef("%s %s%s\n", l.sha, l.name, l.text)
	}
	pw.Flush()
	return pw.Err()
}

func (u *Upload) peel(ctx context.Context, sha gitpack.SHA) (gitpack.SHA, error) {
	for range 16 {
		t, data, err := getMeta(ctx, u.Objects, sha)
		if err != nil || t != gitpack.Tag {
			return sha, err
		}
		next, ok := TagTarget(data)
		if !ok {
			return sha, nil
		}
		sha = next
	}
	return sha, nil
}

// TagTarget is the object that a tag names. A walk ignores what follows the name.
func TagTarget(data []byte) (gitpack.SHA, bool) {
	text, ok := strings.CutPrefix(string(data[:min(len(data), 48)]), "object ")
	if !ok || len(text) < 40 {
		return gitpack.SHA{}, false
	}
	sha, err := gitpack.ParseSHA(text[:40])
	return sha, err == nil
}

type fetchRequest struct {
	u            *Upload
	wants, haves []gitpack.SHA
	done         bool
	blobNone     bool
}

const errFetchCount = RequestError("fetch needs 1 to 10000 wants and at most 100000 haves")

func (req *fetchRequest) arg(text string) error {
	verb, value, _ := strings.Cut(text, " ")
	switch verb {
	case "want", "have":
		sha, err := gitpack.ParseSHA(value)
		if err != nil {
			return RequestError("malformed object name")
		}
		list, most := &req.wants, maxWants
		if verb == "have" {
			list, most = &req.haves, maxHaves
		}
		if len(*list) == most {
			return errFetchCount
		}
		*list = append(*list, sha)
	case "done":
		req.done = true
	case "thin-pack", "no-progress", "ofs-delta", "include-tag":
	case "filter":
		if value != "blob:none" {
			return RequestError("only the filter blob:none is supported")
		}
		req.blobNone = true
	default:
		return RequestError("unsupported fetch argument " + verb)
	}
	return nil
}

func (req *fetchRequest) serve(ctx context.Context, w io.Writer) error {
	if len(req.wants) == 0 {
		return errFetchCount
	}
	u := req.u
	phase := u.Phase
	if phase == nil {
		phase = func(string) {}
	}
	have, err := u.Objects.Has(ctx, req.wants)
	if err != nil {
		return err
	}
	phase("has_wants")
	for i, ok := range have {
		if !ok {
			return RequestError("not our object " + req.wants[i].String())
		}
	}
	var common []gitpack.SHA
	if have, err = u.Objects.Has(ctx, req.haves); err != nil {
		return err
	}
	phase("has_haves")
	for i, ok := range have {
		if ok {
			common = append(common, req.haves[i])
		}
	}
	ready := req.done || len(common) > 0
	pw := pktline.NewWriter(w)
	if !ready {
		pw.Linef("acknowledgments\n")
		pw.Linef("NAK\n")
		pw.Flush()
		return pw.Err()
	}
	c := &collector{objs: u.Objects, ctx: ctx, blobNone: req.blobNone, track: u.Track, phase: phase}
	shas, err := c.collect(req.wants, common)
	c.release()
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return RequestError("an object of the fetch is missing")
		}
		return err
	}
	if !req.done {
		pw.Linef("acknowledgments\n")
		for _, sha := range common {
			pw.Linef("ACK %s\n", sha)
		}
		pw.Linef("ready\n")
		pw.Delim()
	}
	pw.Linef("packfile\n")
	bw := bufio.NewWriterSize(pktline.SideBand(pw), pktline.MaxData-1)
	if err := writePack(ctx, bw, u.Objects, shas); err != nil {
		return err
	}
	if err := bw.Flush(); err != nil {
		return err
	}
	phase("pack_write")
	pw.Flush()
	return pw.Err()
}
