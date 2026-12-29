package server

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"net/http"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/gitproto"
	"go.majorcontext.com/motte/internal/store"
)

// copyHaves bounds the haves of one copy.
const copyHaves = 256

// sendCopy streams a commit and what it reaches to another server that has a repository whose home is here. It takes a
// slot of the large fetches when its reservation passes Limits.FetchLarge, as a clone does.
func (s *Server) sendCopy(w http.ResponseWriter, r *http.Request, c call) error {
	var req api.CopyRequest
	if err := s.decodeBody(w, r, smallBodyMax, &req); err != nil {
		return err
	}
	if len(req.Have) > copyHaves {
		return errBody
	}
	want, err := parseSHA(req.Want)
	if err != nil {
		return err
	}
	have, err := parseSHAs(req.Have)
	if err != nil {
		return err
	}
	fh := &fetchHold{largest: fetchObject, fixed: gitproto.CopyFrameBytes, srv: s, ctx: r.Context()}
	release, err := s.reserve(r, fh.cost())
	if err != nil {
		return err
	}
	fh.reservation = s.holding(r, fh.cost(), release)
	defer fh.done()
	rd, err := s.objects.Reader(r.Context(), c.repo)
	if err != nil {
		return err
	}
	out := &copyStream{w: w, out: bufio.NewWriterSize(w, 64<<10), rc: http.NewResponseController(w)}
	src := &gitproto.Copy{Objects: reader{rd, fh.object, fh.writeFor}, Track: fh.track, Want: want, Have: have}
	err = src.Serve(r.Context(), out)
	err = s.copyFailed(r.Context(), c.repo, want, err)
	if err != nil && !out.started {
		return err
	}
	if err != nil {
		if clientCanceled(r, err) {
			panic(http.ErrAbortHandler)
		}
		_ = api.WriteErrorFrame(out.out, s.streamError(r, err))
	} else {
		_ = api.WriteEndFrame(out.out)
	}
	_ = out.flush()
	return nil
}

// copyFailed is the answer for err, the end of a gitproto.Copy that reads repo.
func (s *Server) copyFailed(ctx context.Context, repo store.Repo, want gitpack.SHA, err error) error {
	switch {
	case errors.Is(err, gitproto.ErrIncomplete):
		s.logger.ErrorContext(ctx, "a copy for another server needs an object that the repository lacks", "repo", repo.String(), "commit", want.String())
		return errHistoryIncomplete
	case errors.Is(err, gitproto.ErrMalformed):
		s.logger.ErrorContext(ctx, "a copy for another server needs an object that is malformed", "repo", repo.String(), "commit", want.String())
		return store.ErrInvalid
	case errors.Is(err, gitproto.ErrNotFound):
		return store.ErrNotFound
	case errors.Is(err, gitproto.ErrTooLarge):
		return store.ErrTooLarge
	}
	return err
}

// copyStream writes the parts of a copy as frames. The status goes out with the first of them.
type copyStream struct {
	w       http.ResponseWriter
	out     *bufio.Writer
	rc      *http.ResponseController
	started bool
}

func (c *copyStream) flush() error {
	err := c.out.Flush()
	_ = c.rc.Flush()
	return err
}

func (c *copyStream) frame(tag byte, data []byte) error {
	if !c.started {
		c.started = true
		c.w.Header().Set("Content-Type", api.CopyType)
		c.w.WriteHeader(http.StatusOK)
	}
	if err := api.WriteHistoryFrame(c.out, tag, data); err != nil {
		return err
	}
	return c.flush()
}

func (c *copyStream) json(tag byte, v any) error {
	raw, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return c.frame(tag, raw)
}

func (c *copyStream) Chain(commits []gitpack.SHA) error {
	return c.json(api.FrameCopyChain, api.CopyChain{Commits: shaTexts(commits)})
}

func (c *copyStream) Pack(pack []byte) error { return c.frame(api.FrameHistoryPack, pack) }

func (c *copyStream) Large(blobs []gitpack.SHA) error {
	return c.json(api.FrameHistoryLarge, api.CopyLarge{Blobs: shaTexts(blobs)})
}

func (c *copyStream) Window(_ gitpack.SHA, commits int, complete bool) error {
	return c.json(api.FrameHistoryWindow, api.CopyWindow{Commits: commits, Complete: complete})
}
