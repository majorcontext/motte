package server

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/store"
)

const defaultHistoryCommits = 200

func (s *Server) getHistoryPack(w http.ResponseWriter, r *http.Request, c call) error {
	tip, err := parseSHA(r.PathValue("sha"))
	if err != nil {
		return err
	}
	q := r.URL.Query()
	n := defaultHistoryCommits
	if v := q.Get("n"); v != "" {
		if n, err = strconv.Atoi(v); err != nil || n < 1 || n > store.HistoryMaxCommits {
			return store.ErrInvalid
		}
	}
	var since *gitpack.SHA
	if v := q.Get("since"); v != "" {
		sha, err := parseSHA(v)
		if err != nil {
			return err
		}
		since = &sha
	}
	etag := fmt.Sprintf(`"hp1-%s-%d-%s"`, tip, n, sinceTag(since))
	if r.Header.Get("If-None-Match") == etag {
		w.Header().Set("ETag", etag)
		w.WriteHeader(http.StatusNotModified)
		return nil
	}
	release, err := s.reserve(r, reserveRead)
	if err != nil {
		return err
	}
	hold := s.holding(r, reserveRead, release)
	defer hold.drop()
	answer, err := s.objects.HistoryPack(r.Context(), c.repo, tip, n, since)
	if err != nil {
		return err
	}
	defer answer.Close()
	plan, err := answer.Window(r.Context())
	if err != nil {
		return err
	}
	if since != nil && !plan.SinceFound {
		if _, err := s.objects.Commit(r.Context(), c.repo, *since, func(size int64) error { return hold.grow(readCost(size, 3)) }); errors.Is(err, store.ErrNotFound) {
			return store.ErrInvalid
		} else if err != nil {
			return err
		}
	}
	window := api.HistoryWindow{V: 1, Commits: make([]string, len(plan.Commits)), SinceFound: plan.SinceFound, Complete: plan.Complete}
	if since != nil {
		window.Since = since.String()
	}
	for i, sha := range plan.Commits {
		window.Commits[i] = sha.String()
	}
	head, err := json.Marshal(window)
	if err != nil {
		return err
	}
	w.Header().Set("Content-Type", api.HistoryPackType)
	w.Header().Set("ETag", etag)
	w.Header().Set("Cache-Control", "private, max-age=31536000, immutable")
	w.Header().Set("Vary", "Authorization")
	w.WriteHeader(http.StatusOK)
	out := bufio.NewWriterSize(w, 64<<10)
	rc := http.NewResponseController(w)
	err = s.writeHistory(r, out, rc, answer, head, plan)
	if err != nil {
		if clientCanceled(r, err) {
			panic(http.ErrAbortHandler)
		}
		_ = api.WriteErrorFrame(out, s.streamError(r, err))
	} else {
		_ = api.WriteEndFrame(out)
	}
	_ = out.Flush()
	_ = rc.Flush()
	return nil
}

func (s *Server) writeHistory(r *http.Request, out *bufio.Writer, rc *http.ResponseController, answer *store.HistoryAnswer, head []byte, plan store.History) error {
	if err := api.WriteHistoryFrame(out, api.FrameHistoryWindow, head); err != nil {
		return err
	}
	if err := out.Flush(); err != nil {
		return err
	}
	_ = rc.Flush()
	for i := 0; ; i++ {
		pack, ok, err := answer.Pack(r.Context(), i)
		if err != nil {
			return err
		}
		if !ok {
			break
		}
		if len(pack) > api.MaxHistoryPackFrame {
			return fmt.Errorf("server: a history pack of %d bytes passes the frame limit", len(pack))
		}
		if err := api.WriteHistoryFrame(out, api.FrameHistoryPack, pack); err != nil {
			return err
		}
		if err := out.Flush(); err != nil {
			return err
		}
		_ = rc.Flush()
	}
	if len(plan.Large) == 0 {
		return nil
	}
	large := api.HistoryLarge{Large: make([]api.HistoryLargeBlob, len(plan.Large))}
	for i, l := range plan.Large {
		large.Large[i] = api.HistoryLargeBlob{SHA: l.SHA.String(), Size: l.Size}
	}
	raw, err := json.Marshal(large)
	if err != nil {
		return err
	}
	return api.WriteHistoryFrame(out, api.FrameHistoryLarge, raw)
}

func sinceTag(since *gitpack.SHA) string {
	if since == nil {
		return "0"
	}
	return since.String()
}
