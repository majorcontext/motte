package ctl

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"net/http"
	"time"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/internal/vfs/store"
)

const (
	smallMaxItems = 128
	smallMaxBody  = 256 << 10

	drainHintBudget = 8 * time.Second
)

func (s *Server) commitSmall(ctx context.Context, st store.SmallCommitter, rq request) any {
	if rq.ID == "" || len(rq.Heads) == 0 || rq.Expect < 0 {
		return invalid("ctl: commitsmall needs an id, heads and a generation of at least 0")
	}
	gen := s.knownPresent.generation()
	objs, names, _, bad := decodeObjects(rq.Objects)
	if bad != nil {
		return *bad
	}
	var body []byte
	var items []api.CommitSmallItem
	for i, o := range objs {
		items = append(items, api.CommitSmallItem{Scope: "repo", Kind: "git", ID: names[i].String(), Type: o.Type.String(), Offset: len(body), Length: len(o.Data)})
		body = append(body, o.Data...)
	}
	stored := len(body) + len(objs)
	for _, o := range rq.Ops {
		data, err := base64.StdEncoding.DecodeString(o.Data)
		if err != nil || (o.Type != "operations" && o.Type != "views") {
			return invalid("ctl: an op entry is not base64 data of operations or views")
		}
		items = append(items, api.CommitSmallItem{Scope: "workspace", Kind: o.Type, ID: o.SHA, Offset: len(body), Length: len(data)})
		body = append(body, data...)
		stored += len(data)
	}
	if len(items) > smallMaxItems || stored > smallMaxBody {
		return newFailure(CodeObjectTooLarge, "ctl: the operation does not fit one small commit")
	}
	sum := sha256.Sum256(body)
	evGen, start := s.opHeads.begin(), time.Now()
	ctx, cancel := context.WithTimeout(ctx, store.OpHeadsBudget)
	defer cancel()
	rec, err := st.CommitSmall(ctx, api.CommitSmallRequest{
		ID: rq.ID, Digest: hex.EncodeToString(sum[:]), Epoch: s.epoch(), ExpectGeneration: rq.Expect, Heads: rq.Heads,
		Items: items, Body: base64.StdEncoding.EncodeToString(body),
	})
	if err != nil {
		s.opHeads.drop()
		if routeOff(err) {
			return newFailure(CodeUnknownOp, "unknown op")
		}
		return storeFail(err)
	}
	s.keepObjects(gen, objs, names)
	s.opHeads.settled(evGen, api.OpHeads{Generation: rec.Generation, Heads: rec.Heads}, start, s.epoch())
	return opHeadsAnswer{rec.Generation, nonNil(rec.Heads)}
}

func routeOff(err error) bool {
	var ce *client.Error
	return errors.As(err, &ce) && (ce.Status == http.StatusNotFound || ce.Status == http.StatusMethodNotAllowed) && (ce.Code == "" || ce.Code == api.CodeNotFound || ce.Code == api.CodeMethodNotAllowed)
}

func (s *Server) drainSmall(ctx context.Context, st store.SmallDrainer) any {
	ctx, cancel := context.WithTimeout(ctx, drainHintBudget)
	defer cancel()
	if err := st.DrainSmall(ctx); err != nil {
		if routeOff(err) {
			return newFailure(CodeUnknownOp, "unknown op")
		}
		return storeFail(err)
	}
	return empty{}
}
