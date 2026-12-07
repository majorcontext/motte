package baseline

import (
	"context"
	"net/http"
	"time"

	"github.com/majorcontext/motte/client"
	"github.com/majorcontext/motte/grant"
)

type signer struct {
	s    grant.Signer
	repo string
}

var sharedHTTP = &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: 256, IdleConnTimeout: 30 * time.Second}}

func (g signer) mint(scope grant.Scope) string {
	c := grant.Claims{Scope: scope, Repo: g.repo, Exp: time.Now().Add(grant.MaxLife(scope)).Unix()}
	if scope == grant.ScopeMerge {
		c.Refs = []string{"*"}
	}
	tok, err := g.s.Mint(c)
	if err != nil {
		panic(err)
	}
	return tok
}

func (g signer) nodeClient(url, ws string, epoch uint64) *client.Client {
	node := func(context.Context) (string, error) {
		return g.s.Mint(grant.Claims{Scope: grant.ScopeNode, WS: ws, Epoch: epoch, Repo: g.repo, Exp: time.Now().Add(grant.NodeLife).Unix()})
	}
	return client.New(url, node, client.WithBudget(2*time.Minute), client.WithHTTPClient(sharedHTTP))
}

func (g signer) client(url string, scope grant.Scope) *client.Client {
	return client.New(url, func(context.Context) (string, error) { return g.mint(scope), nil }, client.WithBudget(2*time.Minute), client.WithHTTPClient(sharedHTTP))
}
