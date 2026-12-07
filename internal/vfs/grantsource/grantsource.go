package grantsource

import "context"

type Source interface {
	Grant(ctx context.Context) (string, error)
}

type Static string

func (s Static) Grant(context.Context) (string, error) { return string(s), nil }
