package server

import (
	"context"
	"go.majorcontext.com/motte/internal/bucket"
	"io"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/store"
	"go.majorcontext.com/motte/meta"
)

// objects is the object service that the handlers call.
type objects interface {
	Reserve(ctx context.Context, bytes int64) (release func(), err error)
	TryReserve(bytes int64) (release func(), ok bool)
	RepoBucket(repo store.Repo) (bucket.Store, error)
	KeptTreeIndex(ctx context.Context, repo store.Repo, tree gitpack.SHA, ensure func(int64) error) ([]byte, error)
	CollectRetired(ctx context.Context, repo store.Repo, files int) (int, error)
	FenceSearch(ctx context.Context, repo store.Repo, key string) error
	ReserveLand(ctx context.Context, bytes int64) (release func(), err error)
	Commit(ctx context.Context, repo store.Repo, sha gitpack.SHA, grow func(size int64) error) (store.CommitInfo, error)
	File(ctx context.Context, repo store.Repo, commit gitpack.SHA, path string, max int64, grow func(size int64) error) ([]byte, error)
	TreeBulk(ctx context.Context, repo store.Repo, sha gitpack.SHA, maxEntries int, grow func(treeBytes int64) error) ([]store.Tree, error)
	CommitWalkNear(ctx context.Context, repo store.Repo, sha gitpack.SHA, limit int, maxBytes int64, grow func(held, footprint int64) error, near *store.Near) ([]store.RawCommit, error)
	HistoryPack(ctx context.Context, repo store.Repo, tip gitpack.SHA, n int, since *gitpack.SHA) (*store.HistoryAnswer, error)
	HistoryStats() store.HistoryStats
	WaitKept()
	StopKept()
	StopLoads()
	TreeIndex(ctx context.Context, repo store.Repo, tree gitpack.SHA, ensure func(int64) error, idle func()) ([]byte, error)
	KeepWalk(repo store.Repo, ref string, gen int64, tip gitpack.SHA)
	Blobs(ctx context.Context, repo store.Repo, shas []gitpack.SHA, grow func(size int64) error) ([][]byte, error)
	BlobsEach(ctx context.Context, repo store.Repo, shas []gitpack.SHA, grow func(size int64) error, fn func(sha gitpack.SHA, data []byte) error) error
	BlobsEachWith(ctx context.Context, repo store.Repo, shas []gitpack.SHA, grow func(size int64) error, pool store.BlobPool, fn func(sha gitpack.SHA, data []byte) error) error
	Has(ctx context.Context, repo store.Repo, shas []gitpack.SHA) ([]bool, error)
	Get(ctx context.Context, repo store.Repo, sha gitpack.SHA) (gitpack.Type, []byte, error)
	PutObjects(ctx context.Context, repo store.Repo, objs []gitpack.Object) ([]gitpack.SHA, error)
	Name(ctx context.Context, repo store.Repo, o gitpack.Object) (gitpack.SHA, error)
	Reader(ctx context.Context, repo store.Repo) (*store.Reader, error)
	ReceivePack(ctx context.Context, repo store.Repo, pack []byte, held func(int64) error) error
	ReceiveClosed(ctx context.Context, repo store.Repo, pack []byte, want gitpack.SHA, held func(int64) error) error
	ImportPack(ctx context.Context, repo store.Repo, id string, idx, pack []byte) error
	ImportWhole(ctx context.Context, repo store.Repo, id string, idx, pack []byte) error
	PutBlob(ctx context.Context, repo store.Repo, sha gitpack.SHA, size int64, r io.Reader) error
	PutLayerChunk(ctx context.Context, repo store.Repo, name string, body store.ChunkBody, keep func(context.Context, meta.LayerChunk) (meta.LayerChunk, error)) (meta.LayerChunk, error)
	OpenLayerChunk(ctx context.Context, repo store.Repo, c meta.LayerChunk) (io.ReadCloser, error)
	OpenBlob(ctx context.Context, repo store.Repo, sha gitpack.SHA, grow func(size int64) error) (int64, io.ReadCloser, error)
	Warm(ctx context.Context, repos []store.Repo, parallel int) error
	WarmRecords(ctx context.Context, repos []store.Repo, layerBytes, totalBytes int64) (store.WarmedRecords, error)
	MaintainWithin(ctx context.Context, repo store.Repo, b store.Budgets) (store.Result, error)
	PurgeRepoKeys(ctx context.Context, repo store.Repo, after string, limit int) (last string, n int, err error)
	PurgeOpKeys(ctx context.Context, ws, after string, limit int) (last string, n int, err error)
	Forget(repo store.Repo, workspaces []string)
	CacheStats() store.CacheStats
	MaintStats() store.MaintStats
	NativeStats() store.NativeStats
	NativeRepos() []store.NativeRepoStats
	CachedOp(ctx context.Context, ws string, kind store.OpKind, id string) (data []byte, release func(), err error)
	GetOp(ctx context.Context, ws string, kind store.OpKind, id string) ([]byte, error)
	PackStateOf(ctx context.Context, repo store.Repo, shas []gitpack.SHA) (store.PackState, error)
	Drain(ctx context.Context, repo store.Repo, lim store.DrainLimits) (store.DrainResult, error)
	GetOpIn(ctx context.Context, repo store.Repo, ws string, kind store.OpKind, id string) ([]byte, error)
	PutOpLive(ctx context.Context, ws string, kind store.OpKind, id string, data []byte, live func(context.Context) error) error
	WithRepoLock(ctx context.Context, repo store.Repo, f func() error) error
}

func refView(r meta.Ref) api.Ref {
	return api.Ref{Name: r.Name, Commit: r.Commit, Generation: r.Generation}
}

func opHeadsView(h meta.OpHeads) api.OpHeads {
	return api.OpHeads{Epoch: h.Epoch, Generation: h.Generation, Heads: h.Heads}
}
