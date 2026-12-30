package server

import (
	"go.majorcontext.com/motte/internal/store"
	"time"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/gitproto"
	"go.majorcontext.com/motte/meta"
)

// Limits are the size limits of one server. A zero field takes its default, which is the value of the spec.
type Limits struct {
	// Object is the largest object that a put accepts, in bytes.
	Object int
	// DecodeWindow bounds the JSON text that the decoder of an object put holds for one object: 16 MiB in base64 and
	// some slack.
	DecodeWindow int64
	// TreeReserve is the first reservation of a tree read, and TreeSlack the fixed part of every later one.
	TreeReserve, TreeSlack int64
	// FetchLarge is the reservation above which a fetch takes one of the FetchSlots slots of large fetches, which a
	// clone of a large repository needs. Without the slots, a few clones hold the whole memory budget for as long as
	// they run.
	FetchLarge int64
	FetchSlots int
	// BodyTimeout is the longest that the body of a request takes to arrive once the server reads it, and the longest
	// that a body can hold up a request that does not read it. A large upload has more time.
	BodyTimeout time.Duration
	// BodyStart is the longest that the first byte of a body takes to arrive before the request takes a place or memory
	// for the body, and BodyPause the longest that a body that has begun waits for its next bytes. The default of each is
	// 10 seconds, and not more than BodyTimeout.
	BodyStart, BodyPause time.Duration
	LayerBulk            int
	LayerRows            int
	LayerBytes           int64
	LayerAge             time.Duration
	// LayerTimeout is the time limit of the closure check of one PUT of a layer.
	LayerTimeout time.Duration
	// LayerBulkBytes is the most tree bytes that one bulk read of the closure check holds.
	LayerBulkBytes int64
	// PositionPage is the most positions that one unit or one backfill page writes. A larger write is staged in pages.
	PositionPage int
	// WriteStall is the longest that a write of one chunk of a response waits for its client to read. Zero takes 5 seconds.
	WriteStall time.Duration
	// MemoryWait is the longest wait of a request for the memory budget. The default, 6 minutes, is not shorter than the
	// time limits of the known clients, which do not repeat a request that is refused as busy.
	MemoryWait time.Duration
	// HomeWait is the longest that a request waits for the copy of a commit from or to the home of its repository,
	// HomeCall the time limit of a read or a write of refs there, and HomeIdle the longest wait of a copy for its next
	// part.
	HomeWait, HomeCall, HomeIdle time.Duration
	// AncestorWalk is the most commits that a walk visits to prove that a new tip descends from the recorded one. The
	// default, 65,536, is the most that the memory of the walk allows.
	AncestorWalk int
	// HomeHistory is the most names that a push to a home, and the proof of a move back, hold in their sets. The
	// default, gitproto.MaxTracked, is also the largest value.
	HomeHistory          int
	SearchFiles          int
	SearchDeadline       time.Duration
	HistoryDeadline      time.Duration
	HistoryPage          int64
	HistoryTrees         int64
	HistoryEntries       int
	HistoryCommitData    int64
	HistoryCommitChanges int64
	HistoryCommitTrees   int64
	HistoryCommitEntries int
	HistorySteps         int
	HistoryCommits       int
	HistoryPath          int
	HistoryRanges        int
	HistoryRequestRanges int
	// SmallDrain bounds the drain of one ref or land request. A zero field takes its default.
	SmallDrain store.DrainLimits
	// SmallAdmission holds the marks, in body bytes of one repo, at which a replica stops and again takes small commits.
	SmallAdmission SmallAdmission
	// History bounds the builds of history packs. The zero value is store.DefaultHistoryLimits.
	History store.HistoryLimits
}

func (l Limits) withDefaults() Limits {
	if l.HomeHistory <= 0 || l.HomeHistory > gitproto.MaxTracked {
		l.HomeHistory = gitproto.MaxTracked
	}
	if l.AncestorWalk <= 0 || l.AncestorWalk > upstreamWalkMax {
		l.AncestorWalk = upstreamWalkMax
	}
	if l.MemoryWait <= 0 {
		l.MemoryWait = 6 * time.Minute
	}
	if l.BodyTimeout <= 0 {
		l.BodyTimeout = 30 * time.Second
	}
	if l.BodyStart <= 0 {
		l.BodyStart = min(10*time.Second, l.BodyTimeout)
	}
	if l.BodyPause <= 0 {
		l.BodyPause = min(10*time.Second, l.BodyTimeout)
	}
	if l.HomeWait <= 0 {
		l.HomeWait = 20 * time.Second
	}
	if l.HomeCall <= 0 {
		l.HomeCall = 5 * time.Second
	}
	if l.HomeIdle <= 0 {
		l.HomeIdle = time.Minute
	}
	if l.SearchFiles <= 0 {
		l.SearchFiles = searchScanFiles
	}
	if l.History == (store.HistoryLimits{}) {
		l.History = store.DefaultHistoryLimits
	}
	if l.SmallDrain.Bodies <= 0 {
		l.SmallDrain.Bodies = smallDrainBodies
	}
	if l.SmallDrain.Bytes <= 0 {
		l.SmallDrain.Bytes = smallDrainBytes
	}
	if l.SmallAdmission == (SmallAdmission{}) {
		l.SmallAdmission = SmallAdmission{High: smallHighWater, Low: smallLowWater}
	}
	if l.SearchDeadline <= 0 {
		l.SearchDeadline = searchDeadline
	}
	if l.HistoryDeadline <= 0 {
		l.HistoryDeadline = 10 * time.Second
	}
	if l.HistoryPage <= 0 {
		l.HistoryPage = 4 << 20
	}
	if l.HistoryTrees <= 0 {
		l.HistoryTrees = 32 << 20
	}
	if l.HistoryEntries <= 0 {
		l.HistoryEntries = 1 << 20
	}
	if l.HistoryCommitData <= 0 {
		l.HistoryCommitData = 256 << 10
	}
	if l.HistoryCommitChanges <= 0 {
		l.HistoryCommitChanges = 1 << 20
	}
	if l.HistoryCommitTrees <= 0 {
		l.HistoryCommitTrees = 8 << 20
	}
	if l.HistoryCommitEntries <= 0 {
		l.HistoryCommitEntries = 262144
	}
	if l.HistorySteps <= 0 {
		l.HistorySteps = 262144
	}
	if l.HistoryCommits <= 0 {
		l.HistoryCommits = 65536
	}
	if l.HistoryPath <= 0 {
		l.HistoryPath = 4096
	}
	if l.HistoryRanges <= 0 {
		l.HistoryRanges = 64
	}
	l.HistoryRanges = min(l.HistoryRanges, 1024)
	if l.HistoryRequestRanges <= 0 {
		l.HistoryRequestRanges = 32
	}
	l.HistoryRequestRanges = min(l.HistoryRequestRanges, l.HistoryRanges)
	if l.Object <= 0 {
		l.Object = gitpack.MaxObjectBytes
	}
	if l.DecodeWindow <= 0 {
		l.DecodeWindow = 24 << 20
	}
	if l.TreeReserve <= 0 {
		l.TreeReserve = 8 << 20
	}
	if l.TreeSlack <= 0 {
		l.TreeSlack = 8 << 20
	}
	if l.FetchLarge <= 0 {
		l.FetchLarge = 32 << 20
	}
	if l.FetchSlots <= 0 {
		l.FetchSlots = 4
	}
	if l.LayerBulk <= 0 {
		l.LayerBulk = 1 << 20
	}
	if l.LayerRows <= 0 {
		l.LayerRows = 16
	}
	if l.LayerBytes <= 0 {
		l.LayerBytes = 16 << 30
	}
	if l.LayerBulkBytes <= 0 {
		l.LayerBulkBytes = 32 << 20
	}
	if l.LayerTimeout <= 0 {
		l.LayerTimeout = 5 * time.Minute
	}
	if l.PositionPage <= 0 {
		l.PositionPage = meta.InlinePositions
	}
	if l.LayerAge <= 0 {
		l.LayerAge = 30 * 24 * time.Hour
	}
	return l
}
