// Package ctl serves the control protocol of a workspace: one JSON object for each line over a unix socket. The
// fixtures in testdata/ctl at the repository root pin each operation and its errors.
package ctl

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/client"
)

// Code is the machine-readable cause of an error answer. The store codes of package api pass through, so the
// complete list is these and the codes of api.
type Code string

const (
	CodeInvalidRequest   Code = "invalid_request"
	CodeUnknownOp        Code = "unknown_op"
	CodeLineTooLong      Code = "line_too_long"
	CodeStoreUnavailable Code = "store_unavailable"
	CodeBusy             Code = "busy"
	CodeInternal         Code = Code(api.CodeInternal)
	CodeObjectTooLarge   Code = Code(api.CodeObjectTooLarge)
	CodeClaimLost        Code = Code(api.CodeClaimLost)
	CodeForbidden        Code = Code(api.CodeRepoForbidden)
)

type request struct {
	Op          string   `json:"op"`
	Traceparent string   `json:"traceparent"`
	Expect      int64    `json:"expect"`
	Heads       []string `json:"heads"`
	Name        string   `json:"name"`
	Commit      string   `json:"commit"`
	Delete      bool     `json:"delete"`
	Wait        bool     `json:"wait"`
	Generation  int64    `json:"generation"`

	SHA     string       `json:"sha"`
	Type    string       `json:"type"`
	Data    string       `json:"data"`
	Objects []api.Object `json:"objects"`
	SHAs    []string     `json:"shas"`
	Limit   int          `json:"limit"`
	MaxSize int64        `json:"max_size"`

	Offset *int64 `json:"offset"`
	Length int64  `json:"length"`
	Size   *int64 `json:"size"`
	Handle string `json:"handle"`

	Epoch uint64 `json:"epoch"`
	Grant string `json:"grant"`

	Index *int   `json:"index"`
	Key   string `json:"key"`

	Add    []string `json:"add"`
	Remove []string `json:"remove"`
	Clear  bool     `json:"clear"`

	Skip  []string `json:"skip"`
	Since string   `json:"since"`

	Cached bool `json:"cached"`

	Count int `json:"count"`

	ID  string    `json:"id"`
	Ops []smallOp `json:"ops"`
}

type smallOp struct {
	Type string `json:"type"`
	SHA  string `json:"sha"`
	Data string `json:"data"`
}

// failure is the answer to a request that did not succeed. Ref is the stored ref of a lost ref swap.
type failure struct {
	Err  string   `json:"err"`
	Code Code     `json:"code"`
	Ref  *api.Ref `json:"ref,omitempty"`
	Home string   `json:"home,omitempty"`
}

// newFailure builds an error answer. The text always contains the code, because a released shim matches the text
// of an answer (such as "too_large" or "vcs_claim_lost") and ignores the code. Only unknown_op keeps its own text.
func newFailure(code Code, msg string) failure {
	if code != CodeUnknownOp && !strings.Contains(msg, string(code)) {
		msg += " (" + string(code) + ")"
	}
	return failure{Err: msg, Code: code}
}

func invalid(format string, a ...any) failure {
	return newFailure(CodeInvalidRequest, fmt.Sprintf(format, a...))
}

func internal(err error) failure { return newFailure(CodeInternal, err.Error()) }

// StoreCode is the code of an error of a store call: the code of the store answer, or store_unavailable when the call
// got no answer.
func StoreCode(err error) Code {
	var ce *client.Error
	if errors.As(err, &ce) && ce.Code != "" {
		return Code(ce.Code)
	}
	return CodeStoreUnavailable
}

// storeFail answers an error of a store call with its StoreCode.
func storeFail(err error) failure {
	f := newFailure(StoreCode(err), err.Error())
	var answer *client.Error
	if errors.As(err, &answer) {
		f.Home, _ = answer.Details["home"].(string)
	}
	if errors.Is(err, client.ErrGenerationConflict) {
		if ref, ok := client.CurrentRef(err); ok {
			f.Ref = &ref
		}
	}
	return f
}

// Boot names this daemon process. A change token is valid only within one process, so a client that keeps a token
// across calls keeps this value with it.
var bootID = func() string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}()

type walkAnswer struct {
	Objects []api.Object `json:"objects"`
}

type whoamiAnswer struct {
	Workspace string `json:"workspace"`
	Instance  string `json:"instance"`
	Epoch     uint64 `json:"epoch"`
}

type tokenAnswer struct {
	Boot         string `json:"boot"`
	Token        string `json:"token"`
	BaseTree     string `json:"base_tree"`
	UpperEntries *int64 `json:"upper_entries,omitempty"`
}

type spansAnswer struct {
	Queued bool `json:"queued"`
}

type dirtyAnswer struct {
	tokenAnswer
	Entries   []DirtyEntry `json:"entries"`
	Unchanged bool         `json:"unchanged,omitempty"`
}

type changesAnswer struct {
	tokenAnswer
	Changes []ChangeEntry `json:"changes"`
}

// DirtyEntry is one path that the upper directory changes against the base tree.
type DirtyEntry struct {
	Path   string `json:"path"`
	Kind   string `json:"kind"` // file, symlink, dir, deleted
	Exec   bool   `json:"exec,omitempty"`
	Opaque bool   `json:"opaque,omitempty"`
	// Ctime is the host change time in nanoseconds of a regular file that holds its data. A write through
	// a shared mapping moves it while the sandbox metadata cache keeps the old lstat.
	Ctime int64 `json:"ctime_ns,omitempty"`
}

// ChangeEntry is one file whose content in the view differs from the base tree.
// The SHAs are git blob names; an absent side has no SHA and mode 0.
type ChangeEntry struct {
	Path    string `json:"path"`
	Status  string `json:"status"`
	OldSHA  string `json:"old_sha,omitempty"`
	OldMode uint32 `json:"old_mode,omitempty"`
	OldSize int64  `json:"old_size,omitempty"`
	NewSHA  string `json:"new_sha,omitempty"`
	NewMode uint32 `json:"new_mode,omitempty"`
	Size    int64  `json:"size,omitempty"`
}

// Stats are the counters of the node cache.
type Stats struct {
	BlobHits   int64 `json:"blob_hits"`
	BlobMisses int64 `json:"blob_misses"`
	TreeCalls  int64 `json:"tree_calls"`
	// Calls holds, by kind of call, what the calls did since the workspace opened. It never resets.
	Calls map[string]CallTotal `json:"calls,omitempty"`
}

// CallTotal is what the calls of one kind did since the workspace opened.
type CallTotal struct {
	Count   uint64 `json:"count"`
	TotalUS int64  `json:"total_us"`
	MaxUS   int64  `json:"max_us"`
}

type (
	empty     struct{}
	shaAnswer struct {
		SHA string `json:"sha"`
	}
	shasAnswer struct {
		SHAs []string `json:"shas"`
	}
	objectAnswer struct {
		Type string `json:"type"`
		Data string `json:"data"`
	}
	dataAnswer struct {
		Data string `json:"data"`
	}
	datasAnswer struct {
		Datas []string `json:"datas"`
		Large []int    `json:"large"`
	}
	presentAnswer struct {
		Present []bool `json:"present"`
	}
	opHeadsAnswer struct {
		Gen   int64    `json:"gen"`
		Heads []string `json:"heads"`
	}
	refsAnswer struct {
		Refs []api.Ref `json:"refs"`
	}
	refAnswer struct {
		Ref api.Ref `json:"ref"`
	}
)
