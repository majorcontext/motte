package meta

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"strconv"
	"strings"
	"time"
)

// ErrBadCursor is an audit cursor that Audit did not issue.
var ErrBadCursor = errors.New("meta: bad audit cursor")

// Actor is who made a write: the principal, the device key and the agent key that signed it, a label that the device
// gave the agent, the class of the signing key, and the ID of the request that wrote.
type Actor struct {
	Principal, Device, Agent, Label, RequestID string
	Class                                      KeyClass
}

// AuditEntry is one row of the audit trail. AppendAudit sets ID and At when they are empty.
type AuditEntry struct {
	ID                       string
	At                       time.Time
	Route, Repo, Ref, Result string
	Actor                    Actor
	RequestID                string
}

// AuditFilter selects entries. An empty field matches every entry; Kid matches the device or the agent of the actor.
type AuditFilter struct {
	Principal, Kid, Repo string
	Since                time.Time
}

// AuditStore keeps the audit trail of writes.
type AuditStore interface {
	// AppendAudit stores e. ErrExists when e.ID exists.
	AppendAudit(ctx context.Context, e AuditEntry) error
	// Audit lists at most limit entries that match f, newest first, ties by ID descending. cursor is empty for the
	// first page and the returned cursor for the next; the returned cursor is empty after the last page. A page
	// holds the entries that are older than the cursor, so a write between two calls never moves a page.
	// ErrBadCursor.
	Audit(ctx context.Context, f AuditFilter, cursor string, limit int) ([]AuditEntry, string, error)
}

// NewAuditID returns a random audit entry ID: "au_" and 32 hex digits.
func NewAuditID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return "au_" + hex.EncodeToString(b[:])
}

// MaxAuditPage is the most entries that one Audit call returns.
const MaxAuditPage = 1000

// AuditLimit clamps a requested page size to 1..MaxAuditPage, 100 for a request of zero or less.
func AuditLimit(n int) int {
	switch {
	case n <= 0:
		return 100
	case n > MaxAuditPage:
		return MaxAuditPage
	}
	return n
}

// AuditCursor encodes the position after e in the newest-first order.
func AuditCursor(e AuditEntry) string {
	return strconv.FormatInt(e.At.UnixMicro(), 10) + "." + e.ID
}

// ParseAuditCursor decodes an AuditCursor. ErrBadCursor for any other text.
func ParseAuditCursor(c string) (time.Time, string, error) {
	n, id, found := strings.Cut(c, ".")
	micros, err := strconv.ParseInt(n, 10, 64)
	if !found || err != nil || id == "" {
		return time.Time{}, "", ErrBadCursor
	}
	return time.UnixMicro(micros).UTC(), id, nil
}

// RefAuditResult is the Result of the audit entry of a ref write, by the commits that it moved.
func RefAuditResult(old, new string) string {
	switch {
	case old == "":
		return "created"
	case new == "":
		return "deleted"
	}
	return "updated"
}

// RefAuditRoute is the Route of the audit entry of a ref write.
const RefAuditRoute = "ref"

// RefAudit returns the audit entry of the write of ref name of repo from commit old to commit new. The backend sets At.
func RefAudit(repo, name, old, new string, a Actor) AuditEntry {
	return AuditEntry{ID: NewAuditID(), Route: RefAuditRoute, Repo: repo, Ref: name, Result: RefAuditResult(old, new), Actor: a, RequestID: a.RequestID}
}

// AuditPage cuts rows, which a backend read with a limit of one more than limit, to a page and the cursor of the
// next page, which is empty when no row is left.
func AuditPage(rows []AuditEntry, limit int) ([]AuditEntry, string) {
	if len(rows) <= limit {
		return rows, ""
	}
	rows = rows[:limit]
	return rows, AuditCursor(rows[limit-1])
}
