package volume

import (
	"fmt"
	"net/url"
	"time"
)

const kindRepos = "repos"

// Bounds of the attach budget, the longest time that a lookup waits for an attach.
const (
	DefaultAttachBudget = 30 * time.Second
	MinAttachBudget     = time.Second
	MaxAttachBudget     = 5 * time.Minute
)

// Repos is a volume that shows the repositories that a control plane lets the pod see, each at /repos/<owner>/<name>
// of the mount, read-only. A pod has one.
type Repos struct {
	// Workspace is the main workspace of the pod. It labels telemetry.
	Workspace string
	// AttachURL is where the node asks for an attach (see package attach).
	AttachURL string
	// Budget is the longest time that a lookup waits for an attach. Zero is DefaultAttachBudget.
	Budget time.Duration
}

// Attributes returns the CSI volume attributes of r.
func (r Repos) Attributes() map[string]string {
	attrs := map[string]string{kindAttr: kindRepos, "workspace": r.Workspace, "attach-url": r.AttachURL}
	if r.Budget != 0 {
		attrs["attach-budget"] = r.Budget.String()
	}
	return attrs
}

// IsRepos reports whether attrs are the attributes of a repos volume.
func IsRepos(attrs map[string]string) bool { return attrs[kindAttr] == kindRepos }

// ParseRepos reads the volume attributes of a repos volume.
func ParseRepos(attrs map[string]string) (Repos, error) {
	if !IsRepos(attrs) {
		return Repos{}, fmt.Errorf("vfs: not a repos volume")
	}
	r := Repos{Workspace: attrs["workspace"], AttachURL: attrs["attach-url"], Budget: DefaultAttachBudget}
	if !ValidWorkspace(r.Workspace) {
		return Repos{}, fmt.Errorf("vfs: the volume attributes name no valid workspace")
	}
	u, err := url.Parse(r.AttachURL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil {
		return Repos{}, fmt.Errorf("vfs: attach-url is no http or https URL without a user")
	}
	if raw := attrs["attach-budget"]; raw != "" {
		d, err := time.ParseDuration(raw)
		if err != nil || d < MinAttachBudget || d > MaxAttachBudget {
			return Repos{}, fmt.Errorf("vfs: attach-budget is no duration from %v to %v", MinAttachBudget, MaxAttachBudget)
		}
		r.Budget = d
	}
	return r, nil
}
