// Package volume is the contract between a caller's sandbox driver and the node plugin: the volume attributes of a workspace.
package volume

import (
	"encoding/json"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/strictjson"
)

// GrantEnv names the environment variable that carries a bearer grant to motte-vfsd.
const GrantEnv = "MOTTE_VFS_GRANT"

// GrantRefused is the text of the error that the node plugin returns when the store refuses a node grant.
const GrantRefused = "the store refused the node grant"

// The workspace sees the control socket of its mount at CtlDir/CtlSocket, bound by a volume with CtlAttributes.
const (
	CtlDir     = "/run/motte-vfs"
	CtlSocket  = "ctl.sock"
	SockEnv    = "MOTTE_VFS_SOCK"
	PodUIDAttr = "csi.storage.k8s.io/pod.uid"
	// PodNamespaceAttr is the namespace of the pod. The kubelet sets it when the CSIDriver has podInfoOnMount.
	PodNamespaceAttr = "csi.storage.k8s.io/pod.namespace"
	kindAttr         = "volume"
	kindCtl          = "ctl"
)

// CtlAttributes returns the attributes of the volume that binds the control socket of one workspace into a pod. A pod
// with two workspace volumes has two control socket volumes.
func CtlAttributes(workspace string) map[string]string {
	return map[string]string{kindAttr: kindCtl, "workspace": workspace}
}

// IsCtl reports whether attrs are the attributes of a control socket volume.
func IsCtl(attrs map[string]string) bool { return attrs[kindAttr] == kindCtl }

var workspaceID = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

// ValidWorkspace reports whether id can name a workspace. The node plugin uses it as a directory name.
func ValidWorkspace(id string) bool { return workspaceID.MatchString(id) }

// LayerEnv holds what the repository cannot know. The path where the workspace sees its tree is in the key, because
// package managers write it into files.
type LayerEnv struct {
	Platform string            `json:"platform"`
	Mount    string            `json:"mount"`
	Tools    map[string]string `json:"tools"`
}

const (
	layerEnvAttr    = "layer-env"
	maxLayerEnvAttr = 4 << 10
)

// KubeletAttrPrefix starts the name of every attribute that the kubelet adds to a publish request.
const KubeletAttrPrefix = "csi.storage.k8s.io/"

// UnknownAttributes returns, sorted, the names in attrs that this build does not read for the kind of the volume.
// The attributes that the kubelet adds are not among them. The plugin refuses a volume that has one.
func UnknownAttributes(attrs map[string]string) []string {
	known := []string{"workspace", "epoch", "repo", "commit", "runtime", layerEnvAttr}
	switch attrs[kindAttr] {
	case kindCtl:
		known = []string{kindAttr, "workspace"}
	case kindRepos:
		known = []string{kindAttr, "workspace", "attach-url", "attach-budget"}
	}
	var out []string
	for k := range attrs {
		if !strings.HasPrefix(k, KubeletAttrPrefix) && !slices.Contains(known, k) {
			out = append(out, k)
		}
	}
	slices.Sort(out)
	return out
}

// Publication is what the caller tells the node plugin about one workspace volume. It travels as the
// volume attributes of the inline CSI volume of the pod.
type Publication struct {
	Workspace string
	Epoch     uint64
	Repo      string // "<prefix>:<path>"
	Commit    string
	// Runtime names the sandbox runtime of the node; it only labels telemetry.
	Runtime string
	// LayerEnv, when set, lets the plugin mount the layers that the commit declares.
	LayerEnv *LayerEnv
}

// Attributes returns the CSI volume attributes of p.
func (p Publication) Attributes() map[string]string {
	attrs := map[string]string{
		"workspace": p.Workspace, "epoch": strconv.FormatUint(p.Epoch, 10), "repo": p.Repo, "commit": p.Commit, "runtime": p.Runtime,
	}
	if p.LayerEnv != nil {
		raw, _ := json.Marshal(p.LayerEnv)
		attrs[layerEnvAttr] = string(raw)
	}
	return attrs
}

// ParsePublication reads the volume attributes of a publish request.
func ParsePublication(attrs map[string]string) (Publication, error) {
	epoch, err := strconv.ParseUint(attrs["epoch"], 10, 64)
	if err != nil {
		return Publication{}, fmt.Errorf("vfs: the epoch attribute is no unsigned number")
	}
	p := Publication{Workspace: attrs["workspace"], Epoch: epoch, Repo: attrs["repo"], Commit: attrs["commit"], Runtime: attrs["runtime"]}
	if !ValidWorkspace(p.Workspace) || p.Repo == "" {
		return Publication{}, fmt.Errorf("vfs: the volume attributes name no valid workspace or no repo")
	}
	if _, err := gitpack.ParseSHA(p.Commit); err != nil {
		return Publication{}, fmt.Errorf("vfs: the commit attribute is no commit name of 40 hexadecimal digits")
	}
	if raw := attrs[layerEnvAttr]; raw != "" {
		if len(raw) > maxLayerEnvAttr {
			return Publication{}, fmt.Errorf("vfs: layer-env attribute is over %d bytes", maxLayerEnvAttr)
		}
		var env LayerEnv
		if err := strictjson.Decode([]byte(raw), &env); err != nil {
			return Publication{}, fmt.Errorf("vfs: the layer-env attribute is no JSON object with only the members platform, mount and tools, each once")
		}
		p.LayerEnv = &env
	}
	return p, nil
}
