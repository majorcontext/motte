package main

import (
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"
)

const (
	nodeLabel = "motte.dev/plugin"
	wireLabel = "motte.dev/takeover-wire"
	hashLabel = "controller-revision-hash"

	blue  = "blue"
	green = "green"
	both  = "both"

	// firstWire is the takeover wire of the first release that a live move supports, on both sides. An older plugin does not
	// copy the private mounts of its predecessor and does not know that it served once.
	firstWire = 102
)

// setNames are the DaemonSets of the chart.
var setNames = map[string]string{"motte-vfsd": blue, "motte-vfsd-green": green}

func other(colour string) string {
	if colour == blue {
		return green
	}
	return blue
}

// object holds the fields that the program reads of a node, a pod, a DaemonSet or a ControllerRevision.
type object struct {
	Kind     string
	Metadata struct {
		Name, UID, ResourceVersion string
		Generation                 int64
		CreationTimestamp          time.Time
		DeletionTimestamp          *time.Time
		DeletionGracePeriodSeconds int64
		Labels                     map[string]string
		OwnerReferences            []struct {
			UID        string
			Controller bool
		}
	}
	Revision int64
	Spec     struct {
		NodeName      string
		Unschedulable bool
		Taints        []struct{ Key string }
		Containers    []struct{ Name, Image string }
		Affinity      struct {
			NodeAffinity struct {
				Required struct {
					NodeSelectorTerms []struct {
						MatchFields []struct {
							Key    string
							Values []string
						}
					}
				} `json:"requiredDuringSchedulingIgnoredDuringExecution"`
			}
		}
		Template struct {
			Metadata struct{ Labels map[string]string }
		}
	}
	Status struct {
		ObservedGeneration     int64
		DesiredNumberScheduled int
		Conditions             []struct{ Type, Status, Message string }
		ContainerStatuses      []struct {
			Name         string
			RestartCount int
		}
	}
}

func (o object) owner() string {
	for _, r := range o.Metadata.OwnerReferences {
		if r.Controller {
			return r.UID
		}
	}
	return ""
}

// supported returns the number of a takeover wire, and false for one that is missing, no number or before firstWire.
func supported(wire string) (int, bool) {
	n, err := strconv.Atoi(wire)
	return n, err == nil && n >= firstWire
}

// older says why a live move to the templates is a rollback, or nothing: a template before firstWire, or one with a lower
// wire than a plugin pod of any node, which it returns.
func (c *cluster) older() (*node, string) {
	low, name := 0, ""
	for _, set := range slices.Sorted(maps.Keys(setNames)) {
		wire := c.wires[setNames[set]]
		n, ok := supported(wire)
		if !ok {
			return nil, fmt.Sprintf("the template of %s has the takeover wire %q, and a live move needs %d or later", set, wire, firstWire)
		}
		if name == "" || n < low {
			low, name = n, set
		}
	}
	for _, at := range slices.Sorted(maps.Keys(c.nodes)) {
		n := c.nodes[at]
		for _, p := range slices.Concat(n.pods, n.pending) {
			if wire, ok := supported(p.wire); ok && wire > low {
				return n, fmt.Sprintf("the pod %s on node %s has the takeover wire %q, and the template of %s has only %q", p.name, n.name, p.wire, name, c.wires[setNames[name]])
			}
		}
	}
	return nil, ""
}

// moves says whether a node is in the middle of a move. A node that is to be deleted counts too, because that mark can go
// again.
func (c *cluster) moves(now time.Time, hold time.Duration) bool {
	for _, n := range c.nodes {
		if s := n.state(now, hold); s == moving || s == ending || s == changed {
			return true
		}
	}
	return false
}

// waitsFor returns the node of a pod that the scheduler has not placed. The DaemonSet controller writes it as an affinity to
// the name of the node.
func (o object) waitsFor() string {
	for _, t := range o.Spec.Affinity.NodeAffinity.Required.NodeSelectorTerms {
		for _, f := range t.MatchFields {
			if f.Key == "metadata.name" && len(f.Values) == 1 {
				return f.Values[0]
			}
		}
	}
	return ""
}

type pod struct {
	name, uid, colour, image, wire, hash string
	current                              bool
	// sidecar is a pod that registers the driver itself, so its end unregisters the driver while the other pod serves.
	sidecar  bool
	restarts int
	created  time.Time
	// unplaced is what the scheduler says of a pod that has no node yet.
	unplaced string
	// deleted is the time of the request that ends the pod.
	deleted time.Time
}

type node struct {
	name, version, label     string
	ready, cordoned, leaving bool
	pods                     []pod
	// pending holds the pods that wait for room on the node. Nothing of them runs.
	pending []pod
}

type cluster struct {
	nodes map[string]*node
	// wires holds the takeover wire of the template of each colour.
	wires map[string]string
	// stale says that the controller has not seen the last change of a DaemonSet, so nothing says which pods are current.
	stale bool
	// missing is the number of pods that the DaemonSets still have to create.
	missing int
}

var errOneColour = errors.New("the DaemonSets motte-vfsd and motte-vfsd-green are not both there: turn takeover.colours of the chart on first")

func parseCluster(list []byte) (*cluster, error) {
	var l struct{ Items []object }
	if err := json.Unmarshal(list, &l); err != nil {
		return nil, fmt.Errorf("the answer of kubectl get: %w", err)
	}
	c := &cluster{nodes: map[string]*node{}, wires: map[string]string{}}
	colours := map[string]string{}
	newest := map[string]object{}
	for _, o := range l.Items {
		if colour := setNames[o.Metadata.Name]; o.Kind == "DaemonSet" && colour != "" {
			colours[o.Metadata.UID] = colour
			c.wires[colour] = o.Spec.Template.Metadata.Labels[wireLabel]
			c.stale = c.stale || o.Status.ObservedGeneration != o.Metadata.Generation
			c.missing += o.Status.DesiredNumberScheduled
		}
	}
	if len(colours) != len(setNames) {
		return nil, errOneColour
	}
	for _, o := range l.Items {
		switch o.Kind {
		case "ControllerRevision":
			if colour := colours[o.owner()]; colour != "" && o.Revision > newest[colour].Revision {
				newest[colour] = o
			}
		case "Node":
			n := &node{name: o.Metadata.Name, version: o.Metadata.ResourceVersion, label: o.Metadata.Labels[nodeLabel],
				cordoned: o.Spec.Unschedulable, leaving: o.Metadata.DeletionTimestamp != nil}
			for _, t := range o.Spec.Taints {
				if t.Key == "ToBeDeletedByClusterAutoscaler" || t.Key == "DeletionCandidateOfClusterAutoscaler" {
					n.leaving = true
				}
			}
			for _, s := range o.Status.Conditions {
				n.ready = n.ready || s.Type == "Ready" && s.Status == "True"
			}
			c.nodes[n.name] = n
		}
	}
	for _, o := range l.Items {
		colour := colours[o.owner()]
		placed := o.Spec.NodeName != ""
		n := c.nodes[cmp.Or(o.Spec.NodeName, o.waitsFor())]
		if o.Kind != "Pod" || colour == "" || n == nil {
			continue
		}
		p := pod{name: o.Metadata.Name, uid: o.Metadata.UID, colour: colour, created: o.Metadata.CreationTimestamp,
			wire: o.Metadata.Labels[wireLabel], hash: o.Metadata.Labels[hashLabel]}
		p.current = p.hash != "" && p.hash == newest[colour].Metadata.Labels[hashLabel]
		if d := o.Metadata.DeletionTimestamp; d != nil {
			p.deleted = d.Add(-time.Duration(o.Metadata.DeletionGracePeriodSeconds) * time.Second)
		} else if placed {
			c.missing--
		}
		for _, k := range o.Spec.Containers {
			p.sidecar = p.sidecar || k.Name == "registrar"
			if k.Name == "plugin" {
				p.image = k.Image
			}
		}
		for _, k := range o.Status.ContainerStatuses {
			if k.Name == "plugin" {
				p.restarts = k.RestartCount
			}
		}
		if placed {
			n.pods = append(n.pods, p)
			continue
		}
		for _, s := range o.Status.Conditions {
			if s.Type == "PodScheduled" && s.Status == "False" {
				p.unplaced = s.Message
			}
		}
		n.pending = append(n.pending, p)
	}
	for _, n := range c.nodes {
		slices.SortFunc(n.pods, func(a, b pod) int { return cmp.Or(a.created.Compare(b.created), cmp.Compare(a.name, b.name)) })
	}
	return c, nil
}

// inOrder returns the nodes that have a plugin pod or the label, by name.
func (c *cluster) inOrder() (out []*node) {
	for _, n := range c.nodes {
		if len(n.pods) > 0 || n.label != "" {
			out = append(out, n)
		}
	}
	slices.SortFunc(out, func(a, b *node) int { return cmp.Compare(a.name, b.name) })
	return out
}

type state int

const (
	idle state = iota
	done
	// moving is a node with two colours.
	moving
	// ending is a node whose last label is written and whose old pod is still there.
	ending
	// changed is a node with a pod that its label does not allow and that no move left there.
	changed
)

func (n *node) known() bool {
	return n.label == "" || n.label == blue || n.label == green || n.label == both
}

// colour is the one that the label gives the node alone.
func (n *node) colour() string {
	switch n.label {
	case both:
		return ""
	case green:
		return green
	}
	return blue
}

// skip says in a few words why no move of the node may start now, or nothing. It says nothing about a move that began. The last line of a run counts these words.
func (n *node) skip() string {
	switch {
	case n.leaving:
		return "being deleted"
	case !n.known():
		return "unknown label"
	case !n.ready:
		return "not Ready"
	case n.cordoned:
		return "cordoned"
	case len(n.pods) != 1:
		return "not one plugin pod"
	case !n.pods[0].deleted.IsZero():
		return "plugin pod ending"
	}
	return ""
}

func (n *node) state(now time.Time, hold time.Duration) state {
	colour := n.colour()
	if colour == "" {
		return moving
	}
	if len(n.pods) == 1 && n.pods[0].colour == colour {
		if n.known() && n.pods[0].current && n.pods[0].deleted.IsZero() {
			return done
		}
		return idle
	}
	if !slices.ContainsFunc(n.pods, func(p pod) bool { return p.colour != colour }) {
		return idle
	}
	if n.label != "" && len(n.pods) == 2 && n.pods[0].colour != colour && n.pods[1].colour == colour {
		end := n.pods[0].deleted
		if end.IsZero() {
			end = now
		}
		// A move writes the last label only after the new pod was good for hold. A pod that is younger than that came from
		// a label that somebody else changed.
		if end.Sub(n.pods[1].created) >= hold {
			return ending
		}
	}
	return changed
}

// status is one answer of motte-vfsd csi-status.
type status struct {
	// silent is a call that failed, which says nothing about the plugin.
	silent bool
	role   string
	// current is a plugin of a release that a live move supports: it serves and can be taken over. good adds that no
	// volume is lost.
	current, good bool
	// lost is a plugin that counts volumes whose mount does not work.
	lost bool
	text string
}

func parseStatus(out []byte, err error) status {
	if err != nil {
		return status{silent: true, text: "no answer: " + err.Error()}
	}
	line := strings.TrimSuffix(string(out), "\n")
	s := status{text: fmt.Sprintf("%q", line)}
	words := strings.Split(line, " ")
	if words[0] != "v1" || strings.Contains(line, "\n") {
		return s
	}
	values := map[string]string{}
	for _, w := range words[1:] {
		k, v, _ := strings.Cut(w, "=")
		values[k] = v
	}
	s.role = values["role"]
	s.current = s.role == "serving" && values["takeover"] == "ready"
	s.good = s.current && values["lost"] == "0"
	s.lost = !slices.Contains([]string{"", "0", "unknown"}, values["lost"])
	return s
}
