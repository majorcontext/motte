package main

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
	"time"
)

type roller struct {
	kubectl func(ctx context.Context, args ...string) ([]byte, error)
	ns      string
	limit   time.Duration
	// node is the only one that the run may move, or nothing for every node.
	node string
	out  io.Writer

	now   func() time.Time
	sleep func(context.Context, time.Duration) error

	// hold is the time for which the new pod must be good without a break, asked every poll. After giveUp the run stops.
	hold, poll, giveUp time.Duration

	// asked holds the pods of finished nodes that gave their status, and said the last line about each node.
	asked map[string]bool
	// lost holds the pods that did not say lost=0 when a move was to start.
	lost map[string]bool
	said map[string]string
}

func newRoller(kubectl func(context.Context, ...string) ([]byte, error), ns string, limit time.Duration, out io.Writer) *roller {
	return &roller{kubectl: kubectl, ns: ns, limit: limit, out: out, now: time.Now, sleep: sleep,
		hold: 120 * time.Second, poll: 5 * time.Second, giveUp: 10 * time.Minute, asked: map[string]bool{}, lost: map[string]bool{}, said: map[string]string{}}
}

func sleep(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// askAgain is the time between two calls to a pod that serves when the first one failed.
const askAgain = 5 * time.Second

// stopError ends the run, because a person has to look at a node.
type stopError struct{ text string }

func (e *stopError) Error() string { return e.text }

// say prints a line about a node once, until the next different one.
func (r *roller) say(node, format string, a ...any) {
	line := fmt.Sprintf(format, a...)
	if r.said[node] != line {
		r.said[node] = line
		fmt.Fprintf(r.out, "%s %s: %s\n", r.now().UTC().Format(time.TimeOnly), node, line)
	}
}

func (r *roller) read(ctx context.Context) (*cluster, error) {
	// kubectl lists the types one after the other. The pods come before the nodes, so a label is never older than the pods:
	// the other way round, the last label of a second run looks like a pod that ended by itself.
	out, err := r.kubectl(ctx, "-n", r.ns, "get", "pods,nodes,daemonsets.apps,controllerrevisions.apps", "-o", "json")
	if err != nil {
		return nil, err
	}
	return parseCluster(out)
}

func (r *roller) ask(ctx context.Context, p pod) status {
	s := parseStatus(r.kubectl(ctx, "-n", r.ns, "exec", "-c", "plugin", p.name, "--", "/usr/local/bin/motte-vfsd", "csi-status"))
	if s.lost {
		s.text += "\n  An unmount that is not finished counts as lost too and ends without help, so look again first. For a volume that stays lost, " +
			"restart the pods that use it. This log does not name one that was lost with an earlier plugin process:\n" +
			"  kubectl -n " + r.ns + " logs -c plugin " + p.name + " | grep -e 'no takeover until' -e 'the FUSE server ended while its mount is in use' -e 'a FUSE server runs on after the unmount'"
	}
	return s
}

// label writes the label only while the node is as n was read.
func (r *roller) label(ctx context.Context, n *node, value string) error {
	_, err := r.kubectl(ctx, "label", "node", n.name, nodeLabel+"="+value, "--overwrite", "--resource-version="+n.version)
	return err
}

// run returns nil when every node is done, or when the limit passed and no node is in the middle of a move. With a named node
// it returns nil only when that node is done.
func (r *roller) run(ctx context.Context) error {
	until := r.now().Add(r.limit)
	var failing time.Time
	for {
		finished, err := r.step(ctx, until)
		var stop *stopError
		switch {
		case ctx.Err() != nil:
			return fmt.Errorf("the run was ended: %w; the next run goes on from here", ctx.Err())
		case errors.As(err, &stop) || errors.Is(err, errOneColour):
			return err
		case err == nil:
			failing = time.Time{}
		case failing.IsZero():
			failing = r.now()
			r.say("cluster", "%v", err)
		case r.now().Sub(failing) >= r.giveUp:
			return fmt.Errorf("kubectl has failed for %s: %w", r.giveUp, err)
		}
		if finished {
			return nil
		}
		if err := r.sleep(ctx, r.poll); err != nil {
			return fmt.Errorf("the run was ended: %w; the next run goes on from here", err)
		}
	}
}

// step reads the cluster once and does the first thing that it calls for: it finishes the move of one node or starts one.
func (r *roller) step(ctx context.Context, until time.Time) (finished bool, err error) {
	c, err := r.read(ctx)
	if err != nil {
		return false, err
	}
	nodes := c.inOrder()
	if r.node != "" {
		if nodes, err = r.only(ctx, c, nodes); err != nil {
			return false, err
		}
		c.missing = 0
	}
	var open, waiting []*node
	for _, n := range nodes {
		switch s := n.state(r.now(), r.hold); {
		case s == done && !c.stale:
			r.check(ctx, n)
			continue
		case s == changed:
			return false, r.changed(ctx, n)
		case s == moving || s == ending:
			open = append(open, n)
		case s == idle:
			waiting = append(waiting, n)
		}
	}
	if rest := append(open, waiting...); len(rest) > 0 {
		if n, why := c.older(); why != "" {
			return false, r.rollback(ctx, cmp.Or(n, rest[0]), why)
		}
	}
	if len(open) > 0 {
		return false, r.finish(ctx, open[0])
	}
	left := slices.DeleteFunc(slices.Clone(nodes), func(n *node) bool { return !c.stale && n.state(r.now(), r.hold) == done })
	switch {
	case len(left) == 0 && c.missing <= 0:
		fmt.Fprintf(r.out, "all %d nodes are done\n", len(nodes))
		return true, nil
	case !r.now().Before(until) && r.node != "":
		return false, &stopError{"STOP: node " + r.node + " was not moved before the time limit."}
	case !r.now().Before(until):
		if c.missing > 0 {
			fmt.Fprintf(r.out, "%d plugin pods are not there yet\n", c.missing)
		}
		fmt.Fprintf(r.out, "the time limit passed: %d of %d nodes were not moved (%s)\n", len(left), len(nodes), r.left(left))
		return true, nil
	case c.stale:
		r.say("cluster", "the controller has not seen the last change of a DaemonSet")
		return false, nil
	}
	for _, n := range waiting {
		why, err := r.blocked(ctx, c, n)
		if err != nil {
			return false, err
		}
		if why != "" {
			if r.node != "" {
				return false, &stopError{"STOP: node " + n.name + " cannot move now: " + why}
			}
			r.say(n.name, "not started: %s", why)
			continue
		}
		now, err := r.read(ctx)
		if err != nil {
			return false, err
		}
		if n = r.still(now, c, n); n == nil || !r.now().Before(until) {
			return false, nil
		}
		if err := r.label(ctx, n, both); err != nil {
			return false, fmt.Errorf("node %s: %w", n.name, err)
		}
		r.say(n.name, "%s starts beside %s", other(n.pods[0].colour), n.pods[0].colour)
		return false, r.finish(ctx, n)
	}
	return false, nil
}

// only returns the named node alone. It stops the run when the node is unknown, or when it is not done and another node needs
// the run for all nodes or a person first.
func (r *roller) only(ctx context.Context, c *cluster, nodes []*node) ([]*node, error) {
	i := slices.IndexFunc(nodes, func(n *node) bool { return n.name == r.node })
	if i < 0 {
		return nil, &stopError{"STOP: the cluster has no node " + r.node + " with a plugin pod."}
	}
	if c.stale || nodes[i].state(r.now(), r.hold) != done {
		for _, n := range slices.Delete(slices.Clone(nodes), i, i+1) {
			switch n.state(r.now(), r.hold) {
			case moving, ending:
				return nil, &stopError{"STOP: node " + n.name + " is in the middle of a move. Finish that one first."}
			case changed:
				return nil, r.changed(ctx, n)
			}
		}
	}
	return nodes[i : i+1], nil
}

// still returns the node as it is now when what the checks of its move found is still true, and nil otherwise. The checks can
// take a minute, in which another run can start a move and a person can install another release.
func (r *roller) still(now, then *cluster, was *node) *node {
	n := now.nodes[was.name]
	if n == nil || n.state(r.now(), r.hold) != idle || n.skip() != "" || n.pods[0].uid != was.pods[0].uid || n.pods[0].restarts != was.pods[0].restarts {
		return nil
	}
	if now.stale || !maps.Equal(now.wires, then.wires) || now.moves(r.now(), r.hold) {
		return nil
	}
	if _, why := now.older(); why != "" {
		return nil
	}
	return n
}

// check warns about a finished node whose plugin does not serve all of its volumes. The label that somebody removed and a
// pod that started cold leave such a node.
func (r *roller) check(ctx context.Context, n *node) {
	p := n.pods[0]
	if r.asked[p.uid] {
		return
	}
	r.asked[p.uid] = true
	if s := r.ask(ctx, p); !s.good {
		r.say(n.name, "WARNING: the node is done, but pod %s says %s", p.name, s.text)
	}
}

const (
	lost       = "lost not 0"
	notReached = "not reached"
)

// blocked says why the move of a node may not start now, or nothing. A pod and a release between which no live move is
// possible are a stop, because the rest of the cluster is in doubt too.
func (r *roller) blocked(ctx context.Context, c *cluster, n *node) (string, error) {
	if why := n.skip(); why != "" {
		return why, nil
	}
	p := n.pods[0]
	target := c.wires[other(p.colour)]
	_, ok := supported(p.wire)
	switch {
	case !ok:
		return "", r.tooOld(ctx, n, fmt.Sprintf("the pod %s has the takeover wire %q, and a live move needs %d or later", p.name, p.wire, firstWire))
	case p.wire != target:
		return "", r.tooOld(ctx, n, fmt.Sprintf("the pod %s has the takeover wire %q and the release %q", p.name, p.wire, target))
	case p.sidecar:
		return "", r.tooOld(ctx, n, fmt.Sprintf("the pod %s has a registrar container, whose end unregisters the driver", p.name))
	}
	s := r.ask(ctx, p)
	for again := 0; s.silent && again < 3; again++ {
		if err := r.sleep(ctx, askAgain); err != nil {
			return "", err
		}
		s = r.ask(ctx, p)
	}
	r.lost[p.uid] = s.current && !s.good
	switch {
	case !s.current:
		return "", r.tooOld(ctx, n, fmt.Sprintf("the pod %s does not say that it serves and can be taken over: %s", p.name, s.text))
	case !s.good:
		return fmt.Sprintf("%s: the pod %s says %s", lost, p.name, s.text), nil
	}
	return "", nil
}

// left counts the nodes that were not moved by their reason.
func (r *roller) left(nodes []*node) string {
	groups := map[string]int{}
	for _, n := range nodes {
		why := n.skip()
		if why == "" {
			why = notReached
			if r.lost[n.pods[0].uid] {
				why = lost
			}
		}
		groups[why]++
	}
	var out []string
	for _, why := range slices.Sorted(maps.Keys(groups)) {
		out = append(out, fmt.Sprintf("%s: %d", why, groups[why]))
	}
	return strings.Join(out, ", ")
}

// finish brings a node with two pods to the colour of the younger one.
func (r *roller) finish(ctx context.Context, n *node) error {
	name := n.name
	began := r.now()
	why := ""
	var pair [2]string
	var good time.Time
	served, restarts := false, 0
	for ; ; _ = r.sleep(ctx, r.poll) {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if r.now().Sub(began) >= r.giveUp {
			return r.stop(ctx, n, fmt.Sprintf("not finished after %s: %s", r.giveUp, why))
		}
		c, err := r.read(ctx)
		if err != nil {
			good, why = time.Time{}, err.Error()
			continue
		}
		if n = c.nodes[name]; n == nil {
			r.say(name, "is gone")
			return nil
		}
		if served {
			for _, p := range n.pods {
				if p.uid == pair[1] && p.restarts != restarts {
					return r.stop(ctx, n, "the plugin of the new pod "+p.name+" restarted after it served")
				}
			}
		}
		s := n.state(r.now(), r.hold)
		switch {
		case s == changed:
			return r.changed(ctx, n)
		case s == ending:
			why = "the old pod " + n.pods[0].name + " is still there"
			continue
		case s != moving:
			if len(n.pods) != 1 || !n.pods[0].deleted.IsZero() {
				why = fmt.Sprintf("the label is %q and the node has %d plugin pods", n.label, len(n.pods))
				continue
			}
			p := n.pods[0]
			if pair[1] != "" && p.uid != pair[1] {
				return r.changed(ctx, n)
			}
			r.asked[p.uid] = true
			if a := r.ask(ctx, p); !a.good {
				return r.stop(ctx, n, fmt.Sprintf("the old pod is gone, and the new pod %s says %s", p.name, a.text))
			}
			r.say(name, "%s serves alone", p.colour)
			return nil
		}

		if at, why := c.older(); why != "" {
			return r.rollback(ctx, cmp.Or(at, n), why)
		}
		if len(n.pods) != 2 || n.pods[0].colour == n.pods[1].colour || !n.pods[0].deleted.IsZero() || !n.pods[1].deleted.IsZero() {
			if served {
				return r.stop(ctx, n, "a plugin pod ended after the new one served")
			}
			good, why = time.Time{}, "the node does not have one pod of each colour"
			if len(n.pending) > 0 {
				why = "the pod " + n.pending[0].name + " waits for room on the node"
				r.say(name, "%s: %s", why, n.pending[0].unplaced)
			}
			continue
		}
		old, young := n.pods[0], n.pods[1]
		if _, ok := supported(young.wire); !ok || old.wire != young.wire {
			return r.stop(ctx, n, fmt.Sprintf("the pods have the takeover wires %q and %q, and a live move needs equal ones from %d on", old.wire, young.wire, firstWire))
		}
		if old.created.Equal(young.created) {
			good, why = time.Time{}, "the two pods are equally old, so nothing says which one is new"
			continue
		}
		if ids := [2]string{old.uid, young.uid}; ids != pair {
			if served {
				return r.stop(ctx, n, "a plugin pod was replaced after the new one served")
			}
			pair, good = ids, time.Time{}
		}
		// The old pod is asked first, so the answer of the new one is the last thing before the label.
		last := !good.IsZero() && r.now().Sub(good) >= r.hold
		var was status
		if last {
			was = r.ask(ctx, old)
		}
		a := r.ask(ctx, young)
		if a.role == "standby" && r.ask(ctx, old).role == "serving" {
			return r.standby(ctx, n, old, young)
		}
		if a.role == "serving" && !served {
			served, restarts = true, young.restarts
		}
		if !a.good {
			good, why = time.Time{}, "the new pod "+young.name+" says "+a.text
			r.say(name, "%s", why)
			continue
		}
		if good.IsZero() {
			good = r.now()
			r.say(name, "%s is good; waiting for %s without a break", young.colour, r.hold)
		}
		switch {
		case !last:
			why = "the new pod is not good for long enough"
			continue
		case was.silent:
			why = "the old pod " + old.name + " does not say that it no longer serves: " + was.text
			r.say(name, "%s", why)
			continue
		case was.role == "" || was.role == "serving":
			return r.stop(ctx, n, "the old pod "+old.name+" does not say that it no longer serves: "+was.text)
		}
		if err := r.label(ctx, n, young.colour); err != nil {
			why = err.Error()
			r.say(name, "%s", why)
			continue
		}
		r.say(name, "%s was good for %s: %s ends", young.colour, r.hold, old.colour)
		began = r.now()
	}
}

// report describes the pods of a node with a status from now, one for each of n.pods.
func (r *roller) report(ctx context.Context, n *node) (text string, says []status) {
	var b strings.Builder
	fmt.Fprintf(&b, "  node %s, label %s=%s\n", n.name, nodeLabel, n.label)
	for _, p := range n.pods {
		s := r.ask(ctx, p)
		says = append(says, s)
		fmt.Fprintf(&b, "  %s pod %s, image %s, revision %s, created %s: %s\n", p.colour, p.name, p.image, p.hash, p.created.UTC().Format(time.RFC3339), s.text)
	}
	for _, p := range n.pending {
		fmt.Fprintf(&b, "  %s pod %s, image %s, revision %s, created %s: not on the node: %s\n", p.colour, p.name, p.image, p.hash, p.created.UTC().Format(time.RFC3339), p.unplaced)
	}
	return b.String(), says
}

func (r *roller) stop(ctx context.Context, n *node, why string) error {
	text, says := r.report(ctx, n)
	next := "Nothing says that the old pod serves alone. Delete no pod and change no label: read the logs of the pods first."
	switch serves := func(i int) bool { return says[i].role == "serving" }; {
	case n.label != both:
	case len(n.pods) == 1 && n.leaving && says[0].current:
		next = "The old plugin serves in the pod " + n.pods[0].name + ", and this move lost nothing. Leave the label. " +
			"The node is marked to be deleted, so no new pod starts there. Start this program again when the node or the mark is gone."
	case len(n.pods) == 1 && len(n.pending) == 1 && says[0].current:
		next = "The old plugin serves in the pod " + n.pods[0].name + ", and this move lost nothing. Leave the label and both pods. " +
			"The pod " + n.pending[0].name + " starts by itself when the node has room. Then start this program again."
	case len(n.pods) == 2 && says[0].role == "" && says[1].good:
		next = r.replaceOld(n.pods[0], n.pods[1])
	case len(n.pods) == 2 && serves(0) != serves(1):
		if serves(0) {
			next = r.replaceBroken(n.pods[0], n.pods[1])
		} else {
			next = "The new pod serves. Leave the label and both pods, find out why it was not good, and start this program again: it goes on with this node."
		}
	}
	return &stopError{"STOP: new nodes start with this version too, so set the version back or fix it now.\n" + why + "\n" + text + "Next: " + next +
		" See docs/design/csi-takeover.md, Two colours."}
}

const coldPath = "a running node changes only when its workloads are gone and its plugin pod is deleted, or when the node is replaced"

// rollback refuses to move nodes live to an older plugin, on a node with two pods too.
func (r *roller) rollback(ctx context.Context, n *node, why string) error {
	text, _ := r.report(ctx, n)
	return &stopError{"STOP: this program never goes back to a release with an older takeover wire: new nodes start with the older version at once, and " + coldPath + ".\n" +
		why + "\n" + text + "Next: this program writes no label now. Install a release with the wire of the pods, 102 or later, and start it again, or take the older version to each node by hand: " +
		"cordon the node, drain its workloads and delete its plugin pod. See docs/design/csi-takeover.md, Two colours."}
}

// tooOld reports a serving pod that nothing may take over.
func (r *roller) tooOld(ctx context.Context, n *node, why string) error {
	text, _ := r.report(ctx, n)
	return &stopError{"STOP: new nodes start with this version too, and node " + n.name + " cannot move live to it: " + coldPath + ".\n" +
		why + "\n" + text + "Next: this program writes no label now. Look at the pod. When it is of a release before the first one that supports a live move, " +
		"cordon the node, drain its workloads and delete the pod. Then start this program again. See docs/design/csi-takeover.md, Two colours."}
}

// standby reports a new pod whose plugin ended in the middle of the takeover. It never asks for the node again, so the node
// moves only with a fresh pod, and a person deletes this one after a look at the cause.
func (r *roller) standby(ctx context.Context, n *node, old, young pod) error {
	text, _ := r.report(ctx, n)
	return &stopError{"STOP: new nodes start with this version too, so set the version back or fix it now.\n" +
		"The OLD plugin still serves node " + n.name + ": pod " + old.name + ". The new pod " + young.name + " only stands by and never takes the node over.\n" + text +
		"Next: read the log of the new plugin, then delete its pod with the check in front, and start this program again.\n" +
		r.logs(young) +
		r.deletePod(young, "", r.statusIs(young, "role=standby "), r.statusIs(old, "role=serving ")) +
		"See docs/design/csi-takeover.md, Two colours."}
}

func (r *roller) logs(p pod) string {
	logs := "  kubectl -n " + r.ns + " logs -c plugin "
	return logs + p.name + "\n" + logs + "--previous " + p.name + "\n"
}

func (r *roller) statusIs(p pod, words string) string {
	return "kubectl -n " + r.ns + " exec -c plugin " + p.name + " -- /usr/local/bin/motte-vfsd csi-status | grep '^v1 " + words + "'"
}

// good is the status of a plugin that serves everything and that nobody takes over at that moment.
const good = `role=serving takeover=ready served=[0-9]* lost=0\( \|$\)`

// deletePod gives the block that deletes this pod when only holds for it and each check passes. One read gives the state and
// the resourceVersion, so a delete fails when the kubelet reported anything after it.
func (r *roller) deletePod(p pod, only string, checks ...string) string {
	return "  o=$(kubectl -n " + r.ns + " get pod " + p.name + " -o json | jq -c '" + only + "\n" +
		`      {apiVersion: "v1", kind: "DeleteOptions", preconditions: {uid: "` + p.uid + `", resourceVersion: .metadata.resourceVersion}}') && test -n "$o" &&` + "\n" +
		"    " + strings.Join(checks, " &&\n    ") + " &&\n" +
		`    echo "$o" | kubectl delete --raw /api/v1/namespaces/` + r.ns + "/pods/" + p.name + " -f - ||\n" +
		"    { echo 'NOT DELETED. Wait and run this block again.'; false; }\n"
}

// cannotStart lets a pod pass whose plugin container does not run and does not start soon: its image is not there, or it
// ended less than 30 s ago and waits for 1m20s or more. The time is only in the text of the kubelet, so another text does
// not pass.
const cannotStart = `
      (.status.containerStatuses[]? | select(.name == "plugin")) as $c | ($c.state.waiting // {}) as $w |
      select(($w.reason | IN("ImagePullBackOff", "ErrImagePull", "InvalidImageName")) or
        ($w.reason == "CrashLoopBackOff" and
         ($w.message // "" | test("^back-off (1m[2-5][0-9]s|[2-9]m[0-9]+s) restarting failed container")) and
         (now - ($c.lastState.terminated.finishedAt // "" | fromdate) | . >= 0 and . < 30))) |`

const unsure = "When you are not sure, delete neither pod and take the cold path: cordon the node, drain its workloads, delete both pods, and give the node the label of one colour.\n"

// replaceBroken gives the steps for a new pod that neither serves nor stands by. OnDelete creates it again from the
// template of that moment, so the delete helps only after the fix is there.
func (r *roller) replaceBroken(old, young pod) string {
	set := "motte-vfsd"
	if young.colour == green {
		set += "-green"
	}
	return "The old pod serves, so nothing is urgent. Leave the label.\n" +
		"1. Find the cause and install the fix:\n" + r.logs(young) +
		"2. Check that the controller has seen the fixed template of the DaemonSet " + set + ", and that its newest ControllerRevision is the fixed one.\n" +
		"3. Ask the old pod twice, 30 seconds apart. Both lines must come, with the same served:\n" +
		"  " + r.statusIs(old, good) + " &&\n    sleep 30 && " + r.statusIs(old, good) + "\n" +
		"WARNING: a container that RUNS can ask for the takeover at any moment. When the delete hits between its READY and its serving, all workloads of the node lose their files.\n" +
		"4. Run this block as it is. It deletes the new pod only when its image is not there, or within 30 seconds after its container ended when it waits 1m20s or longer:\n" +
		r.deletePod(young, cannotStart, r.statusIs(old, good)) +
		unsure +
		"5. Ask the old pod again. A lost above 0 means that the delete hit a takeover. Then start this program again.\n"
}

// replaceOld gives the way out for an old pod that does not say that it stands by. The next run would stop at it again.
func (r *roller) replaceOld(old, young pod) string {
	return "The new pod serves alone, because it is ready for a takeover only after the old plugin ended. Leave the label.\n" +
		"1. Read the log of the old plugin:\n" + r.logs(old) +
		"2. Run this block as it is. It deletes the old pod only while the new one serves:\n" +
		r.deletePod(old, "", r.statusIs(young, good)) +
		unsure +
		"3. Start this program again. The fresh pod of the old colour then takes the node over.\n"
}

// changed reports a pod that the label does not allow. No label is a help then: the controller ends the pod as soon as
// the label goes, and writing it again only starts one more.
func (r *roller) changed(ctx context.Context, n *node) error {
	text, _ := r.report(ctx, n)
	return &stopError{"STOP: somebody changed the label " + nodeLabel + " of node " + n.name + ", so the controller ends or ended a plugin pod that no move ended.\n" + text +
		"Next: this program writes no label now, and writing the old one again does not bring the pod back. The volumes of the node may be lost: " +
		"look at its workloads, restart those whose volume fails, and find out who changed the label. See docs/design/csi-takeover.md, Two colours."}
}
