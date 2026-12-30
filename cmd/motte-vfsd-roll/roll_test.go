package main

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

const newImage = "motte-vfsd:v0.0.1"

// release gives both DaemonSets another image.
func (w *world) release() {
	w.t.Helper()
	w.apply("colours", "motte-vfsd:v0.0.0", newImage)
}

func (w *world) finishes(r *roller) string {
	w.t.Helper()
	var out bytes.Buffer
	r.out = &out
	if err := r.run(w.t.Context()); err != nil {
		w.t.Fatalf("the run stopped: %v\n%s", err, &out)
	}
	return out.String()
}

func (w *world) stops(r *roller, want ...string) string {
	w.t.Helper()
	var stop *stopError
	err := r.run(w.t.Context())
	if !errors.As(err, &stop) {
		w.t.Fatalf("the run ended with %v, want a stop", err)
	}
	for _, s := range append(want, "STOP: ") {
		if !strings.Contains(stop.text, s) {
			w.t.Errorf("the stop does not say %q:\n%s", s, stop.text)
		}
	}
	return stop.text
}

// colours fails unless each node has the label and one pod of its colour, blue without a label.
func (w *world) colours(want map[string]string) {
	w.t.Helper()
	got := map[string]string{}
	for n, pods := range w.pods() {
		for _, p := range pods {
			colour, _, _ := strings.Cut(p, " ")
			got[n] += w.label(n) + ":" + colour + " "
		}
	}
	for n, l := range want {
		want[n] = l + ":" + cmp.Or(l, blue) + " "
	}
	if !reflect.DeepEqual(got, want) {
		w.t.Errorf("the nodes are %v, want %v", got, want)
	}
}

// keeps fails when f or the controller after it changes a pod.
func (w *world) keeps(f func()) {
	w.t.Helper()
	before := w.pods()
	f()
	w.sync()
	if after := w.pods(); !reflect.DeepEqual(before, after) {
		w.t.Errorf("the pods changed from %v to %v", before, after)
	}
}

// inTheMiddle starts the move of node a and ends the run when both of its pods are there.
func (w *world) inTheMiddle() {
	w.t.Helper()
	w.dies(func(cut func()) { w.onSleep = cut })
	if l, n := w.label("a"), len(w.pods()["a"]); l != both || n != 2 {
		w.t.Fatalf("the node has the label %q and %d pods, want both and 2", l, n)
	}
}

// dies runs the program until the hook that set installs calls cut.
func (w *world) dies(set func(cut func())) {
	w.t.Helper()
	ctx, cancel := context.WithCancel(w.t.Context())
	defer cancel()
	set(cancel)
	defer func() { w.onSleep, w.onWrite = nil, nil }()
	if err := w.roller(w.t.Output()).run(ctx); !errors.Is(err, context.Canceled) {
		w.t.Fatalf("the run ended with %v before it was cut", err)
	}
}

func TestAMoveFromTheSingleDaemonSetAndASettingMoveEveryNode(t *testing.T) {
	t.Parallel()
	w := newWorld(t, "moved", "a")
	w.keeps(func() { w.apply("colours") })

	r := w.roller(nil)
	r.poll = 5 * time.Second
	began := w.clock
	w.finishes(r)
	w.colours(map[string]string{"a": green})
	if d := w.clock.Sub(began); d < 120*time.Second || d > 150*time.Second {
		t.Errorf("the move took %s, want 120 s and a few polls", d)
	}

	w.keeps(func() { w.apply("colours", "--cache-bytes=0", "--cache-bytes=1") })
	w.finishes(w.roller(nil))
	w.colours(map[string]string{"a": blue})
	if want := []string{"a both", "a green", "a both", "a blue"}; !slices.Equal(w.writes, want) {
		t.Errorf("the labels were %v, want %v", w.writes, want)
	}
	w.keeps(func() { w.finishes(w.roller(nil)) })
}

func TestARunThatDiesAfterAStepIsFinishedByTheNextOne(t *testing.T) {
	t.Parallel()
	for name, set := range map[string]func(w *world, cut func()){
		"the first label is written": func(w *world, cut func()) { w.onWrite = func(_, v string, after bool) { cut() } },
		"both pods are there":        func(w *world, cut func()) { w.onSleep = cut },
		"the last label is written": func(w *world, cut func()) {
			w.onWrite = func(_, v string, after bool) {
				if after && v == green {
					cut()
				}
			}
		},
		"the old pod is gone": func(w *world, cut func()) {
			w.onSleep = func() {
				if slices.Contains(w.writes, "a green") {
					cut()
				}
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			w := newWorld(t, "colours", "a", "b")
			w.release()
			w.dies(func(cut func()) { set(w, cut) })
			w.finishes(w.roller(nil))
			w.colours(map[string]string{"a": green, "b": green})
			if want := []string{"a both", "a green", "b both", "b green"}; !slices.Equal(w.writes, want) {
				t.Errorf("the labels were %v, want %v", w.writes, want)
			}
		})
	}
}

func TestANewPodThatIsNotGoodStopsTheRunWithBothPodsInPlace(t *testing.T) {
	t.Parallel()
	w := newWorld(t, "colours", "a", "b")
	w.release()
	w.inTheMiddle()
	for _, bad := range []struct {
		says string
		err  error
	}{
		{says: "v1 role=serving takeover=ready served=1 lost=1\n"},
		{says: "v1 role=serving takeover=resting served=1 lost=0\n"},
		{err: context.DeadlineExceeded},
	} {
		w.answer = func(p pod) (string, error) {
			if p.colour == green {
				return bad.says, bad.err
			}
			return "", nil
		}
		w.keeps(func() {
			r := w.roller(t.Output())
			r.giveUp = 2 * r.poll
			text := w.stops(r, "not finished after 1m20s", "node "+w.ns+"-a", "blue pod motte-vfsd-", "green pod motte-vfsd-green-", newImage)
			if first, _, _ := strings.Cut(text, "\n"); !strings.Contains(first, "new nodes start with this version too") {
				t.Errorf("the first line is %q", first)
			}
		})
		if l := w.label("a"); l != both {
			t.Errorf("the label is %q, want both", l)
		}
	}
	w.answer = nil
	w.finishes(w.roller(nil))
}

func TestANewPodOnStandbyStopsEachRunAtOnceUntilAPersonDeletesIt(t *testing.T) {
	t.Parallel()
	w := newWorld(t, "colours", "a")
	w.release()
	w.stuck = true
	w.inTheMiddle()
	pods := map[string]string{}
	for _, p := range w.list("/api/v1/namespaces/" + w.ns + "/pods") {
		pods[colourOf(p.Metadata.Name)] = p.Metadata.Name
	}
	var text string
	for range 2 {
		began := w.clock
		w.keeps(func() {
			text = w.stops(w.roller(t.Output()), "The OLD plugin still serves node "+w.ns+"-a: pod "+pods[blue], "The new pod "+pods[green]+" only stands by")
		})
		if d := w.clock.Sub(began); d != 0 || w.label("a") != both {
			t.Errorf("the run stopped after %s with the label %q, want at once and both", d, w.label("a"))
		}
	}
	block := deleteBlock(t, text)
	w.keeps(func() {
		if _, err := w.runs(strings.Replace(block, "test -n", `kubectl -n `+w.ns+` annotate pod --all x=y && test -n`, 1)); err == nil {
			t.Error("the block deleted a pod that changed after the read")
		}
	})
	w.deletes(block)
	w.stuck = false
	w.settle()
	w.finishes(w.roller(nil))
	w.colours(map[string]string{"a": green})
}

// deleteBlock returns the block of a stop that deletes a pod.
func deleteBlock(t *testing.T, stop string) string {
	t.Helper()
	_, block, ok := strings.Cut(stop, "\n  o=$(")
	block, _, end := strings.Cut(block, "false; }\n")
	if !ok || !end {
		t.Fatalf("the stop has no block that deletes a pod:\n%s", stop)
	}
	return "o=$(" + block + "false; }"
}

// phase sets the state of the plugin container of each pod of a colour, as the kubelet does.
func (w *world) phase(colour, status string) {
	w.t.Helper()
	for _, p := range w.list("/api/v1/namespaces/" + w.ns + "/pods") {
		if colourOf(p.Metadata.Name) == colour {
			w.call("PATCH", "/api/v1/namespaces/"+w.ns+"/pods/"+p.Metadata.Name+"/status", asMerge,
				`{"status":{"phase":"Running","containerStatuses":[{"name":"plugin","image":"x","imageID":"x","ready":false,"restartCount":1,`+status+`}]}}`)
		}
	}
}

func TestABrokenNewPodIsReplacedFromTheFixedTemplateByTheBlockOfTheStop(t *testing.T) {
	t.Parallel()
	w := newWorld(t, "colours", "a")
	w.release()
	w.stuck = true
	old := ""
	w.answer = func(p pod) (string, error) {
		if p.colour == green {
			return "v1 role=starting takeover=none served=0 lost=unknown\n", nil
		}
		return old, nil
	}
	w.inTheMiddle()
	before := w.pods()["a"]
	r := w.roller(t.Output())
	r.giveUp = 2 * r.poll
	_, uid, _ := strings.Cut(before[1], " ")
	name := w.podName(uid)
	block := deleteBlock(t, w.stops(r, "nothing is urgent", "WARNING: a container that RUNS"))
	w.apply("colours", "motte-vfsd:v0.0.0", "motte-vfsd:v0.0.2")

	refused := func(why, block string) {
		t.Helper()
		if out, err := w.runs(block); err == nil || !strings.Contains(out, "Wait and run this block again") || !reflect.DeepEqual(w.pods()["a"], before) {
			t.Errorf("the block ended with %v although %s:\n%s", err, why, out)
		}
	}
	if !strings.Contains(block, "now - ") {
		t.Fatalf("the block does not look at the clock:\n%s", block)
	}
	ended := time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)
	after := func(d time.Duration) string {
		return strings.ReplaceAll(block, "now - ", fmt.Sprintf("%d - ", ended.Add(d).Unix()))
	}
	crashed := func(message string) string {
		return `"state":{"waiting":{"reason":"CrashLoopBackOff","message":"` + message + `"}},"lastState":{"terminated":{"exitCode":1,"finishedAt":"` + ended.Format(time.RFC3339) + `"}}`
	}
	const long = "back-off 2m40s restarting failed container=plugin pod=x"
	for why, c := range map[string]struct {
		status string
		after  time.Duration
	}{
		"the container of the new pod runs":     {`"state":{"running":{}},"lastState":{"terminated":{"exitCode":1,"finishedAt":"2020-01-01T00:00:00Z"}}`, 10 * time.Second},
		"it ended 40 s ago":                     {crashed(long), 40 * time.Second},
		"the clock is behind":                   {crashed(long), -time.Second},
		"it waits only 40 s":                    {crashed("back-off 40s restarting failed container=plugin pod=x"), 10 * time.Second},
		"it waits only 1m10s":                   {crashed("back-off 1m10s restarting failed container=plugin pod=x"), 10 * time.Second},
		"nobody knows the message":              {crashed("waits 2m40s"), 10 * time.Second},
		"nothing says when the container ended": {`"state":{"waiting":{"reason":"CrashLoopBackOff","message":"` + long + `"}}`, 10 * time.Second},
		"it is being created":                   {`"state":{"waiting":{"reason":"ContainerCreating"}}`, 10 * time.Second},
	} {
		w.phase(green, c.status)
		refused(why, after(c.after))
	}
	w.phase(green, crashed(long))
	block = after(10 * time.Second)
	old = "v1 role=serving takeover=silent served=2 lost=0\n"
	refused("a takeover can run", block)
	old = ""
	refused("the pod has another UID", strings.ReplaceAll(block, uid, "another"))

	refused("the kubelet reported something after the read", strings.Replace(block, "test -n", `kubectl -n `+w.ns+` annotate pod --all x=y && test -n`, 1))
	w.deletes(block)
	w.settle()
	pods := w.pods()["a"]
	if len(pods) != 2 || pods[0] != before[0] || pods[1] == before[1] || w.label("a") != both {
		t.Fatalf("the pods were %v and are %v with the label %q, want the old one and a fresh new one", before, pods, w.label("a"))
	}
	w.phase(green, `"state":{"waiting":{"reason":"ImagePullBackOff","message":"x"}}`)
	_, uid2, _ := strings.Cut(pods[1], " ")
	w.deletes(strings.NewReplacer(uid, uid2, name, w.podName(uid2)).Replace(block))
	w.settle()
	w.stuck, w.answer = false, nil
	list, err := w.roller(nil).read(t.Context())
	must(t, err)
	if p := list.nodes[w.ns+"-a"].pods[1]; !p.current || !strings.HasSuffix(p.image, "v0.0.2") {
		t.Errorf("the fresh pod is %+v, want the fixed revision", p)
	}
	w.settle()
	w.finishes(w.roller(nil))
	w.colours(map[string]string{"a": green})
	if want := []string{"a both", "a green"}; !slices.Equal(w.writes, want) {
		t.Errorf("the labels were %v, want %v", w.writes, want)
	}
}

func TestANewPodWithoutRoomStopsTheRunAndTheNextOneFinishesTheNode(t *testing.T) {
	t.Parallel()
	w := newWorld(t, "colours", "a")
	w.release()
	w.full = true
	r := w.roller(t.Output())
	r.giveUp = 2 * r.poll
	text := w.stops(r, "not finished after 1m20s: the pod motte-vfsd-green-", "not on the node: "+noRoom,
		"The old plugin serves in the pod motte-vfsd-", "Leave the label and both pods", "starts by itself when the node has room")
	if strings.Contains(text, "kubectl delete") {
		t.Errorf("the stop has a block that deletes a pod:\n%s", text)
	}
	if l, pods := w.label("a"), w.pods(); l != both || len(pods["a"]) != 1 || len(pods[""]) != 1 {
		t.Errorf("the node has the label %q and the pods are %v, want both and a green pod without a node", l, pods)
	}
	w.keeps(func() {})
	w.full = false
	w.settle()
	w.finishes(w.roller(nil))
	w.colours(map[string]string{"a": green})
}

func TestABreakOfTheNewPodStartsTheTimeAgain(t *testing.T) {
	t.Parallel()
	w := newWorld(t, "colours", "a")
	w.release()
	var first, broken, last time.Time
	w.answer = func(p pod) (string, error) {
		if p.colour == blue {
			return "", nil
		}
		if first.IsZero() {
			first = w.clock
		}
		if broken.IsZero() && w.clock.Sub(first) >= 100*time.Second {
			broken = w.clock
			return "", context.DeadlineExceeded
		}
		return "", nil
	}
	w.onWrite = func(_, value string, after bool) {
		if after && value == green {
			last = w.clock
		}
	}
	r := w.roller(nil)
	r.poll = 20 * time.Second
	w.finishes(r)
	if broken.IsZero() || last.Sub(broken) < 120*time.Second {
		t.Errorf("the last label came %s after the bad answer, want at least 120 s", last.Sub(broken))
	}
}

func TestANewPodThatRestartsAfterItServedStopsTheRun(t *testing.T) {
	t.Parallel()
	w := newWorld(t, "colours", "a")
	w.release()
	sleeps := 0
	w.onSleep = func() {
		if sleeps++; sleeps != 3 {
			return
		}
		for _, p := range w.list("/api/v1/namespaces/" + w.ns + "/pods") {
			if colourOf(p.Metadata.Name) == green {
				w.call("PATCH", "/api/v1/namespaces/"+w.ns+"/pods/"+p.Metadata.Name+"/status", asMerge,
					`{"status":{"phase":"Running","containerStatuses":[{"name":"plugin","image":"x","imageID":"x","ready":true,"restartCount":1}]}}`)
			}
		}
	}
	w.stops(w.roller(t.Output()), "restarted after it served")
	w.keeps(func() {})
}

func TestAReleaseInTheMiddleOfAMoveFinishesItAndMovesTheNodeAgain(t *testing.T) {
	t.Parallel()
	w := newWorld(t, "colours", "a")
	w.release()
	w.inTheMiddle()
	w.keeps(func() { w.apply("colours", "motte-vfsd:v0.0.0", "motte-vfsd:v0.0.2") })
	w.answer = func(p pod) (string, error) {
		if p.colour == green {
			return "v1 role=starting takeover=none served=0 lost=0\n", nil
		}
		return "", nil
	}
	w.keeps(func() {
		r := w.roller(t.Output())
		r.giveUp = 2 * r.poll
		w.stops(r, newImage)
	})
	w.answer = nil
	w.finishes(w.roller(nil))
	w.colours(map[string]string{"a": blue})
	if want := []string{"a both", "a green", "a both", "a blue"}; !slices.Equal(w.writes, want) {
		t.Errorf("the labels were %v, want %v", w.writes, want)
	}
}

// taint marks a node as the autoscaler does before it removes the node, or takes the mark away.
func (w *world) taint(n, key string) {
	w.t.Helper()
	taints := map[string]string{
		"":                                     `null`,
		"DeletionCandidateOfClusterAutoscaler": `[{"key":"DeletionCandidateOfClusterAutoscaler","effect":"PreferNoSchedule"}]`,
		"ToBeDeletedByClusterAutoscaler":       `[{"key":"ToBeDeletedByClusterAutoscaler","effect":"NoSchedule"}]`,
	}[key]
	w.call("PATCH", w.node(n), asMerge, `{"spec":{"taints":`+taints+`}}`)
}

// Catches a move that starts on a node that goes away, and a second move that starts because the node of the first one is
// marked: the mark of the autoscaler can go again, and until then the node has two plugin pods.
func TestNodesThatChangeInTheMiddleOfAMove(t *testing.T) {
	t.Parallel()
	w := newWorld(t, "colours", "a", "b", "c", "d", "f", "g", "h")
	w.release()
	w.call("PATCH", w.node("d"), asMerge, `{"spec":{"unschedulable":true}}`)
	w.taint("f", "DeletionCandidateOfClusterAutoscaler")
	w.taint("g", "ToBeDeletedByClusterAutoscaler")
	w.onWrite = func(node, value string, after bool) {
		if !after || value != both {
			return
		}
		w.settle()
		switch node {
		case "a":
			w.call("DELETE", w.node("a"), asJSON, "")
			w.join("e")
		case "b":
			w.taint("b", "DeletionCandidateOfClusterAutoscaler")
		case "c":
			w.call("PATCH", w.node("c"), asMerge, `{"spec":{"unschedulable":true}}`)
		case "h":
			w.taint("h", "ToBeDeletedByClusterAutoscaler")
		}
	}
	r := w.roller(nil)
	r.limit = 12 * time.Minute
	out := w.finishes(r)
	for _, want := range []string{"a: is gone", "b: green serves alone", "c: green serves alone", "h: green serves alone", "d: not started: cordoned", "f: not started: being deleted", "g: not started: being deleted",
		"\nthe time limit passed: 3 of 7 nodes were not moved (being deleted: 2, cordoned: 1)\n"} {
		if !strings.Contains(out, want) {
			t.Errorf("the output lacks %q:\n%s", want, out)
		}
	}
	if want := []string{"a both", "b both", "b green", "c both", "c green", "h both", "h green"}; !slices.Equal(w.writes, want) {
		t.Errorf("the labels were %v, want %v", w.writes, want)
	}
	if l := w.label("e"); l != "" {
		t.Errorf("the new node got the label %q", l)
	}
}

func TestAMarkedNodeInTheMiddleOfAMoveStopsTheRunWhenTheMoveCannotEnd(t *testing.T) {
	t.Parallel()
	w := newWorld(t, "colours", "f", "g")
	w.release()
	w.taint("f", "DeletionCandidateOfClusterAutoscaler")
	w.taint("g", "ToBeDeletedByClusterAutoscaler")

	// The controller creates no second pod on a node with this mark.
	w.person("g", `"both"`)
	r := w.roller(t.Output())
	r.giveUp = 2 * r.poll
	w.keeps(func() {
		w.stops(r, "node "+w.ns+"-g", "The old plugin serves in the pod motte-vfsd-", "The node is marked to be deleted", "when the node or the mark is gone")
	})
	w.taint("g", "")
	w.settle()
	r = w.roller(nil)
	r.limit = time.Second
	w.finishes(r)

	// The mark does not make the run give the node up when the new pod never serves.
	w.taint("f", "")
	w.answer = func(p pod) (string, error) {
		if p.colour == green {
			return "v1 role=starting takeover=none served=0 lost=unknown\n", nil
		}
		return "", nil
	}
	w.onWrite = func(node, value string, after bool) {
		if after {
			w.settle()
			w.taint(node, "ToBeDeletedByClusterAutoscaler")
		}
	}
	began, writes := w.clock, len(w.writes)
	w.stops(w.roller(t.Output()), "not finished after 10m0s", "node "+w.ns+"-f")
	if got := w.writes[writes:]; !slices.Equal(got, []string{"f both"}) || w.clock.Sub(began) < 10*time.Minute {
		t.Errorf("the program wrote %v and stopped after %s", got, w.clock.Sub(began))
	}
}

func TestAPassedLimitStartsNoNodeAndFinishesTheOneInTheMiddle(t *testing.T) {
	t.Parallel()
	w := newWorld(t, "colours", "a", "b")
	w.release()
	r := w.roller(nil)
	r.limit = time.Minute
	if out := w.finishes(r); !strings.Contains(out, "\nthe time limit passed: 1 of 2 nodes were not moved (not reached: 1)\n") {
		t.Errorf("the output does not count the node that is left:\n%s", out)
	}
	w.colours(map[string]string{"a": green, "b": ""})
}

func TestAChangeOfTheNodeBetweenTheReadAndTheLastLabelRefusesTheLabel(t *testing.T) {
	t.Parallel()
	w := newWorld(t, "colours", "a")
	w.release()
	tries := 0
	w.onWrite = func(_, value string, after bool) {
		if value != green || after {
			return
		}
		if tries++; tries == 1 {
			w.keeps(func() { w.call("PATCH", w.node("a"), asMerge, `{"metadata":{"labels":{"x":"y"}}}`) })
		} else if w.label("a") != both || len(w.pods()["a"]) != 2 {
			t.Error("the refused label changed the node")
		}
	}
	w.finishes(w.roller(nil))
	if tries != 2 {
		t.Errorf("the last label was tried %d times, want 2", tries)
	}
	w.colours(map[string]string{"a": green})

	// The person takes the pod that serves away. The program must not write over the label.
	w.apply("colours", "motte-vfsd:v0.0.0", "motte-vfsd:v0.0.2")
	w.harmless = true
	w.onWrite = func(_, value string, after bool) {
		if value == blue {
			w.person("a", `"green"`)
		}
	}
	before := len(w.writes)
	w.stops(w.roller(t.Output()), "somebody changed the label", "node "+w.ns+"-a")
	if got := w.writes[before:]; !slices.Equal(got, []string{"a both"}) || w.label("a") != green {
		t.Errorf("the program wrote %v and the label is %q", got, w.label("a"))
	}
}

func TestAGreenPodOnANodeWithoutTheLabelStopsTheRunAndGivesAWarningAfterwards(t *testing.T) {
	t.Parallel()
	w := newWorld(t, "colours", "a", "b", "c")
	for _, label := range []string{`"both"`, `"green"`} {
		w.person("b", label)
		w.person("c", label)
		w.settle()
	}
	w.release()
	w.harmless = true
	w.clock = w.clock.Add(time.Hour)
	w.person("c", `"blue"`)
	w.sync()
	w.stops(w.roller(t.Output()), "somebody changed the label", "node "+w.ns+"-c", "writes no label now")
	w.settle()
	w.person("b", "null")
	w.sync()
	w.stops(w.roller(t.Output()), "somebody changed the label", "node "+w.ns+"-b", "green pod motte-vfsd-green-", "writes no label now")
	if len(w.writes) != 0 {
		t.Errorf("the program wrote %v", w.writes)
	}

	w.settle()
	lost := strings.TrimPrefix(w.pods()["b"][0], "blue ")
	w.answer = func(p pod) (string, error) {
		if p.uid == lost {
			return "v1 role=serving takeover=ready served=0 lost=3\n", nil
		}
		return "", nil
	}
	if out := w.finishes(w.roller(nil)); !strings.Contains(out, "b: WARNING: the node is done, but pod motte-vfsd-") || !strings.Contains(out, "lost=3") {
		t.Errorf("the output has no warning about the lost volumes:\n%s", out)
	}
}

func TestTwoNodesInTheMiddleAreFinishedOneAtATimeBeforeANewOne(t *testing.T) {
	t.Parallel()
	w := newWorld(t, "colours", "a", "b", "c")
	w.release()
	w.twoMoves = true
	w.person("b", `"both"`)
	w.person("c", `"both"`)
	w.settle()
	w.finishes(w.roller(nil))
	if want := []string{"b green", "c green", "a both", "a green"}; !slices.Equal(w.writes, want) {
		t.Errorf("the labels were %v, want %v", w.writes, want)
	}
}

// one returns the program for one named node of this world.
func (w *world) one(n string) *roller {
	r := w.roller(w.t.Output())
	r.node = w.ns + "-" + n
	return r
}

func TestANamedNodeThatCannotMoveNowStopsTheRunBeforeALabel(t *testing.T) {
	t.Parallel()
	w := newWorld(t, "colours", "a", "b")
	w.release()
	w.keeps(func() {
		w.stops(w.one("x"), "no node "+w.ns+"-x with a plugin pod")
		r := w.one("a")
		r.limit = 0
		w.stops(r, "node "+w.ns+"-a was not moved before the time limit")
		w.answer = func(pod) (string, error) { return "v1 role=serving takeover=ready served=1 lost=1\n", nil }
		w.stops(w.one("a"), "node "+w.ns+"-a cannot move now", lost)
		w.answer = nil
		w.call("PATCH", w.node("a"), asMerge, `{"spec":{"unschedulable":true}}`)
		w.stops(w.one("a"), "node "+w.ns+"-a cannot move now: cordoned")
	})
	if len(w.writes) != 0 {
		t.Errorf("the program wrote %v", w.writes)
	}
}

func TestANamedNodeMovesAloneAndNotWhileAnotherOneDoes(t *testing.T) {
	t.Parallel()
	w := newWorld(t, "colours", "a", "b", "c")
	w.release()
	w.finishes(w.one("b"))
	w.colours(map[string]string{"a": "", "b": green, "c": ""})
	w.inTheMiddle()
	w.keeps(func() {
		w.stops(w.one("c"), "node "+w.ns+"-a is in the middle of a move")
		w.finishes(w.one("b"))
	})
	w.finishes(w.one("a"))
	w.colours(map[string]string{"a": green, "b": green, "c": ""})
	if want := []string{"b both", "b green", "a both", "a green"}; !slices.Equal(w.writes, want) {
		t.Errorf("the labels were %v, want %v", w.writes, want)
	}
}

func TestANodeWhosePodCannotBeTakenOverIsLeftAlone(t *testing.T) {
	t.Parallel()
	w := newWorld(t, "colours", "a", "b")
	first, name := strings.TrimPrefix(w.pods()["a"][0], "blue "), ""
	w.answer = func(p pod) (string, error) {
		if p.uid == first {
			name = p.name
			return "v1 role=serving takeover=ready served=1 lost=1\n", nil
		}
		return "", nil
	}
	w.release()
	r := w.roller(nil)
	r.limit = 4 * time.Minute
	if out := w.finishes(r); !strings.Contains(out, "a: not started") || !strings.Contains(out, " logs -c plugin "+name+" | grep -e 'no takeover until' ") || !strings.Contains(out, "\nthe time limit passed: 1 of 2 nodes were not moved (lost not 0: 1)\n") {
		t.Errorf("the output does not report the node:\n%s", out)
	}
	w.colours(map[string]string{"a": "", "b": green})

	w.keeps(func() {
		w.wire = "103"
		w.apply("colours")
		w.stops(w.roller(t.Output()), `has the takeover wire "102" and the release "103"`)
	})
}

func TestAPodThatIsTooOldStopsTheRunBeforeALabel(t *testing.T) {
	t.Parallel()
	w := newWorld(t, "colours", "a")
	w.release()
	for _, c := range []struct {
		says string
		err  error
		took time.Duration
	}{{"", errors.New("exit status 1"), 3 * askAgain}, {"v1 role=serving takeover=off served=1 lost=0\n", nil, 0}} {
		w.answer = func(pod) (string, error) { return c.says, c.err }
		began := w.clock
		w.keeps(func() { w.stops(w.roller(t.Output()), "node "+w.ns+"-a cannot move live") })
		if d := w.clock.Sub(began); d != c.took {
			t.Errorf("the run stopped after %s, want %s", d, c.took)
		}
	}
	w.answer = nil

	w.apply("colours", "- name: plugin\n", "- name: registrar\n          image: x\n        - name: plugin\n")
	w.replacePods()
	w.release()
	w.keeps(func() { w.stops(w.roller(t.Output()), "has a registrar container") })
	w.wire = "101"
	w.apply("colours")
	w.replacePods()
	w.wire = "102"
	w.release()
	w.keeps(func() { w.stops(w.roller(t.Output()), `has the takeover wire "101"`) })
	if len(w.writes) != 0 {
		t.Errorf("the program wrote %v", w.writes)
	}
}

func TestOneFailedCallToTheOldPodDoesNotStopTheRun(t *testing.T) {
	t.Parallel()
	w := newWorld(t, "colours", "a")
	w.release()
	calls := 0
	w.answer = func(pod) (string, error) {
		if calls++; calls == 1 {
			return "", context.DeadlineExceeded
		}
		return "", nil
	}
	w.finishes(w.roller(nil))
	w.colours(map[string]string{"a": green})
}

func TestARollbackWritesNoLabelAlsoOnANodeWithBothColours(t *testing.T) {
	t.Parallel()
	w := newWorld(t, "colours", "a", "b")
	w.release()
	refused := func() {
		t.Helper()
		writes := len(w.writes)
		for _, wire := range []string{"101", "", "x"} {
			w.wire = wire
			w.apply("colours", "motte-vfsd:v0.0.0", "motte-vfsd:v0.0.0-older")
			w.keeps(func() {
				first, _, _ := strings.Cut(w.stops(w.roller(t.Output()), fmt.Sprintf("has the takeover wire %q", wire)), "\n")
				if !strings.Contains(first, "new nodes start with the older version at once") || !strings.Contains(first, coldPath) {
					t.Errorf("the first line is %q", first)
				}
			})
		}
		if got := w.writes[writes:]; len(got) != 0 {
			t.Errorf("the program wrote %v", got)
		}
	}
	refused()
	w.wire = "102"
	w.release()
	w.inTheMiddle()
	refused()
}

// Catches a rollback between two releases that both support a live move: on a node in the middle of one, and on a node that
// comes after others that could move.
func TestARollbackToALowerWireThanThatOfAnyPodWritesNoLabel(t *testing.T) {
	t.Parallel()
	w := newWorld(t, "colours", "a", "b")
	w.wire = "103"
	w.release()
	_, uid, _ := strings.Cut(w.pods()["b"][0], " ")
	newer := w.podName(uid)
	w.call("DELETE", "/api/v1/namespaces/"+w.ns+"/pods/"+newer+"?gracePeriodSeconds=0", asJSON, "")
	w.holds = map[string]string{}
	w.settle()
	refused := func(node string) {
		t.Helper()
		writes := len(w.writes)
		w.wire = "102"
		w.apply("colours")
		_, uid, _ := strings.Cut(w.pods()[node][0], " ")
		w.keeps(func() {
			w.stops(w.roller(t.Output()), `the pod `+w.podName(uid)+` on node `+w.ns+"-"+node+` has the takeover wire "103"`, `has only "102"`, "writes no label now", "cordon the node, drain its workloads")
		})
		if got := w.writes[writes:]; len(got) != 0 {
			t.Errorf("the program wrote %v", got)
		}
	}
	refused("b")
	w.wire = "103"
	w.release()
	w.replacePods()
	w.apply("colours", "motte-vfsd:v0.0.0", "motte-vfsd:v0.0.2")
	w.inTheMiddle()
	refused("a")
}

func TestTheOldPodMustSayThatItDoesNotServeBeforeTheLastLabel(t *testing.T) {
	t.Parallel()
	w := newWorld(t, "colours", "a")
	w.release()
	w.inTheMiddle()
	before := w.pods()["a"]
	var text string
	for _, c := range []struct {
		says string
		err  error
		took time.Duration
		want string
	}{
		{says: serving, took: 120 * time.Second, want: "Delete no pod and change no label"},
		{says: "ready\n", took: 120 * time.Second, want: "The new pod serves alone"},
		{err: errors.New("exit status 1"), took: 10 * time.Minute, want: "The new pod serves alone"},
	} {
		w.answer = func(p pod) (string, error) {
			if before[0] == p.colour+" "+p.uid {
				return c.says, c.err
			}
			return "", nil
		}
		began := w.clock
		w.keeps(func() { text = w.stops(w.roller(t.Output()), "the old pod motte-vfsd-", c.want) })
		if d := w.clock.Sub(began); d != c.took || strings.Contains(text, "kubectl delete") != (c.says != serving) {
			t.Errorf("%q: the run stopped after %s, want %s and a block unless both serve:\n%s", c.says, d, c.took, text)
		}
	}
	w.deletes(deleteBlock(t, text))
	w.settle()
	if pods := w.pods()["a"]; len(pods) != 2 || pods[0] != before[1] || len(w.writes) != 1 {
		t.Fatalf("the pods were %v and are %v after the labels %v", before, pods, w.writes)
	}
	w.finishes(w.roller(nil))
	w.colours(map[string]string{"a": blue})
}

// Catches a move that starts on what was true before the checks of the node, which can take half a minute.
func TestTheChecksBeforeAMoveAreOldWhenItStarts(t *testing.T) {
	t.Parallel()
	w := newWorld(t, "colours", "a", "b")
	w.release()
	slow := func(meanwhile func()) {
		calls := 0
		w.answer = func(pod) (string, error) {
			if calls++; calls == 1 {
				return "", context.DeadlineExceeded
			}
			return "", nil
		}
		w.onSleep = func() {
			w.onSleep = nil
			meanwhile()
		}
	}
	slow(func() {})
	r := w.roller(nil)
	r.limit = time.Second
	if out := w.finishes(r); len(w.writes) != 0 || !strings.Contains(out, "2 of 2 nodes were not moved") {
		t.Errorf("the program wrote %v after the limit:\n%s", w.writes, out)
	}
	slow(func() {
		w.person("b", `"both"`)
		w.settle()
		w.taint("b", "ToBeDeletedByClusterAutoscaler")
	})
	w.finishes(w.roller(nil))
	w.taint("b", "")
	w.wire = "103"
	w.release()
	w.replacePods()
	w.apply("colours", "motte-vfsd:v0.0.0", "motte-vfsd:v0.0.2")
	slow(func() {
		w.wire = "102"
		w.release()
	})
	w.stops(w.roller(t.Output()), `has the takeover wire "103"`)
	if want := []string{"b green", "a both", "a green"}; !slices.Equal(w.writes, want) {
		t.Errorf("the labels were %v, want %v", w.writes, want)
	}
}

func TestTwoProgramsAtOnceEndNoPodThatServes(t *testing.T) {
	t.Parallel()
	w := newWorld(t, "colours", "a", "b")
	w.release()
	var wg sync.WaitGroup
	for range 2 {
		wg.Go(func() {
			if err := w.roller(t.Output()).run(t.Context()); err != nil {
				t.Errorf("a run stopped: %v", err)
			}
		})
	}
	wg.Wait()
	w.colours(map[string]string{"a": green, "b": green})
}

func TestAStatusIsGoodOnlyWhenEveryWordOfItIs(t *testing.T) {
	t.Parallel()
	for line, good := range map[string]bool{
		serving: true,
		"v1 role=serving takeover=ready served=0 lost=0":                                   true,
		"v2 role=serving takeover=ready served=0 lost=0\n":                                 false,
		"v1 role=standby takeover=ready served=0 lost=0\n":                                 false,
		"v1 role=leading takeover=ready served=0 lost=0\n":                                 false,
		"v1 role=serving takeover=ended served=0 lost=0\n":                                 false,
		"v1 role=serving takeover=ready served=0 lost=unknown\n":                           false,
		"v1 role=serving takeover=ready served=unknown lost=unknown\n":                     false,
		"v1 role=serving takeover=ready served=0\n":                                        false,
		"warning\nv1 role=serving takeover=ready served=0 lost=0\n":                        false,
		"v1 role=serving takeover=ready served=0 lost=0\nv1 role=standby takeover=ended\n": false,
		"": false,
	} {
		if s := parseStatus([]byte(line), nil); s.good != good {
			t.Errorf("%q is good: %v, want %v", line, s.good, good)
		}
	}
	if s := parseStatus([]byte(serving), fmt.Errorf("exit 1")); s.good {
		t.Error("an answer with an error is good")
	}
}

func TestOnlyAnOldPodBesideOneThatWasGoodForTheWholeTimeIsLeftByAMove(t *testing.T) {
	t.Parallel()
	now := time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, c := range []struct {
		label string
		young time.Duration
		ended bool
		want  state
	}{
		{blue, 2 * time.Minute, true, ending},
		{blue, 2 * time.Minute, false, ending},
		{blue, 5 * time.Second, true, changed},
		{blue, 5 * time.Second, false, changed},
		{"", time.Hour, true, changed},
	} {
		n := &node{label: c.label, pods: []pod{{colour: green, created: now.Add(-24 * time.Hour)}, {colour: blue, created: now.Add(-c.young)}}}
		if c.ended {
			n.pods[0].deleted = now
		}
		if got := n.state(now, 2*time.Minute); got != c.want {
			t.Errorf("a node with %+v has the state %d", c, got)
		}
	}
}

func TestRestartAfterTheLastLabelStopsTheRun(t *testing.T) {
	t.Parallel()
	for _, phase := range []string{"retiring", "alone"} {
		t.Run(phase, func(t *testing.T) {
			now := time.Unix(1000, 0)
			label := both
			reads := 0
			kubectl := func(_ context.Context, args ...string) ([]byte, error) {
				if args[0] == "label" {
					if args[3] != nodeLabel+"="+green || label != both {
						t.Fatalf("unexpected write: %v", args)
					}
					label = green
					return nil, nil
				}
				if args[2] == "exec" {
					if args[5] == blue {
						return []byte("v1 role=standby takeover=ended"), nil
					}
					return []byte("v1 role=serving takeover=ready served=1 lost=0"), nil
				}
				old := `{"kind":"Pod","metadata":{"name":"blue","uid":"old","labels":{"motte.dev/takeover-wire":"102"},"ownerReferences":[{"controller":true,"uid":"b"}]},"spec":{"nodeName":"a"}},`
				restarts := 2
				if label == green {
					reads++
					restarts++
					if phase == "alone" || reads > 1 {
						old = ""
					}
				}
				return fmt.Appendf(nil, `{"items":[
     {"kind":"DaemonSet","metadata":{"name":"motte-vfsd","uid":"b"},"spec":{"template":{"metadata":{"labels":{"motte.dev/takeover-wire":"102"}}}}},
     {"kind":"DaemonSet","metadata":{"name":"motte-vfsd-green","uid":"g"},"spec":{"template":{"metadata":{"labels":{"motte.dev/takeover-wire":"102"}}}}},
     {"kind":"Node","metadata":{"name":"a","labels":{"motte.dev/plugin":%q}}},%s
     {"kind":"Pod","metadata":{"name":"green","uid":"new","creationTimestamp":"1970-01-01T00:01:00Z","labels":{"motte.dev/takeover-wire":"102"},"ownerReferences":[{"controller":true,"uid":"g"}]},"spec":{"nodeName":"a"},"status":{"containerStatuses":[{"name":"plugin","restartCount":%d}]}}]}`, label, old, restarts), nil
			}
			r := newRoller(kubectl, "test", time.Hour, t.Output())
			r.now = func() time.Time { return now }
			r.sleep = func(_ context.Context, d time.Duration) error { now = now.Add(d); return nil }
			w := world{t: t}
			w.stops(r, "restarted after it served")
			if reads != 1 {
				t.Errorf("%d reads after the label, want a stop at the first", reads)
			}
		})
	}
}
