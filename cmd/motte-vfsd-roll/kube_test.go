package main

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"go.majorcontext.com/tools/testcount"
)

func TestMain(m *testing.M) { os.Exit(testcount.Run(m)) }

const (
	kubeURL = "https://127.0.0.1:26443"
	asJSON  = "application/json"
	asMerge = "application/merge-patch+json"
	asApply = "application/apply-patch+yaml"
)

// controller is the DaemonSet controller of Kubernetes with its own etcd and API server. It has no scheduler and no
// kubelet: world plays them. The tests of the package share one, each in a namespace and on nodes of its own.
type controller struct {
	bin, config, token string
	http               *http.Client
}

var (
	kubeOnce sync.Once
	kube     *controller
)

func startController(t *testing.T) *controller {
	t.Helper()
	bin := os.Getenv("MOTTE_TEST_KUBE_BIN")
	if bin == "" {
		if os.Getenv("MOTTE_TEST_REQUIRE_COMPAT") != "" {
			t.Fatal("MOTTE_TEST_KUBE_BIN is unset")
		}
		t.Skip("MOTTE_TEST_KUBE_BIN is unset")
	}
	kubeOnce.Do(func() { kube = newController(t, bin) })
	if kube == nil {
		t.Fatal("the controller did not start")
	}
	return kube
}

func newController(t *testing.T, bin string) *controller {
	dir, err := os.MkdirTemp("", "kube")
	must(t, err)
	in := func(name string) string { return filepath.Join(dir, name) }
	var running []*exec.Cmd
	testcount.AtExit(func() {
		for _, c := range slices.Backward(running) {
			_ = c.Process.Kill()
			_ = c.Wait()
		}
		_ = os.RemoveAll(dir)
	})
	run := func(name string, args ...string) {
		log, err := os.Create(in(name + ".log"))
		must(t, err)
		defer log.Close()
		cmd := testcount.Command(t, filepath.Join(bin, name), args...)
		cmd.Stdout, cmd.Stderr = log, log
		must(t, cmd.Start())
		running = append(running, cmd)
	}
	c := &controller{bin: bin, config: in("kubeconfig"), token: rand.Text(),
		http: &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{InsecureSkipVerify: true}, MaxIdleConnsPerHost: 16}}}
	key := in("sa.key")
	out, err := testcount.Command(t, "openssl", "genrsa", "-out", key, "2048").CombinedOutput()
	if err != nil {
		t.Fatalf("a key: %v: %s", err, out)
	}
	must(t, os.WriteFile(in("tokens"), []byte(c.token+`,admin,1,"system:masters"`), 0o600))
	must(t, os.WriteFile(c.config, fmt.Appendf(nil, `{"apiVersion":"v1","kind":"Config","current-context":"l",
"clusters":[{"name":"l","cluster":{"server":"`+kubeURL+`","insecure-skip-tls-verify":true}}],
"users":[{"name":"a","user":{"token":%q}}],"contexts":[{"name":"l","context":{"cluster":"l","user":"a"}}]}`, c.token), 0o600))
	const etcd, peer = "http://127.0.0.1:23790", "http://127.0.0.1:23800"
	run("etcd", "--unsafe-no-fsync", "--data-dir="+in("etcd"), "--listen-client-urls="+etcd, "--advertise-client-urls="+etcd,
		"--listen-peer-urls="+peer, "--initial-advertise-peer-urls="+peer, "--initial-cluster=default="+peer)
	run("kube-apiserver", "--etcd-servers="+etcd, "--bind-address=127.0.0.1", "--advertise-address=192.0.2.1", "--secure-port=26443", "--cert-dir="+in("pki"), "--token-auth-file="+in("tokens"),
		"--service-account-key-file="+key, "--service-account-signing-key-file="+key, "--service-account-issuer=https://kubernetes.default.svc",
		"--authorization-mode=RBAC", "--service-cluster-ip-range=10.0.0.0/24", "--allow-privileged=true", "--disable-admission-plugins=ServiceAccount")
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	for {
		err := c.send(ctx, "GET", "/readyz?verbose", asJSON, "", nil)
		if err == nil {
			break
		}
		if ctx.Err() != nil {
			log, _ := os.ReadFile(in("kube-apiserver.log"))
			t.Fatalf("the API server did not start: %v\n%s", err, log[max(0, len(log)-4096):])
		}
		pause()
	}
	run("kube-controller-manager", "--kubeconfig="+c.config, "--controllers=daemonset-controller", "--leader-elect=false", "--secure-port=0",
		"--kube-api-qps=500", "--kube-api-burst=500")
	return c
}

func pause() {
	time.Sleep(20 * time.Millisecond) //lint:allow wallclock another process works
}

func (c *controller) send(ctx context.Context, method, path, kind, body string, out any) error {
	req, err := http.NewRequestWithContext(ctx, method, kubeURL+path, strings.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("Content-Type", kind)
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	if resp.StatusCode >= 300 {
		return fmt.Errorf("%s %s: %s: %s", method, path, resp.Status, b)
	}
	if out == nil {
		return nil
	}
	return json.Unmarshal(b, out)
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

const noRoom = "0/1 nodes are available: 1 Insufficient memory."

// world is the cluster of one test: a namespace, its nodes and the clock. It plays the scheduler, the kubelet and the
// plugin, whose newer pod takes the volumes over unless answer says something else.
type world struct {
	t  *testing.T
	c  *controller
	ns string

	mu      sync.Mutex
	clock   time.Time
	created map[string]time.Time
	deleted map[string]time.Time
	// holds is the pod that serves the volumes of each node. The test fails when the controller ends it.
	holds map[string]string
	// wire is the takeover wire of the templates that apply sends.
	wire string
	// stuck says that no new pod takes the volumes over.
	stuck bool
	// full says that the scheduler finds no room for a green pod.
	full bool
	// harmless allows that, for a test whose person changes a label.
	harmless bool
	writes   []string
	twoMoves bool

	// answer replaces the status of a pod unless it returns "" and no error.
	answer func(p pod) (string, error)
	// onSleep runs at each sleep of the program and onWrite around each of its label writes.
	onSleep func()
	onWrite func(node, value string, after bool)
}

func newWorld(t *testing.T, golden string, nodes ...string) *world {
	t.Helper()
	w := &world{t: t, c: startController(t), wire: strconv.Itoa(firstWire), clock: time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC),
		ns: "t" + strings.ToLower(rand.Text()[:8]), created: map[string]time.Time{}, deleted: map[string]time.Time{}, holds: map[string]string{}}
	w.call("POST", "/api/v1/namespaces", asJSON, `{"metadata":{"name":"`+w.ns+`"}}`)
	for _, n := range nodes {
		w.join(n)
	}
	w.apply(golden)
	w.settle()
	w.clock = w.clock.Add(time.Hour)
	return w
}

func (w *world) call(method, path, kind, body string) {
	w.t.Helper()
	must(w.t, w.c.send(w.t.Context(), method, path, kind, body, nil))
}

func (w *world) node(n string) string { return "/api/v1/nodes/" + w.ns + "-" + n }

func (w *world) join(n string) {
	w.t.Helper()
	w.call("POST", "/api/v1/nodes", asJSON, `{"metadata":{"name":"`+w.ns+"-"+n+`","labels":{"case":"`+w.ns+`"}}}`)
	w.call("PATCH", w.node(n)+"/status", asMerge, `{"status":{"allocatable":{"cpu":"9","memory":"9Gi","pods":"99"},"capacity":{"cpu":"9","memory":"9Gi","pods":"99"},"conditions":[{"type":"Ready","status":"True","reason":"x","message":"x"}]}}`)
	w.call("PATCH", w.node(n), asMerge, `{"spec":{"taints":null}}`)
}

// person changes the label of a node, null removes it.
func (w *world) person(n, value string) {
	w.t.Helper()
	w.call("PATCH", w.node(n), asMerge, `{"metadata":{"labels":{"`+nodeLabel+`":`+value+`}}}`)
}

// apply applies the DaemonSets of the plugin from a golden render of the chart, with replacements, and waits until the
// controller has seen them.
func (w *world) apply(golden string, replace ...string) {
	w.t.Helper()
	b, err := os.ReadFile("../../charts/motte-vfsd/ci/golden/" + golden + ".yaml")
	must(w.t, err)
	text := strings.NewReplacer(append(replace, "namespace: default", "namespace: "+w.ns, "kubernetes.io/os: linux", "case: "+w.ns)...).Replace(string(b))
	text = wireLine.ReplaceAllString(text, wireLabel+`: "`+w.wire+`"`)
	for doc := range strings.SplitSeq(text, "\n---\n") {
		for name := range setNames {
			if strings.Contains(doc, "kind: DaemonSet\nmetadata:\n  name: "+name+"\n") {
				w.call("PATCH", w.sets()+"/"+name+"?fieldManager=test&force=true", asApply, doc)
			}
		}
	}
	w.seen()
}

// replacePods takes every pod to the current template by the cold path.
func (w *world) replacePods() {
	w.t.Helper()
	w.call("DELETE", "/api/v1/namespaces/"+w.ns+"/pods?gracePeriodSeconds=0", asJSON, "")
	w.holds = map[string]string{}
	w.settle()
}

var wireLine = regexp.MustCompile(regexp.QuoteMeta(wireLabel) + `: ".*"`)

func (w *world) sets() string { return "/apis/apps/v1/namespaces/" + w.ns + "/daemonsets" }

func (w *world) list(path string) []object {
	w.t.Helper()
	var l struct{ Items []object }
	must(w.t, w.c.send(w.t.Context(), "GET", path, asJSON, "", &l))
	return l.Items
}

func (w *world) seen() {
	w.t.Helper()
	for !w.t.Failed() && slices.ContainsFunc(w.list(w.sets()), func(o object) bool { return o.Status.ObservedGeneration != o.Metadata.Generation }) {
		pause()
	}
}

// sync makes the controller look at every node again. It reads pods and sets from two streams, so once is not enough.
func (w *world) sync() {
	w.t.Helper()
	for i := range 2 {
		for _, s := range w.list(w.sets()) {
			w.call("PATCH", w.sets()+"/"+s.Metadata.Name, asMerge, fmt.Sprintf(`{"spec":{"revisionHistoryLimit":%d}}`, 5+i))
		}
		w.seen()
	}
}

func colourOf(podName string) string {
	if strings.HasPrefix(podName, "motte-vfsd-green-") {
		return green
	}
	return blue
}

func (w *world) nodes() []object {
	return w.list("/api/v1/nodes?labelSelector=case%3D" + w.ns)
}

func (w *world) label(n string) string {
	w.t.Helper()
	for _, o := range w.nodes() {
		if o.Metadata.Name == w.ns+"-"+n {
			return o.Metadata.Labels[nodeLabel]
		}
	}
	return "gone"
}

// pods returns the pods by node, "COLOUR UID" each, the older one first.
func (w *world) pods() map[string][]string {
	w.t.Helper()
	all := w.list("/api/v1/namespaces/" + w.ns + "/pods")
	slices.SortFunc(all, func(a, b object) int { return w.created[a.Metadata.UID].Compare(w.created[b.Metadata.UID]) })
	out := map[string][]string{}
	for _, p := range all {
		n := strings.TrimPrefix(p.Spec.NodeName, w.ns+"-")
		out[n] = append(out[n], colourOf(p.Metadata.Name)+" "+p.Metadata.UID)
	}
	return out
}

// settle waits until each node has the pods that its label asks for. It binds new pods, ends the pods that the controller
// deleted, and gives the newer pod of a node the volumes.
func (w *world) settle() {
	w.t.Helper()
	w.mu.Lock()
	defer w.mu.Unlock()
	pods := "/api/v1/namespaces/" + w.ns + "/pods"
	for !w.t.Failed() && w.t.Context().Err() == nil {
		one := len(w.list(w.sets())) == 1
		known, want := map[string]bool{}, map[string]bool{}
		for _, n := range w.nodes() {
			l := n.Metadata.Labels[nodeLabel]
			if len(n.Spec.Taints) > 0 && n.Spec.Taints[0].Key == "ToBeDeletedByClusterAutoscaler" {
				continue // The controller creates no pod there.
			}
			known[n.Metadata.Name] = true
			want[n.Metadata.Name+" "+blue] = l != green
			want[n.Metadata.Name+" "+green] = !one && (l == both || l == green)
		}
		busy := false
		for _, p := range w.list(pods) {
			m := p.Metadata
			w.see(m.UID, m.DeletionTimestamp != nil)
			switch {
			case p.Spec.NodeName == "" && m.DeletionTimestamp == nil:
				n := p.waitsFor()
				if w.full && colourOf(m.Name) == green {
					w.call("PATCH", pods+"/"+m.Name+"/status", asMerge, `{"status":{"conditions":[{"type":"PodScheduled","status":"False","reason":"Unschedulable","message":"`+noRoom+`"}]}}`)
					delete(want, n+" "+green)
					continue
				}
				busy = true
				_ = w.c.send(w.t.Context(), "POST", pods+"/"+m.Name+"/binding", asJSON,
					`{"metadata":{"name":"`+m.Name+`"},"target":{"kind":"Node","name":"`+n+`"}}`, nil)
			case m.DeletionTimestamp != nil:
				busy = true
				if w.holds[p.Spec.NodeName] == m.UID {
					if !w.harmless {
						w.t.Errorf("the controller ended pod %s, which serves the volumes of %s", m.Name, p.Spec.NodeName)
					}
					delete(w.holds, p.Spec.NodeName)
				}
				_ = w.c.send(w.t.Context(), "DELETE", pods+"/"+m.Name+"?gracePeriodSeconds=0", asJSON, "", nil)
			default:
				k := p.Spec.NodeName + " " + colourOf(m.Name)
				busy = busy || known[p.Spec.NodeName] && !want[k]
				delete(want, k)
				old := w.holds[p.Spec.NodeName]
				if old == "" || !w.stuck && w.created[m.UID].After(w.created[old]) {
					w.holds[p.Spec.NodeName] = m.UID
				}
			}
		}
		for _, missing := range want {
			busy = busy || missing
		}
		if !busy {
			return
		}
		pause()
	}
}

func (w *world) see(uid string, deleted bool) {
	if _, ok := w.created[uid]; !ok {
		w.created[uid] = w.clock
	}
	if _, ok := w.deleted[uid]; deleted && !ok {
		w.deleted[uid] = w.clock
	}
}

// runs runs the block of a stop that deletes a pod, as a person does. Its kubectl is the real one, but for exec.
func (w *world) runs(block string) (string, error) {
	w.t.Helper()
	bin := w.t.TempDir()
	script := "#!/bin/sh\ncase \" $* \" in\n"
	for _, p := range w.list("/api/v1/namespaces/" + w.ns + "/pods") {
		if out, err := w.exec(p.Metadata.Name); err == nil {
			script += "*\" exec -c plugin " + p.Metadata.Name + " \"*) echo '" + strings.TrimSpace(string(out)) + "'; exit;;\n"
		}
	}
	script += "*\" exec \"*) exit 1;;\nesac\nexec " + filepath.Join(w.c.bin, "kubectl") + " --kubeconfig=" + w.c.config + " \"$@\"\n"
	must(w.t, os.WriteFile(filepath.Join(bin, "kubectl"), []byte(script), 0o755))
	cmd := testcount.Command(w.t, "sh", "-c", block)
	cmd.Env = append(os.Environ(), "PATH="+bin+":"+os.Getenv("PATH"))
	out, err := cmd.CombinedOutput()
	return string(out), err
}

func (w *world) deletes(block string) {
	w.t.Helper()
	if out, err := w.runs(block); err != nil {
		w.t.Fatalf("the block failed: %v\n%s", err, out)
	}
}

func (w *world) podName(uid string) string {
	w.t.Helper()
	for _, p := range w.list("/api/v1/namespaces/" + w.ns + "/pods") {
		if p.Metadata.UID == uid {
			return p.Metadata.Name
		}
	}
	w.t.Fatalf("no pod has the UID %s", uid)
	return ""
}

// roller returns the program on this world. Its reads and writes go through kubectl; only exec, the clock and the times of
// the pods are of the test.
func (w *world) roller(out io.Writer) *roller {
	r := newRoller(w.kubectl, w.ns, 100*time.Hour, out)
	r.poll = 40 * time.Second
	r.now = func() time.Time {
		w.mu.Lock()
		defer w.mu.Unlock()
		return w.clock
	}
	r.sleep = func(ctx context.Context, d time.Duration) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		w.settle()
		w.mu.Lock()
		w.clock = w.clock.Add(d)
		w.mu.Unlock()
		if w.onSleep != nil {
			w.onSleep()
		}
		return ctx.Err()
	}
	return r
}

func (w *world) kubectl(ctx context.Context, args ...string) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if i := slices.Index(args, "exec"); i >= 0 {
		return w.exec(args[i+3])
	}
	var node, value string
	if args[0] == "label" {
		node, value = strings.TrimPrefix(args[2], w.ns+"-"), strings.TrimPrefix(args[3], nodeLabel+"=")
		if w.onWrite != nil {
			w.onWrite(node, value, false)
		}
	}
	cmd := testcount.Command(w.t, filepath.Join(w.c.bin, "kubectl"), append([]string{"--kubeconfig=" + w.c.config, "--cache-dir=" + filepath.Dir(w.c.config)}, args...)...)
	out, err := cmd.Output()
	if exit := new(exec.ExitError); errors.As(err, &exit) {
		return nil, fmt.Errorf("%w: %s", err, exit.Stderr)
	}
	if err != nil {
		return nil, err
	}
	if node != "" {
		w.wrote(node, value)
		return out, nil
	}
	return w.own(out)
}

func (w *world) wrote(node, value string) {
	w.mu.Lock()
	w.writes = append(w.writes, node+" "+value)
	w.mu.Unlock()
	moving := 0
	for _, n := range w.nodes() {
		if n.Metadata.Labels[nodeLabel] == both {
			moving++
		}
	}
	if moving > 1 && !w.twoMoves {
		w.t.Errorf("%d nodes move at once", moving)
	}
	if w.onWrite != nil {
		w.onWrite(node, value, true)
	}
}

// own keeps the nodes of this test and sets the times of its pods to those of its clock.
func (w *world) own(list []byte) ([]byte, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	var l struct {
		Items []map[string]any `json:"items"`
	}
	if err := json.Unmarshal(list, &l); err != nil {
		return nil, err
	}
	l.Items = slices.DeleteFunc(l.Items, func(o map[string]any) bool {
		m := o["metadata"].(map[string]any)
		labels, _ := m["labels"].(map[string]any)
		if o["kind"] == "Pod" {
			uid := m["uid"].(string)
			w.see(uid, m["deletionTimestamp"] != nil)
			m["creationTimestamp"] = w.created[uid]
			if d, ok := w.deleted[uid]; ok && m["deletionTimestamp"] != nil {
				grace, _ := m["deletionGracePeriodSeconds"].(float64)
				m["deletionTimestamp"] = d.Add(time.Duration(grace) * time.Second)
			}
		}
		return o["kind"] == "Node" && labels["case"] != w.ns
	})
	return json.Marshal(l)
}

const serving = "v1 role=serving takeover=ready served=2 lost=0 later=x\n"

func (w *world) exec(name string) ([]byte, error) {
	var p object
	if err := w.c.send(w.t.Context(), "GET", "/api/v1/namespaces/"+w.ns+"/pods/"+name, asJSON, "", &p); err != nil {
		return nil, err
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.answer != nil {
		if s, err := w.answer(pod{name: name, uid: p.Metadata.UID, colour: colourOf(name)}); s != "" || err != nil {
			return []byte(s), err
		}
	}
	if w.holds[p.Spec.NodeName] == p.Metadata.UID {
		return []byte(serving), nil
	}
	return []byte("v1 role=standby takeover=none served=0 lost=unknown\n"), nil
}
