package github

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"go.majorcontext.com/motte/internal/release/publish"
	"go.majorcontext.com/motte/internal/release/publish/publishtest"
)

// fakeGH is a gh that keeps releases and their assets in memory.
type fakeGH map[string]map[string]string

func (g fakeGH) run(args ...string) error {
	if len(args) == 4 && args[0] == "api" && args[2] == "DELETE" {
		tag, name, _ := strings.Cut(args[3], "/")
		if g[tag][name] != partial {
			return errors.New("asset not found")
		}
		delete(g[tag], name)
		return nil
	}
	if len(args) < 3 || args[0] != "release" {
		return errors.New("unexpected gh call")
	}
	tag := args[2]
	switch args[1] {
	case "view":
		if g[tag] == nil {
			return errors.New("release not found")
		}
	case "create":
		g[tag] = map[string]string{}
	case "upload":
		if g[tag] == nil {
			return errors.New("release not found")
		}
		data, err := os.ReadFile(args[3])
		if err != nil {
			return err
		}
		name := filepath.Base(args[3])
		if _, there := g[tag][name]; there {
			return errors.New("asset under the same name already exists")
		}
		g[tag][name] = string(data)
	case "download":
		data, there := g[tag][args[4]]
		if !there {
			return errors.New("no assets match the file pattern")
		}
		return os.WriteFile(filepath.Join(args[6], args[4]), []byte(data), 0o644)
	default:
		return errors.New("unexpected gh call")
	}
	return nil
}

// partial stands for the bytes of an asset whose upload stopped.
const partial = "\x00partial"

func (g fakeGH) output(args ...string) ([]byte, error) {
	if len(args) != 5 || args[1] != "view" || args[4] != "assets" || g[args[2]] == nil {
		return nil, errors.New("unexpected gh call")
	}
	assets := []map[string]string{}
	for name, data := range g[args[2]] {
		state := "uploaded"
		if data == partial {
			state = "starter"
		}
		assets = append(assets, map[string]string{"name": name, "state": state, "apiUrl": args[2] + "/" + name})
	}
	return json.Marshal(map[string]any{"assets": assets})
}

func TestAPublishFinishesAnUploadThatStopped(t *testing.T) {
	t.Parallel()
	g := fakeGH{"v1.2.3": {"jj": partial}}
	file := filepath.Join(t.TempDir(), "jj")
	if err := os.WriteFile(file, []byte("whole"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := (Publisher{Run: g.run, Output: g.output}).Publish("v1.2.3", []string{file}); err != nil || g["v1.2.3"]["jj"] != "whole" {
		t.Errorf("Publish = %v with asset %q, want the whole file", err, g["v1.2.3"]["jj"])
	}
}

func TestAPublishKeepsAnAssetThatAnotherOneFinished(t *testing.T) {
	t.Parallel()
	g := fakeGH{"v1.2.3": {"jj": partial}}
	file := filepath.Join(t.TempDir(), "jj")
	if err := os.WriteFile(file, []byte("late"), 0o644); err != nil {
		t.Fatal(err)
	}
	p := Publisher{Run: g.run, Output: func(args ...string) ([]byte, error) {
		out, err := g.output(args...)
		g["v1.2.3"]["jj"] = "first"
		return out, err
	}}
	if err := p.Publish("v1.2.3", []string{file}); err == nil || g["v1.2.3"]["jj"] != "first" {
		t.Errorf("Publish = %v with asset %q, want an error and the first asset", err, g["v1.2.3"]["jj"])
	}
}

func TestConformance(t *testing.T) {
	t.Parallel()
	publishtest.Run(t, func(t *testing.T) (publish.Publisher, func() map[string]string) {
		g := fakeGH{}
		return Publisher{Run: g.run, Output: g.output}, func() map[string]string { return g["v1.2.3"] }
	})
}
