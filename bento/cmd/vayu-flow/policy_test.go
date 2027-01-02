// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 The VayuMQ Authors

package main

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func TestPolicy(t *testing.T) {
	names := map[string]bool{"kafka": true, "http_server": true, "command": true, "mapping": true, "socket": true, "file": true, "prometheus": true, "processors": true, "none": true}
	conf := map[string]any{
		"http":     map[string]any{"address": "127.0.0.1:4195"},
		"logger":   map[string]any{"file": map[string]any{"path": ""}},
		"metrics":  map[string]any{"prometheus": map[string]any{}},
		"buffer":   map[string]any{"none": map[string]any{}},
		"input":    map[string]any{"http_server": map[string]any{"path": "/"}, "processors": []any{}},
		"pipeline": map[string]any{"processors": []any{map[string]any{"mapping": "root = this"}, map[string]any{"command": map[string]any{"name": "sh"}}}},
		"output":   map[string]any{"kafka": map[string]any{"topic": "t"}},
	}
	u := used(conf, names)
	if !reflect.DeepEqual(u, []string{"command", "http_server", "kafka", "mapping"}) {
		t.Fatalf("used %v", u)
	}
	if got := refused(u, nil, []string{"command", "sock*"}); !reflect.DeepEqual(got, []string{"command"}) {
		t.Fatalf("deny %v", got)
	}
	if got := refused(u, []string{"kafka", "http_*", "mapping", "command"}, []string{"comm*"}); !reflect.DeepEqual(got, []string{"command"}) {
		t.Fatalf("deny wins %v", got)
	}
	if got := refused(u, []string{"kafka"}, nil); !reflect.DeepEqual(got, []string{"command", "http_server", "mapping"}) {
		t.Fatalf("allow %v", got)
	}
	if got := refused(u, nil, nil); len(got) != 0 {
		t.Fatalf("no lists %v", got)
	}
}

func TestConfigFiles(t *testing.T) {
	dir := t.TempDir()
	os.WriteFile(filepath.Join(dir, "a.yaml"), []byte("input:\n  stdin: {}\n"), 0o600)
	os.WriteFile(filepath.Join(dir, "b.txt"), []byte("x"), 0o600)
	got := configFiles([]string{"-c", "main.yaml", "--resources=r.yaml", "streams", dir})
	want := []string{"main.yaml", "r.yaml", filepath.Join(dir, "a.yaml")}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v", got)
	}
	if err := checkPolicy([]string{"streams", dir}, nil, []string{"stdin"}); err == nil {
		t.Fatal("a denied component in a streams folder was accepted")
	}
}

func TestFileSecrets(t *testing.T) {
	dir := t.TempDir()
	os.WriteFile(filepath.Join(dir, "VAYU_TEST_PW"), []byte("s3cret\n"), 0o600)
	os.WriteFile(filepath.Join(dir, "VAYU_TEST_SET"), []byte("from-file"), 0o600)
	t.Setenv("VAYU_TEST_SET", "from-env")
	if err := loadSecrets([]string{"file:" + dir}); err != nil {
		t.Fatal(err)
	}
	if os.Getenv("VAYU_TEST_PW") != "s3cret" || os.Getenv("VAYU_TEST_SET") != "from-env" {
		t.Fatalf("got %q %q", os.Getenv("VAYU_TEST_PW"), os.Getenv("VAYU_TEST_SET"))
	}
	if loadSecrets([]string{"vault:x"}) == nil {
		t.Fatal("an unknown source was accepted")
	}
}
