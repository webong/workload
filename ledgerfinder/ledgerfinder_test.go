package ledgerfinder

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/webong/ext/pkg/ext-go/cengine/ledger"
	"github.com/webong/ext/pkg/ext-go/cengine/library"
)

// interpreterFinder matches workload.InterpreterFinder without importing the
// root module, so this module builds against any workload release.
type interpreterFinder interface {
	Find(ctx context.Context, names []string) ([]string, error)
}

var _ interpreterFinder = (*Finder)(nil)

type fakeScanner struct {
	programs   []ledger.Program
	err        error
	names      []string
	searchPath string
}

func (s *fakeScanner) ScanPrograms(_ context.Context, names []string, searchPath string) ([]ledger.Program, error) {
	s.names, s.searchPath = names, searchPath
	return s.programs, s.err
}

func TestFindOrdersByNameThenSearchPath(t *testing.T) {
	scanner := &fakeScanner{programs: []ledger.Program{
		{Name: "lua", Path: "/opt/bin/lua"},
		{Name: "lua5.4", Path: "/opt/bin/lua5.4"},
		{Name: "lua", Path: "/usr/bin/lua"},
		{Name: "lua", Path: "/usr/bin/lua"},
		{Name: "other", Path: "/usr/bin/other"},
	}}
	f, err := New(scanner)
	if err != nil {
		t.Fatal(err)
	}
	f.SearchPath = "/opt/bin:/usr/bin"
	got, err := f.Find(context.Background(), []string{"lua5.4", "lua"})
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"/opt/bin/lua5.4", "/opt/bin/lua", "/usr/bin/lua"}
	if !reflect.DeepEqual(got, want) || scanner.searchPath != "/opt/bin:/usr/bin" {
		t.Fatalf("got %v from %q, want %v", got, scanner.searchPath, want)
	}
}

func TestFindDefaultsToPATHAndReportsErrors(t *testing.T) {
	t.Setenv("PATH", "/custom/bin")
	scanner := &fakeScanner{err: errors.New("scan failed")}
	f, _ := New(scanner)
	if _, err := f.Find(context.Background(), []string{"node"}); err == nil || scanner.searchPath != "/custom/bin" {
		t.Fatalf("got %v with search path %q", err, scanner.searchPath)
	}
	if got, err := f.Find(context.Background(), nil); got != nil || err != nil {
		t.Fatalf("no names: %v, %v", got, err)
	}
	if _, err := New(nil); err == nil {
		t.Fatal("want error for a missing library")
	}
}

// TestFindWithLedger runs against the real C ledger when EXT_LEDGER_LIBRARY
// names its shared library.
func TestFindWithLedger(t *testing.T) {
	path := os.Getenv("EXT_LEDGER_LIBRARY")
	if path == "" {
		t.Skip("set EXT_LEDGER_LIBRARY to the ledger shared library to run this test")
	}
	native, err := library.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	lib, err := ledger.Bind(native)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	for _, name := range []string{"fakenode", "notexecutable"} {
		mode := os.FileMode(0o755)
		if name == "notexecutable" {
			mode = 0o644
		}
		if err = os.WriteFile(filepath.Join(dir, name), []byte("#!/bin/sh\n"), mode); err != nil {
			t.Fatal(err)
		}
	}
	f, _ := New(lib)
	f.SearchPath = dir
	got, err := f.Find(context.Background(), []string{"fakenode", "notexecutable", "missing"})
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{filepath.Join(dir, "fakenode")}; !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}
