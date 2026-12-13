// Package ledgerfinder finds interpreters with Ext's ledger. Its Finder
// implements workload.InterpreterFinder: ledger checks executables and resolves
// their links without running them.
//
// It is a separate module so that workload's root keeps using only the
// standard library. Ledger is a C library loaded at run time; loading it is the
// application's job, as Ext's binding requires.
package ledgerfinder

import (
	"context"
	"errors"
	"os"
	"sort"

	"github.com/webong/ext/pkg/ext-go/cengine/ledger"
)

// Scanner is the part of ledger the finder uses. *ledger.Library implements it.
type Scanner interface {
	ScanPrograms(ctx context.Context, names []string, searchPath string) ([]ledger.Program, error)
}

// Finder finds named executables on SearchPath with ledger. An empty
// SearchPath means the process's PATH when Find is called.
type Finder struct {
	scanner    Scanner
	SearchPath string
}

// New returns a Finder that scans with lib, usually a *ledger.Library bound
// with ledger.Bind.
func New(lib Scanner) (*Finder, error) {
	if lib == nil {
		return nil, errors.New("ledgerfinder: ledger library is required")
	}
	return &Finder{scanner: lib}, nil
}

// Find returns the absolute paths of executables named in names, in the order
// of names and then of the search path. A name that is not found is left out.
func (f *Finder) Find(ctx context.Context, names []string) ([]string, error) {
	if len(names) == 0 {
		return nil, nil
	}
	searchPath := f.SearchPath
	if searchPath == "" {
		searchPath = os.Getenv("PATH")
	}
	programs, err := f.scanner.ScanPrograms(ctx, names, searchPath)
	if err != nil {
		return nil, err
	}
	return order(names, programs), nil
}

// order sorts programs by the position of their name in names, keeping
// ledger's search-path order among programs with the same name, and drops
// duplicate paths and programs that were not asked for.
func order(names []string, programs []ledger.Program) []string {
	rank := make(map[string]int, len(names))
	for i, name := range names {
		if _, ok := rank[name]; !ok {
			rank[name] = i
		}
	}
	kept := make([]ledger.Program, 0, len(programs))
	for _, p := range programs {
		if _, ok := rank[p.Name]; ok && p.Path != "" {
			kept = append(kept, p)
		}
	}
	sort.SliceStable(kept, func(i, j int) bool { return rank[kept[i].Name] < rank[kept[j].Name] })
	seen := make(map[string]bool, len(kept))
	var paths []string
	for _, p := range kept {
		if !seen[p.Path] {
			seen[p.Path] = true
			paths = append(paths, p.Path)
		}
	}
	return paths
}
