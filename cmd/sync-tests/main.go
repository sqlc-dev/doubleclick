// Command sync-tests copies ClickHouse's stateless SQL tests into
// parser/testdata.
//
// Usage:
//
//	go run ./cmd/sync-tests -src ~/ClickHouse/tests/queries/0_stateless
//
// For every <name>.sql in the source directory it writes
// parser/testdata/<name>/query.sql. New tests get an empty metadata.json.
// Existing tests whose query changed have their explain files removed and
// their explain_todo cleared, since statement numbers may have shifted. Tests that no longer exist upstream are
// left alone.
//
// Afterwards, regenerate the explain files and record the statements that
// don't pass yet:
//
//	go run ./cmd/regenerate-explain
//	go test ./parser/... -mark-todo
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

func main() {
	src := flag.String("src", "", "path to ClickHouse's tests/queries/0_stateless directory")
	dst := flag.String("dst", "parser/testdata", "testdata directory to update")
	newOnly := flag.Bool("new-only", false, "only add tests that don't exist yet")
	flag.Parse()

	if *src == "" {
		fmt.Fprintln(os.Stderr, "-src is required")
		os.Exit(2)
	}

	files, err := filepath.Glob(filepath.Join(*src, "*.sql"))
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	sort.Strings(files)

	var added, updated, unchanged int
	for _, f := range files {
		name := strings.TrimSuffix(filepath.Base(f), ".sql")
		query, err := os.ReadFile(f)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		dir := filepath.Join(*dst, name)
		queryPath := filepath.Join(dir, "query.sql")
		existing, err := os.ReadFile(queryPath)
		switch {
		case os.IsNotExist(err):
			if err := os.MkdirAll(dir, 0o755); err != nil {
				fmt.Fprintln(os.Stderr, err)
				os.Exit(1)
			}
			if err := os.WriteFile(queryPath, query, 0o644); err != nil {
				fmt.Fprintln(os.Stderr, err)
				os.Exit(1)
			}
			if err := os.WriteFile(filepath.Join(dir, "metadata.json"), []byte("{}\n"), 0o644); err != nil {
				fmt.Fprintln(os.Stderr, err)
				os.Exit(1)
			}
			added++
		case err != nil:
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		case bytes.Equal(existing, query) || *newOnly:
			unchanged++
		default:
			if err := os.WriteFile(queryPath, query, 0o644); err != nil {
				fmt.Fprintln(os.Stderr, err)
				os.Exit(1)
			}
			if err := removeExplainFiles(dir); err != nil {
				fmt.Fprintf(os.Stderr, "%s: %v\n", name, err)
				os.Exit(1)
			}
			if err := clearExplainTodo(filepath.Join(dir, "metadata.json")); err != nil {
				fmt.Fprintf(os.Stderr, "%s: %v\n", name, err)
				os.Exit(1)
			}
			updated++
		}
	}
	fmt.Printf("added %d, updated %d, unchanged %d\n", added, updated, unchanged)
}

// clearExplainTodo removes explain_todo from a metadata.json file, keeping
// every other key.
func clearExplainTodo(path string) error {
	data, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return os.WriteFile(path, []byte("{}\n"), 0o644)
	}
	if err != nil {
		return err
	}
	var m map[string]json.RawMessage
	if err := json.Unmarshal(data, &m); err != nil {
		return err
	}
	if _, ok := m["explain_todo"]; !ok {
		return nil
	}
	delete(m, "explain_todo")
	out, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(out, '\n'), 0o644)
}

// removeExplainFiles deletes the explain*.txt files in a test directory.
func removeExplainFiles(dir string) error {
	files, err := filepath.Glob(filepath.Join(dir, "explain*.txt"))
	if err != nil {
		return err
	}
	for _, f := range files {
		if err := os.Remove(f); err != nil {
			return err
		}
	}
	return nil
}
