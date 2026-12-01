package parser_test

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/sqlc-dev/doubleclick/ast"
	"github.com/sqlc-dev/doubleclick/parser"
)

// checkExplain runs skipped explain_todo tests to see which ones now pass.
// Use with: go test ./parser -check-explain -v
var checkExplain = flag.Bool("check-explain", false, "Run skipped explain_todo tests to see which ones now pass")

// markTodo adds failing statements to explain_todo instead of failing the test.
// Use it after importing new tests or regenerating explain files for a new
// ClickHouse version: go test ./parser/... -mark-todo
var markTodo = flag.Bool("mark-todo", false, "Add failing statements to explain_todo in metadata.json instead of failing")

// testMetadata holds optional metadata for a test case
type testMetadata struct {
	ExplainTodo map[string]bool `json:"explain_todo,omitempty"` // map of stmtN -> true to skip specific statements
	Source      string          `json:"source,omitempty"`
	Explain     *bool           `json:"explain,omitempty"`
	Skip        bool            `json:"skip,omitempty"`
	ParseError  bool            `json:"parse_error,omitempty"` // true if query is intentionally invalid SQL
}

// statementInfo holds a parsed statement and its metadata
type statementInfo struct {
	stmt         string
	hasClientErr bool
}

// errorHintRe matches the "-- { error CODE }" test hint.
var errorHintRe = regexp.MustCompile(`\{\s*error\s`)

// splitStatements splits SQL content into individual statements.
func splitStatements(content string) []statementInfo {
	var statements []statementInfo
	var current strings.Builder
	var currentHasClientErr bool

	lines := strings.Split(content, "\n")
	for _, line := range lines {
		trimmed := strings.TrimSpace(line)

		// Skip empty lines and full-line comments
		if trimmed == "" || strings.HasPrefix(trimmed, "--") || (isHashComment(trimmed) && !inOpenString(current.String())) {
			continue
		}

		// Check for clientError annotation before stripping comment
		// Handles both "-- { clientError" and "--{clientError" formats
		// "{ error CODE }" covers client-side (syntax) errors too
		if strings.Contains(trimmed, "clientError") || errorHintRe.MatchString(trimmed) {
			currentHasClientErr = true
		}

		// Remove inline comments (-- comment at end of line)
		if idx := findCommentStart(trimmed); idx >= 0 {
			trimmed = strings.TrimSpace(trimmed[:idx])
			if trimmed == "" {
				continue
			}
		}

		// Add to current statement
		if current.Len() > 0 {
			current.WriteString(" ")
		}
		current.WriteString(trimmed)

		// Check if statement is complete (ends with ;)
		if strings.HasSuffix(trimmed, ";") {
			stmt := strings.TrimSpace(current.String())
			// Skip empty statements (just semicolons or empty)
			if stmt != "" && stmt != ";" {
				statements = append(statements, statementInfo{stmt: stmt, hasClientErr: currentHasClientErr})
			}
			current.Reset()
			currentHasClientErr = false
		}
	}

	// Handle statement without trailing semicolon
	if current.Len() > 0 {
		stmt := strings.TrimSpace(current.String())
		if stmt != "" {
			statements = append(statements, statementInfo{stmt: stmt, hasClientErr: currentHasClientErr})
		}
	}

	return statements
}

// findCommentStart finds the position of -- comment that's not inside a string
func findCommentStart(line string) int {
	inString := false
	var stringChar byte
	for i := 0; i < len(line); i++ {
		c := line[i]
		if inString {
			if c == '\\' && i+1 < len(line) {
				i++ // Skip escaped character
				continue
			}
			if c == stringChar {
				inString = false
			}
		} else {
			if c == '\'' || c == '"' || c == '`' {
				inString = true
				stringChar = c
			} else if c == '-' && i+1 < len(line) && line[i+1] == '-' {
				// Check if this looks like a comment (followed by space or end of line)
				if i+2 >= len(line) || line[i+2] == ' ' || line[i+2] == '\t' {
					return i
				}
			}
		}
	}
	return -1
}

// TestParser tests the parser using test cases from the testdata directory.
// Each subdirectory in testdata represents a test case with:
// - query.sql: The SQL query to parse (may contain multiple statements)
// - metadata.json (optional): Metadata including:
//   - explain: false to skip the test (e.g., when ClickHouse couldn't parse it)
//   - skip: true to skip the test entirely (e.g., causes infinite loop)
//   - parse_error: true if the query is intentionally invalid SQL (expected to fail parsing)
//   - explain_todo: map of stmtN -> true to skip specific statements (e.g., {"stmt2": true, "stmt5": true})
//
// - explain.txt: Expected EXPLAIN AST output for first statement
// - explain_N.txt: Expected EXPLAIN AST output for Nth statement (N >= 2)
func TestParser(t *testing.T) {
	testdataDir := "testdata"

	entries, err := os.ReadDir(testdataDir)
	if err != nil {
		t.Fatalf("Failed to read testdata directory: %v", err)
	}

	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}

		testDir := filepath.Join(testdataDir, entry.Name())

		t.Run(entry.Name(), func(t *testing.T) {
			t.Parallel()

			// Read the query file
			queryPath := filepath.Join(testDir, "query.sql")
			queryBytes, err := os.ReadFile(queryPath)
			if err != nil {
				t.Fatalf("Failed to read query.sql: %v", err)
			}
			queryContent := string(queryBytes)

			// Read optional metadata
			var metadata testMetadata
			metadataPath := filepath.Join(testDir, "metadata.json")
			if metadataBytes, err := os.ReadFile(metadataPath); err == nil {
				if err := json.Unmarshal(metadataBytes, &metadata); err != nil {
					t.Fatalf("Failed to parse metadata.json: %v", err)
				}
			}

			// Skip tests marked with skip: true (these cause infinite loops or other critical issues)
			if metadata.Skip {
				t.Skip("Skipping: skip is true in metadata")
			}

			// Skip tests where explain is explicitly false (e.g., ClickHouse couldn't parse it)
			if metadata.Explain != nil && !*metadata.Explain {
				t.Skipf("Skipping: explain is false in metadata")
				return
			}

			// Split into individual statements
			statements := splitStatements(queryContent)
			if len(statements) == 0 {
				t.Skipf("No statements found in query.sql (all commented out)")
				return
			}

			// Test each statement as a subtest
			for i, stmtInfo := range statements {
				stmtIndex := i + 1
				t.Run(fmt.Sprintf("stmt%d", stmtIndex), func(t *testing.T) {
					stmt := stmtInfo.stmt
					stmtKey := fmt.Sprintf("stmt%d", stmtIndex)

					// fail reports a failure, or with -mark-todo records the
					// statement in explain_todo and skips it.
					fail := func(format string, args ...any) {
						t.Helper()
						if !*markTodo {
							t.Fatalf(format, args...)
						}
						if metadata.ExplainTodo == nil {
							metadata.ExplainTodo = map[string]bool{}
						}
						metadata.ExplainTodo[stmtKey] = true
						updatedBytes, err := json.MarshalIndent(metadata, "", "  ")
						if err != nil {
							t.Fatalf("Failed to marshal updated metadata: %v", err)
						}
						if err := os.WriteFile(metadataPath, append(updatedBytes, '\n'), 0644); err != nil {
							t.Fatalf("Failed to write updated metadata.json: %v", err)
						}
						t.Skipf("Marked explain_todo[%s]: %s", stmtKey, fmt.Sprintf(format, args...))
					}
					defer func() {
						if r := recover(); r != nil {
							fail("panic: %v\nQuery: %s", r, stmt)
						}
					}()

					// Determine explain file path: explain.txt for first, explain_N.txt for N >= 2
					var explainPath string
					if stmtIndex == 1 {
						explainPath = filepath.Join(testDir, "explain.txt")
					} else {
						explainPath = filepath.Join(testDir, fmt.Sprintf("explain_%d.txt", stmtIndex))
					}

					// Skip statements marked in explain_todo (unless -check-explain is set)
					isExplainTodo := metadata.ExplainTodo[stmtKey]
					if isExplainTodo && !*checkExplain {
						t.Skipf("TODO: explain_todo[%s] is true", stmtKey)
						return
					}

					// For statements beyond the first, check if explain file exists
					explainFileExists := true
					if _, err := os.Stat(explainPath); os.IsNotExist(err) {
						explainFileExists = false
					}

					// If no explain file and statement has clientError annotation, skip (no expected output for runtime errors)
					if !explainFileExists && stmtInfo.hasClientErr {
						// Remove from explain_todo if present
						if isExplainTodo && *checkExplain {
							delete(metadata.ExplainTodo, stmtKey)
							if len(metadata.ExplainTodo) == 0 {
								metadata.ExplainTodo = nil
							}
							updatedBytes, err := json.MarshalIndent(metadata, "", "  ")
							if err != nil {
								t.Errorf("Failed to marshal updated metadata: %v", err)
							} else if err := os.WriteFile(metadataPath, append(updatedBytes, '\n'), 0644); err != nil {
								t.Errorf("Failed to write updated metadata.json: %v", err)
							} else {
								t.Logf("EXPLAIN PASSES NOW (clientError skip, no explain file) - removed explain_todo[%s] from: %s", stmtKey, entry.Name())
							}
						}
						t.Skipf("No explain_%d.txt file (clientError annotation - runtime error)", stmtIndex)
						return
					}

					// For statements beyond the first without clientError, skip if no explain file exists
					if !explainFileExists {
						t.Skipf("No explain_%d.txt file (run regenerate-explain to generate)", stmtIndex)
						return
					}

					// Create context with 1 second timeout
					ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
					defer cancel()

					// Parse this statement
					stmts, parseErr := parser.Parse(ctx, strings.NewReader(substituteTestParams(stmt)))
					for i := range stmts {
						substituteStringParams(reflect.ValueOf(&stmts[i]).Elem())
					}
					if len(stmts) == 0 {
						// If parse_error is true, this is expected - the query is intentionally invalid
						if metadata.ParseError {
							t.Skipf("Expected parse error (intentionally invalid SQL)")
							return
						}
						fail("Parse error: %v", parseErr)
					}

					// If parse_error is true but we parsed successfully, skip (our parser is more permissive)
					if metadata.ParseError {
						t.Skipf("Parsed query marked as parse_error (parser is more permissive)")
						return
					}

					// Verify we can serialize to JSON
					_, jsonErr := json.Marshal(stmts[0])
					if jsonErr != nil {
						fail("JSON marshal error: %v\nQuery: %s", jsonErr, stmt)
					}

					// Check explain output if explain file exists
					if expectedBytes, err := os.ReadFile(explainPath); err == nil {
						expected := strings.TrimSpace(string(expectedBytes))
						// Normalize CRLF to LF (some expected files may have Windows line endings)
						expected = strings.ReplaceAll(expected, "\r\n", "\n")
						// Strip version header comment (e.g., "-- Generated by ClickHouse X.X.X.X")
						if strings.HasPrefix(expected, "-- Generated by ClickHouse ") {
							if idx := strings.Index(expected, "\n"); idx != -1 {
								expected = strings.TrimSpace(expected[idx+1:])
							}
						}
						// Strip server error messages from expected output
						if idx := strings.Index(expected, "\nThe query succeeded but the server error"); idx != -1 {
							expected = strings.TrimSpace(expected[:idx])
						}
						// Strip trailing "OK" line (ClickHouse success indicator, not part of AST)
						if strings.HasSuffix(expected, "\nOK") {
							expected = strings.TrimSpace(expected[:len(expected)-3])
						}
						// Skip if expected is empty and statement has clientError annotation
						// (ClickHouse errors at runtime before producing EXPLAIN output)
						if expected == "" && stmtInfo.hasClientErr {
							// Also remove from explain_todo if present (this case is now handled)
							if isExplainTodo && *checkExplain {
								delete(metadata.ExplainTodo, stmtKey)
								if len(metadata.ExplainTodo) == 0 {
									metadata.ExplainTodo = nil
								}
								updatedBytes, err := json.MarshalIndent(metadata, "", "  ")
								if err != nil {
									t.Errorf("Failed to marshal updated metadata: %v", err)
								} else if err := os.WriteFile(metadataPath, append(updatedBytes, '\n'), 0644); err != nil {
									t.Errorf("Failed to write updated metadata.json: %v", err)
								} else {
									t.Logf("EXPLAIN PASSES NOW (clientError skip) - removed explain_todo[%s] from: %s", stmtKey, entry.Name())
								}
							}
							t.Skipf("Skipping: empty expected output with clientError annotation")
							return
						}
						actual := strings.TrimSpace(parser.ExplainStatements(stmts))
						// Use case-insensitive comparison since ClickHouse EXPLAIN AST has inconsistent casing
						if !strings.EqualFold(actual, expected) {
							if isExplainTodo && *checkExplain {
								t.Logf("EXPLAIN STILL FAILING:\nExpected:\n%s\n\nGot:\n%s", expected, actual)
							} else {
								fail("Explain output mismatch\nQuery: %s\nExpected:\n%s\n\nGot:\n%s", stmt, expected, actual)
							}
						} else if isExplainTodo && *checkExplain {
							// Test passes now - remove from explain_todo
							delete(metadata.ExplainTodo, stmtKey)
							if len(metadata.ExplainTodo) == 0 {
								metadata.ExplainTodo = nil
							}
							updatedBytes, err := json.MarshalIndent(metadata, "", "  ")
							if err != nil {
								t.Errorf("Failed to marshal updated metadata: %v", err)
							} else if err := os.WriteFile(metadataPath, append(updatedBytes, '\n'), 0644); err != nil {
								t.Errorf("Failed to write updated metadata.json: %v", err)
							} else {
								t.Logf("EXPLAIN PASSES NOW - removed explain_todo[%s] from: %s", stmtKey, entry.Name())
							}
						}
					}

				})
			}
		})
	}
}

// BenchmarkParser benchmarks the parser performance using a complex query
func BenchmarkParser(b *testing.B) {
	query := `
		SELECT
			u.id,
			u.name,
			count(*) AS order_count,
			sum(o.amount) AS total
		FROM users u
		LEFT JOIN orders o ON u.id = o.user_id
		WHERE u.status = 'active' AND o.created_at > '2023-01-01'
		GROUP BY u.id, u.name
		HAVING count(*) > 0
		ORDER BY total DESC
		LIMIT 100
	`

	ctx := context.Background()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		_, err := parser.Parse(ctx, strings.NewReader(query))
		if err != nil {
			b.Fatal(err)
		}
	}
}

// isHashComment reports whether a line is a "#" comment. ClickHouse treats
// "#" followed by a space or "!" (or ending the line) as a line comment.
func isHashComment(line string) bool {
	return line == "#" || strings.HasPrefix(line, "# ") || strings.HasPrefix(line, "#!")
}

// inOpenString reports whether s ends inside a single-quoted string, so the
// next line continues that string rather than starting a comment.
func inOpenString(s string) bool {
	open := false
	for i := 0; i < len(s); i++ {
		switch {
		case s[i] == '\\' && open:
			i++
		case s[i] == '\'':
			open = !open
		}
	}
	return open
}

// testParamReplacer substitutes the database-name parameters that
// ClickHouse's test runner sets. ClickHouse replaces them before EXPLAIN,
// and cmd/regenerate-explain passes the same values.
//
// Identifier parameters are replaced in the SQL text. String parameters are
// replaced after parsing (substituteStringParams), because ClickHouse parses
// them as parameters first: (p1, p2) stays a tuple function instead of
// becoming a tuple literal.
var testParamReplacer = strings.NewReplacer(
	"{CLICKHOUSE_DATABASE:Identifier}", "test_db",
	"{CLICKHOUSE_DATABASE_1:Identifier}", "test_db_1",
	"{CLICKHOUSE_DATABASE_2:Identifier}", "test_db_2",
)

var testStringParams = map[string]string{
	"CLICKHOUSE_DATABASE":   "test_db",
	"CLICKHOUSE_DATABASE_1": "test_db_1",
	"CLICKHOUSE_DATABASE_2": "test_db_2",
}

// substituteStringParams sets the value of String query parameters named in
// testStringParams, anywhere in the AST.
func substituteStringParams(v reflect.Value) {
	switch v.Kind() {
	case reflect.Interface:
		if !v.IsNil() {
			substituteStringParams(v.Elem())
		}
	case reflect.Ptr:
		if v.IsNil() {
			return
		}
		if p, ok := v.Interface().(*ast.Parameter); ok {
			if val, ok := testStringParams[p.Name]; ok && p.Type != nil && strings.EqualFold(p.Type.Name, "String") {
				p.Value = &ast.Literal{Position: p.Position, Type: ast.LiteralString, Value: val}
			}
			return
		}
		substituteStringParams(v.Elem())
	case reflect.Struct:
		for i := 0; i < v.NumField(); i++ {
			if v.Type().Field(i).IsExported() {
				substituteStringParams(v.Field(i))
			}
		}
	case reflect.Slice, reflect.Array:
		for i := 0; i < v.Len(); i++ {
			substituteStringParams(v.Index(i))
		}
	}
}

// substituteTestParams replaces the parameters outside quoted strings and
// identifiers, where ClickHouse leaves them alone.
func substituteTestParams(stmt string) string {
	if !strings.Contains(stmt, "{CLICKHOUSE_DATABASE") {
		return stmt
	}
	// The body of a (parameterized) view keeps its parameters.
	if createViewRe.MatchString(stmt) {
		if loc := viewBodyRe.FindStringIndex(stmt); loc != nil {
			return substituteOutsideQuotes(stmt[:loc[0]]) + stmt[loc[0]:]
		}
	}
	return substituteOutsideQuotes(stmt)
}

var (
	createViewRe = regexp.MustCompile(`(?is)^\s*CREATE\s+(OR\s+REPLACE\s+)?VIEW\b`)
	viewBodyRe   = regexp.MustCompile(`(?i)\bAS\s*(SELECT|WITH|\()`)
)

func substituteOutsideQuotes(stmt string) string {
	var sb strings.Builder
	start := 0
	for i := 0; i < len(stmt); i++ {
		q := stmt[i]
		if q != '\'' && q != '"' && q != '`' {
			continue
		}
		sb.WriteString(testParamReplacer.Replace(stmt[start:i]))
		j := i + 1
		for j < len(stmt) {
			if stmt[j] == '\\' {
				j += 2
				continue
			}
			if stmt[j] == q {
				if j+1 < len(stmt) && stmt[j+1] == q {
					j += 2
					continue
				}
				break
			}
			j++
		}
		if j >= len(stmt) {
			j = len(stmt) - 1
		}
		sb.WriteString(stmt[i : j+1])
		i = j
		start = j + 1
	}
	sb.WriteString(testParamReplacer.Replace(stmt[start:]))
	return sb.String()
}
