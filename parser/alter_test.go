package parser_test

import (
	"context"
	"strings"
	"testing"

	"github.com/sqlc-dev/doubleclick/ast"
	"github.com/sqlc-dev/doubleclick/parser"
)

// TestAlterAddIfNotExists checks that IF NOT EXISTS is recorded on ALTER ... ADD
// commands (https://github.com/sqlc-dev/doubleclick/issues/123). EXPLAIN AST
// output does not include the flag, so the golden files can't cover it.
func TestAlterAddIfNotExists(t *testing.T) {
	tests := []struct {
		sql  string
		want bool
	}{
		{"ALTER TABLE events ADD INDEX IF NOT EXISTS idx_name name TYPE bloom_filter(0.01) GRANULARITY 1", true},
		{"ALTER TABLE events ADD INDEX idx_name name TYPE bloom_filter(0.01) GRANULARITY 1", false},
		{"ALTER TABLE events ADD PROJECTION IF NOT EXISTS by_name (SELECT * ORDER BY name)", true},
		{"ALTER TABLE events ADD PROJECTION by_name (SELECT * ORDER BY name)", false},
		{"ALTER TABLE events ADD CONSTRAINT IF NOT EXISTS positive CHECK value > 0", true},
		{"ALTER TABLE events ADD CONSTRAINT positive CHECK value > 0", false},
		{"ALTER TABLE events ADD COLUMN IF NOT EXISTS c UInt8", true},
		{"ALTER TABLE events ADD STATISTICS IF NOT EXISTS c TYPE tdigest", true},
	}
	for _, tt := range tests {
		t.Run(tt.sql, func(t *testing.T) {
			stmts, err := parser.Parse(context.Background(), strings.NewReader(tt.sql))
			if err != nil {
				t.Fatalf("parse error: %v", err)
			}
			alter, ok := stmts[0].(*ast.AlterQuery)
			if !ok {
				t.Fatalf("got %T, want *ast.AlterQuery", stmts[0])
			}
			if len(alter.Commands) != 1 {
				t.Fatalf("got %d commands, want 1", len(alter.Commands))
			}
			if got := alter.Commands[0].IfNotExists; got != tt.want {
				t.Errorf("IfNotExists = %v, want %v", got, tt.want)
			}
		})
	}
}
