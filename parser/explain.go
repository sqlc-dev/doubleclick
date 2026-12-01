package parser

import (
	"strings"

	"github.com/sqlc-dev/doubleclick/ast"
	"github.com/sqlc-dev/doubleclick/internal/explain"
)

// Explain returns the EXPLAIN AST output for a statement, matching ClickHouse's format.
func Explain(stmt ast.Statement) string {
	return explain.Explain(stmt)
}

// ExplainStatements returns the EXPLAIN AST output for multiple statements.
// This handles the special ClickHouse behavior where INSERT VALUES followed by SELECT
// on the same line outputs the INSERT AST and then executes the SELECT, printing its result.
func ExplainStatements(stmts []ast.Statement) string {
	return explain.ExplainStatements(stmts)
}

func init() {
	explain.FragmentParser = parseConstructionFragment
	explain.OrderByParser = func(text string) []*ast.OrderByElement {
		return New(strings.NewReader(text)).parseOrderByList()
	}
}

// parseConstructionFragment parses the text of a query-construction setting
// (select, filter or order) for the EXPLAIN printer.
func parseConstructionFragment(kind, text string) []ast.Expression {
	p := New(strings.NewReader(text))
	switch kind {
	case "select":
		return p.parseExpressionList()
	case "filter":
		if e := p.parseExpression(LOWEST); e != nil {
			return []ast.Expression{e}
		}
	}
	return nil
}
