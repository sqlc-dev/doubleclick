package explain

import (
	"fmt"
	"math"
	"strings"

	"github.com/sqlc-dev/doubleclick/ast"
)

func explainInsertQuery(sb *strings.Builder, n *ast.InsertQuery, indent string, depth int) {
	// Count children
	children := 0
	if n.Infile != "" {
		children++
	}
	if n.Compression != "" {
		children++
	}
	if n.Function != nil {
		children++
	} else if n.Table != "" {
		children++ // Table identifier
		if n.Database != "" {
			children++ // Database identifier (separate from table)
		}
	}
	if len(n.ColumnExpressions) > 0 || len(n.Columns) > 0 || n.AllColumns {
		children++ // Column list
	}
	if n.Select != nil {
		children++
	}
	if n.HasSettings {
		children++
	}
	if n.PartitionBy != nil {
		children++
	}
	// Note: InsertQuery uses 3 spaces after name in ClickHouse explain
	fmt.Fprintf(sb, "%sInsertQuery   (children %d)\n", indent, children)

	// FROM INFILE path comes first
	if n.Infile != "" {
		fmt.Fprintf(sb, "%s Literal \\'%s\\'\n", indent, n.Infile)
	}
	// COMPRESSION value comes next
	if n.Compression != "" {
		fmt.Fprintf(sb, "%s Literal \\'%s\\'\n", indent, n.Compression)
	}

	if n.Function != nil {
		Node(sb, n.Function, depth+1)
	} else if n.Table != "" {
		if n.Database != "" {
			// Database-qualified: output separate identifiers
			fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.Database)
			fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.Table)
		} else {
			fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.Table)
		}
	}

	// PARTITION BY clause (output after Function/Table)
	if n.PartitionBy != nil {
		if ident, ok := n.PartitionBy.(*ast.Identifier); ok {
			fmt.Fprintf(sb, "%s Identifier %s\n", indent, ident.Name())
		} else {
			Node(sb, n.PartitionBy, depth+1)
		}
	}

	// Column list
	if len(n.ColumnExpressions) > 0 {
		fmt.Fprintf(sb, "%s ExpressionList (children %d)\n", indent, len(n.ColumnExpressions))
		for _, expr := range n.ColumnExpressions {
			Node(sb, expr, depth+2)
		}
	} else if n.AllColumns {
		fmt.Fprintf(sb, "%s ExpressionList (children 1)\n", indent)
		fmt.Fprintf(sb, "%s  Asterisk\n", indent)
	} else if len(n.Columns) > 0 {
		fmt.Fprintf(sb, "%s ExpressionList (children %d)\n", indent, len(n.Columns))
		for _, col := range n.Columns {
			fmt.Fprintf(sb, "%s  Identifier %s\n", indent, escapeIdentifierPart(col.Parts[len(col.Parts)-1]))
		}
	}

	if n.Select != nil {
		// For INSERT with SELECT, temporarily clear Format from the SELECT
		// (FORMAT in INSERT belongs to INSERT, not SELECT, and shouldn't be output in EXPLAIN)
		if swu, ok := n.Select.(*ast.SelectWithUnionQuery); ok {
			for _, sel := range swu.Selects {
				if sq, ok := sel.(*ast.SelectQuery); ok && sq.Format != nil {
					savedFormat := sq.Format
					sq.Format = nil
					defer func() { sq.Format = savedFormat }()
				}
			}
		}
		// If this INSERT has an inherited WITH clause (from WITH ... INSERT syntax),
		// use the special explain function that outputs WITH at the end of each SelectQuery
		if len(n.With) > 0 {
			ExplainSelectWithInheritedWith(sb, n.Select, n.With, depth+1)
		} else {
			Node(sb, n.Select, depth+1)
		}
	}

	if n.HasSettings {
		fmt.Fprintf(sb, "%s Set\n", indent)
	}
}

func explainCreateQuery(sb *strings.Builder, n *ast.CreateQuery, indent string, depth int) {
	if n != nil && n.Attach {
		// ATTACH prints exactly like CREATE under a different name
		var tmp strings.Builder
		n.Attach = false
		explainCreateQuery(&tmp, n, indent, depth)
		n.Attach = true
		out := tmp.String()
		prefix := indent + "CreateQuery"
		if strings.HasPrefix(out, prefix) {
			out = indent + "AttachQuery" + out[len(prefix):]
		}
		sb.WriteString(out)
		return
	}
	// A table engine's SETTINGS clause drops query-level settings.
	// Without an ENGINE the default engine (a MergeTree) applies. A storage
	// clause left with no settings still prints an empty Storage definition.
	storageSettingsDropped := false
	if n.Table != "" && len(n.Settings) > 0 && (n.Comment == "" || n.SettingsBeforeComment) && (n.Engine == nil || engineDropsQuerySettings(n.Engine.Name)) {
		var kept []*ast.SettingExpr
		for _, st := range n.Settings {
			if !querySettingNames[st.Name] || (n.Engine != nil && engineKeepsSetting(n.Engine.Name, st.Name)) {
				kept = append(kept, st)
			}
		}
		if len(kept) != len(n.Settings) {
			cp := *n
			cp.Settings = kept
			n = &cp
			storageSettingsDropped = len(kept) == 0
		}
	}
	// A view definition keeps its query-construction settings as written.
	if n.View != "" || n.Materialized || n.WindowView {
		constructionDisabled++
		defer func() { constructionDisabled-- }()
	}
	if n == nil {
		fmt.Fprintf(sb, "%s*ast.CreateQuery\n", indent)
		return
	}
	// Handle special CREATE types
	if n.CreateFunction && n.Wasm != nil {
		explainCreateWasmFunction(sb, n, indent, depth)
		return
	}
	if n.CreateFunction {
		children := 2 // identifier + lambda
		fmt.Fprintf(sb, "%sCreateSQLFunctionQuery %s (children %d)\n", indent, n.FunctionName, children)
		fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.FunctionName)
		if n.FunctionBody != nil {
			Node(sb, n.FunctionBody, depth+1)
		}
		return
	}
	if n.CreateUser || n.AlterUser {
		explainCreateUser(sb, n, indent)
		return
	}
	if n.CreateDictionary {
		// Dictionary: count children = database identifier (if any) + table identifier + attributes (if any) + definition (if any) + comment (if any)
		children := 1 // table identifier
		hasDatabase := n.Database != ""
		if hasDatabase {
			children++ // database identifier
		}
		if len(n.DictionaryAttrs) > 0 {
			children++
		}
		if n.DictionaryDef != nil {
			children++
		}
		if n.Comment != "" {
			children++
		}
		// Format: "CreateQuery [database] [table] (children N)"
		if hasDatabase {
			fmt.Fprintf(sb, "%sCreateQuery %s %s (children %d)\n", indent, n.Database, n.Table, children)
			fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.Database)
		} else {
			fmt.Fprintf(sb, "%sCreateQuery %s (children %d)\n", indent, n.Table, children)
		}
		fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.Table)
		// Dictionary attributes
		if len(n.DictionaryAttrs) > 0 {
			fmt.Fprintf(sb, "%s ExpressionList (children %d)\n", indent, len(n.DictionaryAttrs))
			for _, attr := range n.DictionaryAttrs {
				explainDictionaryAttributeDeclaration(sb, attr, indent+"  ", depth+2)
			}
		}
		// Dictionary definition
		if n.DictionaryDef != nil {
			explainDictionaryDefinition(sb, n.DictionaryDef, indent+" ", depth+1)
		}
		// Dictionary COMMENT
		if n.Comment != "" {
			fmt.Fprintf(sb, "%s Literal \\'%s\\'\n", indent, n.Comment)
		}
		return
	}

	n = moveInlinePrimaryKeyToStorage(n)
	name := n.Table
	if n.View != "" {
		name = n.View
	}
	if n.CreateDatabase {
		name = n.Database
	}
	// Check for database-qualified table/view name
	hasDatabase := n.Database != "" && !n.CreateDatabase && (n.Table != "" || n.View != "")
	// Check for column-level PRIMARY KEY modifiers (e.g., "a String PRIMARY KEY")
	hasColumnPrimaryKey := false
	for _, col := range n.Columns {
		if col.PrimaryKey {
			hasColumnPrimaryKey = true
			break
		}
	}
	// Count children: name + columns + engine/storage
	children := 1 // name identifier
	if hasDatabase {
		children++ // additional identifier for database
	}
	if len(n.Columns) > 0 || len(n.Indexes) > 0 || len(n.Projections) > 0 || len(n.Constraints) > 0 {
		children++
	}
	// When SETTINGS comes after COMMENT (not before), Settings goes outside Storage definition
	// SettingsBeforeComment=true means SETTINGS came first, so it stays in Storage
	settingsInStorage := len(n.Settings) > 0 && (n.Comment == "" || n.SettingsBeforeComment)
	// For WINDOW VIEW with INNER ENGINE, ORDER BY goes inside ViewTargets, not in regular Storage definition
	orderByInRegularStorage := len(n.OrderBy) > 0 && !(n.WindowView && n.InnerEngine != nil)
	hasStorageChild := storageSettingsDropped || n.Engine != nil || orderByInRegularStorage || len(n.PrimaryKey) > 0 || len(n.UniqueKey) > 0 || n.PartitionBy != nil || n.SampleBy != nil || n.TTL != nil || settingsInStorage || len(n.ColumnsPrimaryKey) > 0 || hasColumnPrimaryKey
	if hasStorageChild {
		children++
	}
	// When SETTINGS comes after COMMENT, Settings is a separate child of CreateQuery
	if n.Comment != "" && len(n.Settings) > 0 && !n.SettingsBeforeComment {
		children++
	}
	// QuerySettings (second SETTINGS clause) is a separate child of CreateQuery
	if len(n.QuerySettings) > 0 {
		children++
	}
	// Count REFRESH strategy as a child
	if n.HasRefresh {
		children++ // Refresh strategy definition
	}
	if n.SQLSecurity && n.AsSelect != nil {
		children++ // View SQL Security
	}
	if n.TableSQLSecurity {
		children++
	}
	if len(n.TimeSeriesTargets) > 0 {
		children++ // ViewTargets
	}
	// For materialized views with TO clause but no storage, count ViewTargets as a child
	if n.Materialized && n.To != "" && !hasStorageChild {
		children++ // ViewTargets
	}
	// For window views with INNER ENGINE, count ViewTargets as a child
	if n.WindowView && n.InnerEngine != nil {
		children++ // ViewTargets with Storage definition
	}
	if n.AsSelect != nil {
		children++
	}
	if n.AsTableFunction != nil {
		children++
	}
	// Count Format as a child if present
	hasFormat := n.Format != ""
	if hasFormat {
		children++
	}
	// Count Comment as a child if present
	if n.Comment != "" {
		children++
	}
	// ClickHouse adds an extra space before (children N) for CREATE DATABASE
	if n.CreateDatabase {
		fmt.Fprintf(sb, "%sCreateQuery %s  (children %d)\n", indent, EscapeIdentifier(name), children)
		fmt.Fprintf(sb, "%s Identifier %s\n", indent, EscapeIdentifier(name))
	} else if hasDatabase {
		// Database-qualified: CreateQuery db table (children N)
		fmt.Fprintf(sb, "%sCreateQuery %s %s (children %d)\n", indent, EscapeIdentifier(n.Database), EscapeIdentifier(name), children)
		fmt.Fprintf(sb, "%s Identifier %s\n", indent, EscapeIdentifier(n.Database))
		fmt.Fprintf(sb, "%s Identifier %s\n", indent, EscapeIdentifier(name))
	} else {
		fmt.Fprintf(sb, "%sCreateQuery %s (children %d)\n", indent, EscapeIdentifier(name), children)
		fmt.Fprintf(sb, "%s Identifier %s\n", indent, EscapeIdentifier(name))
	}
	if viewColumnAliases(n) {
		// CREATE VIEW v (x, y) AS ...: a list of column names
		fmt.Fprintf(sb, "%s ExpressionList (children %d)\n", indent, len(n.Columns))
		for _, col := range n.Columns {
			fmt.Fprintf(sb, "%s  Identifier %s\n", indent, col.Name)
		}
	} else if len(n.Columns) > 0 || len(n.Indexes) > 0 || len(n.Projections) > 0 || len(n.Constraints) > 0 {
		childrenCount := 0
		if len(n.Columns) > 0 {
			childrenCount++
		}
		if len(n.Indexes) > 0 {
			childrenCount++
		}
		if len(n.Projections) > 0 {
			childrenCount++
		}
		if len(n.Constraints) > 0 {
			childrenCount++
		}
		// Check for PRIMARY KEY constraints in column declarations
		var primaryKeyColumns []string
		for _, col := range n.Columns {
			if col.PrimaryKey {
				primaryKeyColumns = append(primaryKeyColumns, col.Name)
			}
		}
		if len(primaryKeyColumns) > 0 {
			childrenCount++ // Add for Function tuple containing PRIMARY KEY columns
		}
		// Check for inline PRIMARY KEY (from column list, e.g., "n int, primary key n")
		if len(n.ColumnsPrimaryKey) > 0 || n.HasEmptyColumnsPrimaryKey {
			childrenCount++ // Add for the primary key identifier(s)
		}
		fmt.Fprintf(sb, "%s Columns definition (children %d)\n", indent, childrenCount)
		if len(n.Columns) > 0 {
			fmt.Fprintf(sb, "%s  ExpressionList (children %d)\n", indent, len(n.Columns))
			for _, col := range n.Columns {
				Column(sb, col, depth+3)
			}
		}
		if len(n.Indexes) > 0 {
			fmt.Fprintf(sb, "%s  ExpressionList (children %d)\n", indent, len(n.Indexes))
			for _, idx := range n.Indexes {
				Index(sb, idx, depth+3)
			}
		}
		// Output constraints wrapped in Constraint nodes
		if len(n.Constraints) > 0 {
			fmt.Fprintf(sb, "%s  ExpressionList (children %d)\n", indent, len(n.Constraints))
			for _, constraint := range n.Constraints {
				fmt.Fprintf(sb, "%s   Constraint (children 1)\n", indent)
				Node(sb, constraint.Expression, depth+4)
			}
		}
		if len(n.Projections) > 0 {
			fmt.Fprintf(sb, "%s  ExpressionList (children %d)\n", indent, len(n.Projections))
			for _, proj := range n.Projections {
				explainProjection(sb, proj, indent+"   ", depth+3)
			}
		}
		// Output PRIMARY KEY columns as Function tuple
		if len(primaryKeyColumns) > 0 {
			fmt.Fprintf(sb, "%s  Function tuple (children %d)\n", indent, 1)
			fmt.Fprintf(sb, "%s   ExpressionList (children %d)\n", indent, len(primaryKeyColumns))
			for _, colName := range primaryKeyColumns {
				fmt.Fprintf(sb, "%s    Identifier %s\n", indent, colName)
			}
		}
		// Output inline PRIMARY KEY (from column list)
		if len(n.ColumnsPrimaryKey) > 0 || n.HasEmptyColumnsPrimaryKey {
			if n.HasEmptyColumnsPrimaryKey {
				// Empty PRIMARY KEY ()
				fmt.Fprintf(sb, "%s  Function tuple (children 1)\n", indent)
				fmt.Fprintf(sb, "%s   ExpressionList\n", indent)
			} else if len(n.ColumnsPrimaryKey) > 1 {
				// Multiple columns: wrap in Function tuple
				fmt.Fprintf(sb, "%s  Function tuple (children 1)\n", indent)
				fmt.Fprintf(sb, "%s   ExpressionList (children %d)\n", indent, len(n.ColumnsPrimaryKey))
				for _, pk := range n.ColumnsPrimaryKey {
					Node(sb, pk, depth+4)
				}
			} else {
				// Single column: output directly
				for _, pk := range n.ColumnsPrimaryKey {
					Node(sb, pk, depth+2)
				}
			}
		}
	}
	// Output REFRESH strategy for materialized views with REFRESH clause
	if n.HasRefresh {
		explainRefreshStrategy(sb, n, indent)
	}
	// COMMENT comes before the SELECT (and the view targets) for views.
	commentDone := false
	if n.Comment != "" && n.Materialized && n.AsSelect != nil {
		fmt.Fprintf(sb, "%s Literal \\'%s\\'\n", indent, escapeStringLiteral(n.Comment))
		commentDone = true
	}
	// SQL SECURITY comes right before the SELECT
	if n.SQLSecurity && n.AsSelect != nil && n.Materialized {
		fmt.Fprintf(sb, "%s View SQL Security\n", indent)
	}
	// For materialized views, output AsSelect before storage definition
	if n.Materialized && n.AsSelect != nil {
		// Set context flag to prevent Format from being output at SelectWithUnionQuery level
		// (it will be output at CreateQuery level instead)
		if hasFormat {
			inCreateQueryContext = true
		}
		Node(sb, n.AsSelect, depth+1)
		if hasFormat {
			inCreateQueryContext = false
		}
	}
	// For WINDOW VIEW with INNER ENGINE, ORDER BY goes inside ViewTargets
	hasOrderByInStorage := len(n.OrderBy) > 0 && !(n.WindowView && n.InnerEngine != nil)
	hasStorage := storageSettingsDropped || n.Engine != nil || hasOrderByInStorage || len(n.PrimaryKey) > 0 || len(n.UniqueKey) > 0 || n.PartitionBy != nil || n.SampleBy != nil || n.TTL != nil || settingsInStorage || len(n.ColumnsPrimaryKey) > 0 || hasColumnPrimaryKey
	if hasStorage {
		storageChildren := 0
		if n.Engine != nil {
			storageChildren++
		}
		if n.PartitionBy != nil {
			storageChildren++
		}
		if len(n.OrderBy) > 0 {
			storageChildren++
		}
		if len(n.PrimaryKey) > 0 {
			storageChildren++
		}
		if len(n.UniqueKey) > 0 {
			storageChildren++
		}
		// SAMPLE BY is always shown in EXPLAIN AST when present
		if n.SampleBy != nil {
			storageChildren++
		}
		if n.TTL != nil {
			storageChildren++
		}
		if settingsInStorage {
			storageChildren++
		}
		// For materialized views, wrap storage definition in ViewTargets
		// and use extra indentation for storage children
		storageIndent := indent + " " // 1 space for regular storage (format strings add 1 more)
		storageChildDepth := depth + 2
		if n.Materialized {
			fmt.Fprintf(sb, "%s ViewTargets (children %d)\n", indent, 1)
			if storageChildren > 0 {
				fmt.Fprintf(sb, "%s  Storage definition (children %d)\n", indent, storageChildren)
			} else {
				fmt.Fprintf(sb, "%s  Storage definition\n", indent)
			}
			storageIndent = indent + "  " // 2 spaces for materialized (format strings add 1 more = 3 total)
			storageChildDepth = depth + 3
		} else {
			if storageChildren > 0 {
				fmt.Fprintf(sb, "%s Storage definition (children %d)\n", indent, storageChildren)
			} else {
				fmt.Fprintf(sb, "%s Storage definition\n", indent)
			}
		}
		if n.Engine != nil {
			// ClickHouse 26 prints ENGINE = X() the same as ENGINE = X.
			if len(n.Engine.Parameters) > 0 {
				fmt.Fprintf(sb, "%s Function %s (children 1)\n", storageIndent, n.Engine.Name)
				fmt.Fprintf(sb, "%s  ExpressionList (children %d)\n", storageIndent, len(n.Engine.Parameters))
				params := maskEngineSecrets(n.Engine.Name, n.Engine.Parameters)
				if n.CreateDatabase {
					params = maskDatabaseEngineSecrets(n.Engine.Name, n.Engine.Parameters)
				}
				for _, param := range params {
					Node(sb, param, storageChildDepth+2)
				}
			} else {
				fmt.Fprintf(sb, "%s Function %s\n", storageIndent, n.Engine.Name)
			}
		}
		if n.PartitionBy != nil {
			if ident, ok := n.PartitionBy.(*ast.Identifier); ok {
				fmt.Fprintf(sb, "%s Identifier %s\n", storageIndent, ident.Name())
			} else {
				Node(sb, n.PartitionBy, storageChildDepth)
			}
		}
		// PRIMARY KEY comes before ORDER BY in EXPLAIN output
		explainStorageKey(sb, n.PrimaryKey, storageIndent, storageChildDepth)
		// ORDER BY comes after PRIMARY KEY in EXPLAIN output
		if len(n.OrderBy) > 0 {
			if len(n.OrderBy) == 1 {
				if lit, ok := n.OrderBy[0].(*ast.Literal); ok && lit.Type == ast.LiteralTuple {
					// A DESC element wraps every element in StorageOrderByElement
					exprs, _ := lit.Value.([]ast.Expression)
					fmt.Fprintf(sb, "%s Function tuple (children %d)\n", storageIndent, 1)
					if len(exprs) > 0 {
						fmt.Fprintf(sb, "%s  ExpressionList (children %d)\n", storageIndent, len(exprs))
						for _, e := range exprs {
							if n.OrderByDesc {
								fmt.Fprintf(sb, "%s   StorageOrderByElement (children %d)\n", storageIndent, 1)
								Node(sb, e, storageChildDepth+3)
							} else {
								Node(sb, e, storageChildDepth+2)
							}
						}
					} else {
						fmt.Fprintf(sb, "%s  ExpressionList\n", storageIndent)
					}
				} else if n.OrderByDesc {
					fmt.Fprintf(sb, "%s StorageOrderByElement (children %d)\n", storageIndent, 1)
					Node(sb, n.OrderBy[0], storageChildDepth+1)
				} else if ident, ok := n.OrderBy[0].(*ast.Identifier); ok {
					fmt.Fprintf(sb, "%s Identifier %s\n", storageIndent, formatIdentifierName(ident))
				} else {
					Node(sb, n.OrderBy[0], storageChildDepth)
				}
			} else {
				// Multiple ORDER BY expressions without modifiers
				fmt.Fprintf(sb, "%s Function tuple (children %d)\n", storageIndent, 1)
				fmt.Fprintf(sb, "%s  ExpressionList (children %d)\n", storageIndent, len(n.OrderBy))
				for _, o := range n.OrderBy {
					Node(sb, o, storageChildDepth+2)
				}
			}
		}
		// UNIQUE KEY comes between ORDER BY and SAMPLE BY
		explainStorageKey(sb, n.UniqueKey, storageIndent, storageChildDepth)
		// SAMPLE BY is always shown in EXPLAIN AST when present
		if n.SampleBy != nil {
			Node(sb, n.SampleBy, storageChildDepth)
		}
		if n.TTL != nil {
			// Use Elements if available (has WHERE conditions), otherwise use legacy Expression/Expressions
			if len(n.TTL.Elements) > 0 {
				fmt.Fprintf(sb, "%s ExpressionList (children %d)\n", storageIndent, len(n.TTL.Elements))
				for _, elem := range n.TTL.Elements {
					children := 1
					if elem.Where != nil {
						children = 2
					}
					fmt.Fprintf(sb, "%s  TTLElement (children %d)\n", storageIndent, children)
					Node(sb, elem.Expr, storageChildDepth+2)
					if elem.Where != nil {
						Node(sb, elem.Where, storageChildDepth+2)
					}
				}
			} else {
				// Legacy: use Expression/Expressions
				ttlCount := 1 + len(n.TTL.Expressions)
				fmt.Fprintf(sb, "%s ExpressionList (children %d)\n", storageIndent, ttlCount)
				fmt.Fprintf(sb, "%s  TTLElement (children 1)\n", storageIndent)
				Node(sb, n.TTL.Expression, storageChildDepth+2)
				for _, expr := range n.TTL.Expressions {
					fmt.Fprintf(sb, "%s  TTLElement (children 1)\n", storageIndent)
					Node(sb, expr, storageChildDepth+2)
				}
			}
		}
		if settingsInStorage {
			fmt.Fprintf(sb, "%s Set\n", storageIndent)
		}
	} else if n.Materialized && n.To != "" {
		// For materialized views with TO clause but no storage definition,
		// output just ViewTargets without children
		fmt.Fprintf(sb, "%s ViewTargets\n", indent)
	}
	if len(n.TimeSeriesTargets) > 0 {
		explainTimeSeriesTargets(sb, n.TimeSeriesTargets, indent+" ", depth+1)
	}
	// For window views, output AsSelect before ViewTargets
	if n.WindowView && n.AsSelect != nil {
		if hasFormat {
			inCreateQueryContext = true
		}
		Node(sb, n.AsSelect, depth+1)
		if hasFormat {
			inCreateQueryContext = false
		}
	}
	// For window views with INNER ENGINE, output ViewTargets with Storage definition
	if n.WindowView && n.InnerEngine != nil {
		// Count children in storage definition: engine + order by (if any)
		storageChildren := 1 // Always have the engine
		if len(n.OrderBy) > 0 {
			storageChildren++
		}
		fmt.Fprintf(sb, "%s ViewTargets (children 1)\n", indent)
		fmt.Fprintf(sb, "%s  Storage definition (children %d)\n", indent, storageChildren)
		// Output the engine
		// ClickHouse 26 prints ENGINE = X() the same as ENGINE = X.
		if len(n.InnerEngine.Parameters) > 0 {
			fmt.Fprintf(sb, "%s   Function %s (children 1)\n", indent, n.InnerEngine.Name)
			fmt.Fprintf(sb, "%s    ExpressionList (children %d)\n", indent, len(n.InnerEngine.Parameters))
			for _, param := range n.InnerEngine.Parameters {
				Node(sb, param, depth+5)
			}
		} else {
			fmt.Fprintf(sb, "%s   Function %s\n", indent, n.InnerEngine.Name)
		}
		// Output ORDER BY if present
		if len(n.OrderBy) > 0 {
			if len(n.OrderBy) == 1 {
				if ident, ok := n.OrderBy[0].(*ast.Identifier); ok {
					fmt.Fprintf(sb, "%s   Identifier %s\n", indent, ident.Name())
				} else {
					Node(sb, n.OrderBy[0], depth+3)
				}
			} else {
				fmt.Fprintf(sb, "%s   Function tuple (children 1)\n", indent)
				fmt.Fprintf(sb, "%s    ExpressionList (children %d)\n", indent, len(n.OrderBy))
				for _, o := range n.OrderBy {
					Node(sb, o, depth+5)
				}
			}
		}
	}
	if n.AsTableFunction != nil {
		// AS table_function(...) is output directly
		Node(sb, n.AsTableFunction, depth+1)
	}
	// COMMENT follows the storage and comes before AS SELECT
	if n.Comment != "" && !commentDone && n.AsSelect != nil && !n.Materialized && !n.WindowView {
		fmt.Fprintf(sb, "%s Literal \\'%s\\'\n", indent, escapeStringLiteral(n.Comment))
		commentDone = true
	}
	// For non-materialized views, output AsSelect after storage
	if n.AsSelect != nil && !n.Materialized && !n.WindowView {
		if n.SQLSecurity {
			fmt.Fprintf(sb, "%s View SQL Security\n", indent)
		}
		// Set context flag to prevent Format from being output at SelectWithUnionQuery level
		// (it will be output at CreateQuery level instead)
		if hasFormat {
			inCreateQueryContext = true
		}
		// AS SELECT is output directly without Subquery wrapper
		Node(sb, n.AsSelect, depth+1)
		if hasFormat {
			inCreateQueryContext = false
		}
	}
	if n.TableSQLSecurity {
		fmt.Fprintf(sb, "%s View SQL Security\n", indent)
	}
	// Output FORMAT clause if present
	if hasFormat {
		fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.Format)
	}
	// Output COMMENT clause if present
	if n.Comment != "" && !commentDone {
		fmt.Fprintf(sb, "%s Literal \\'%s\\'\n", indent, escapeStringLiteral(n.Comment))
	}
	// Output Settings at CreateQuery level when SETTINGS comes after COMMENT
	if n.Comment != "" && len(n.Settings) > 0 && !n.SettingsBeforeComment {
		fmt.Fprintf(sb, "%s Set\n", indent)
	}
	// Output QuerySettings (second SETTINGS clause) at CreateQuery level
	if len(n.QuerySettings) > 0 {
		fmt.Fprintf(sb, "%s Set\n", indent)
	}
}

func explainDropQuery(sb *strings.Builder, n *ast.DropQuery, indent string, depth int) {
	// DROP USER has a special output format
	if n.User != "" {
		fmt.Fprintf(sb, "%sDROP USER query\n", indent)
		return
	}

	// DROP FUNCTION has a special output format
	if n.Function != "" {
		fmt.Fprintf(sb, "%sDropFunctionQuery\n", indent)
		return
	}

	// DROP ROLE
	if n.Role != "" {
		fmt.Fprintf(sb, "%sDROP ROLE query\n", indent)
		return
	}

	// DROP QUOTA
	if n.Quota != "" {
		fmt.Fprintf(sb, "%sDROP QUOTA query\n", indent)
		return
	}

	// DROP POLICY
	if n.Policy != "" {
		fmt.Fprintf(sb, "%sDROP POLICY query\n", indent)
		return
	}

	// DROP ROW POLICY
	if n.RowPolicy != "" {
		fmt.Fprintf(sb, "%sDROP ROW POLICY query\n", indent)
		return
	}

	// DROP SETTINGS PROFILE
	if n.SettingsProfile != "" {
		fmt.Fprintf(sb, "%sDROP SETTINGS PROFILE query\n", indent)
		return
	}

	// DROP INDEX - outputs as DropIndexQuery with two spaces before table name
	if n.Index != "" {
		fmt.Fprintf(sb, "%sDropIndexQuery  %s (children %d)\n", indent, n.Table, 2)
		fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.Index)
		fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.Table)
		return
	}

	// Handle multiple tables: DROP TABLE t1, t2, t3
	if len(n.Tables) > 1 {
		fmt.Fprintf(sb, "%sDropQuery   (children %d)\n", indent, 1)
		fmt.Fprintf(sb, "%s ExpressionList (children %d)\n", indent, len(n.Tables))
		for _, t := range n.Tables {
			Node(sb, t, depth+2)
		}
		return
	}

	name := n.Table
	if n.View != "" {
		name = n.View
	}
	if n.Dictionary != "" {
		name = n.Dictionary
	}
	if n.DropDatabase {
		name = n.Database
	}
	// Check if we have a database-qualified name (for DROP TABLE db.table)
	hasDatabase := n.Database != "" && !n.DropDatabase
	hasFormat := n.Format != ""

	if hasDatabase {
		// Database-qualified: DropQuery db table (children 2 or 3)
		children := 2
		if hasFormat {
			children = 3
		}
		fmt.Fprintf(sb, "%sDropQuery %s %s (children %d)\n", indent, EscapeIdentifier(n.Database), EscapeIdentifier(name), children)
		fmt.Fprintf(sb, "%s Identifier %s\n", indent, EscapeIdentifier(n.Database))
		fmt.Fprintf(sb, "%s Identifier %s\n", indent, EscapeIdentifier(name))
		if hasFormat {
			fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.Format)
		}
	} else if n.DropDatabase {
		// DROP DATABASE uses different spacing
		children := 1
		if hasFormat {
			children = 2
		}
		fmt.Fprintf(sb, "%sDropQuery %s  (children %d)\n", indent, EscapeIdentifier(name), children)
		fmt.Fprintf(sb, "%s Identifier %s\n", indent, EscapeIdentifier(name))
		if hasFormat {
			fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.Format)
		}
	} else {
		children := 1
		if hasFormat {
			children++
		}
		if len(n.Settings) > 0 {
			children++
		}
		fmt.Fprintf(sb, "%sDropQuery  %s (children %d)\n", indent, EscapeIdentifier(name), children)
		fmt.Fprintf(sb, "%s Identifier %s\n", indent, EscapeIdentifier(name))
		if hasFormat {
			fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.Format)
		}
		if len(n.Settings) > 0 {
			fmt.Fprintf(sb, "%s Set\n", indent)
		}
	}
}

func explainUndropQuery(sb *strings.Builder, n *ast.UndropQuery, indent string, depth int) {
	name := n.Table
	// Check if we have a database-qualified name (for UNDROP TABLE db.table)
	hasDatabase := n.Database != ""
	hasFormat := n.Format != ""
	if hasDatabase {
		// Database-qualified: UndropQuery db table (children 2 or 3)
		children := 2
		if hasFormat {
			children = 3
		}
		fmt.Fprintf(sb, "%sUndropQuery %s %s (children %d)\n", indent, EscapeIdentifier(n.Database), EscapeIdentifier(name), children)
		fmt.Fprintf(sb, "%s Identifier %s\n", indent, EscapeIdentifier(n.Database))
		fmt.Fprintf(sb, "%s Identifier %s\n", indent, EscapeIdentifier(name))
		if hasFormat {
			fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.Format)
		}
	} else {
		children := 1
		if hasFormat {
			children = 2
		}
		fmt.Fprintf(sb, "%sUndropQuery  %s (children %d)\n", indent, EscapeIdentifier(name), children)
		fmt.Fprintf(sb, "%s Identifier %s\n", indent, EscapeIdentifier(name))
		if hasFormat {
			fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.Format)
		}
	}
}

func explainRenameQuery(sb *strings.Builder, n *ast.RenameQuery, indent string, depth int) {
	if n == nil {
		fmt.Fprintf(sb, "%s*ast.RenameQuery\n", indent)
		return
	}

	// Handle RENAME DATABASE separately - it outputs just 2 identifiers
	if n.RenameDatabase {
		children := 2 // source and target database names
		hasSettings := len(n.Settings) > 0
		if hasSettings {
			children++
		}
		fmt.Fprintf(sb, "%sRename (children %d)\n", indent, children)
		if len(n.Pairs) > 0 {
			// FromTable contains source database, ToTable contains target database
			fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.Pairs[0].FromTable)
			fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.Pairs[0].ToTable)
		}
		if hasSettings {
			fmt.Fprintf(sb, "%s Set\n", indent)
		}
		return
	}

	// Count identifiers: 2 per pair if no database, 4 per pair if databases specified
	hasSettings := len(n.Settings) > 0
	children := 0
	for _, pair := range n.Pairs {
		if pair.FromDatabase != "" {
			children++
		}
		children++ // from table
		if pair.ToDatabase != "" {
			children++
		}
		children++ // to table
	}
	if hasSettings {
		children++
	}
	fmt.Fprintf(sb, "%sRename (children %d)\n", indent, children)
	for _, pair := range n.Pairs {
		// From database (only if specified)
		if pair.FromDatabase != "" {
			fmt.Fprintf(sb, "%s Identifier %s\n", indent, pair.FromDatabase)
		}
		// From table
		fmt.Fprintf(sb, "%s Identifier %s\n", indent, pair.FromTable)
		// To database (only if specified)
		if pair.ToDatabase != "" {
			fmt.Fprintf(sb, "%s Identifier %s\n", indent, pair.ToDatabase)
		}
		// To table
		fmt.Fprintf(sb, "%s Identifier %s\n", indent, pair.ToTable)
	}
	if hasSettings {
		fmt.Fprintf(sb, "%s Set\n", indent)
	}
}

func explainExchangeQuery(sb *strings.Builder, n *ast.ExchangeQuery, indent string) {
	if n == nil {
		fmt.Fprintf(sb, "%s*ast.ExchangeQuery\n", indent)
		return
	}
	// Count identifiers: 2 per table (db + table if qualified, or just table)
	// EXCHANGE TABLES outputs as "Rename" in ClickHouse
	children := 0
	if n.Database1 != "" {
		children += 2 // db1 + table1
	} else {
		children += 1 // just table1
	}
	if n.Database2 != "" {
		children += 2 // db2 + table2
	} else {
		children += 1 // just table2
	}
	fmt.Fprintf(sb, "%sRename (children %d)\n", indent, children)
	// First table
	if n.Database1 != "" {
		fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.Database1)
	}
	fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.Table1)
	// Second table
	if n.Database2 != "" {
		fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.Database2)
	}
	fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.Table2)
}

func explainSetQuery(sb *strings.Builder, indent string) {
	fmt.Fprintf(sb, "%sSet\n", indent)
}

func explainSystemQuery(sb *strings.Builder, n *ast.SystemQuery, indent string, depth int) {
	// Some commands like FLUSH LOGS don't show the log name as a child
	// For other commands, table/database names are shown as children
	isFlushLogs := strings.HasPrefix(strings.ToUpper(n.Command), "FLUSH LOGS")

	// Count children - database and table are children if present and not FLUSH LOGS
	children := 0
	if !isFlushLogs {
		if n.Database != "" {
			children++
		}
		if n.Table != "" {
			children++
		}
		// For commands that need duplicate output, double the count
		if n.DuplicateTableOutput && children > 0 {
			children *= 2
		}
	}
	// Settings adds a child
	if len(n.Settings) > 0 {
		children++
	}
	if len(n.Parts) > 0 {
		children++
	}
	if children > 0 {
		fmt.Fprintf(sb, "%sSYSTEM query (children %d)\n", indent, children)
		if len(n.Parts) > 0 {
			fmt.Fprintf(sb, "%s ExpressionList (children %d)\n", indent, len(n.Parts))
			for _, part := range n.Parts {
				Node(sb, part, depth+2)
			}
		}
		if n.Database != "" {
			fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.Database)
		}
		if n.Table != "" {
			fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.Table)
		}
		// Output again for duplicate commands
		if n.DuplicateTableOutput {
			if n.Database != "" {
				fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.Database)
			}
			if n.Table != "" {
				fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.Table)
			}
		}
		// Output Set for settings
		if len(n.Settings) > 0 {
			fmt.Fprintf(sb, "%s Set\n", indent)
		}
	} else {
		fmt.Fprintf(sb, "%sSYSTEM query\n", indent)
	}
}

func explainExplainQuery(sb *strings.Builder, n *ast.ExplainQuery, indent string, depth int) {
	// Determine the type string - only show if explicitly specified AND not PLAN (default)
	typeStr := ""
	if n.ExplicitType && n.ExplainType != ast.ExplainPlan {
		typeStr = " " + string(n.ExplainType)
	}

	// EXPLAIN CURRENT TRANSACTION has no children
	if n.ExplainType == ast.ExplainCurrentTransaction {
		// At top level (depth 0), ClickHouse outputs "Explain EXPLAIN <TYPE>"
		if depth == 0 {
			fmt.Fprintf(sb, "%sExplain EXPLAIN%s\n", indent, typeStr)
		} else {
			fmt.Fprintf(sb, "%sExplain%s\n", indent, typeStr)
		}
		return
	}

	// Check if inner statement has FORMAT clause - this should be output as child of Explain
	// Also check for SETTINGS after FORMAT (these are at the EXPLAIN level, not part of the SELECT)
	var format *ast.Identifier
	var hasSettingsAfterFormat bool
	var savedSettings []*ast.SettingExpr
	if swu, ok := n.Statement.(*ast.SelectWithUnionQuery); ok && swu != nil {
		// Check for union-level settings after format
		if swu.SettingsAfterFormat && len(swu.Settings) > 0 {
			hasSettingsAfterFormat = true
			savedSettings = swu.Settings
			swu.Settings = nil
			defer func() { swu.Settings = savedSettings }()
		}
		for _, sel := range swu.Selects {
			if sq, ok := sel.(*ast.SelectQuery); ok {
				if sq.Format != nil {
					format = sq.Format
					// Temporarily nil out the format so it's not output by SelectWithUnionQuery
					sq.Format = nil
					defer func() { sq.Format = format }()
				}
				// Check for settings after format in the SelectQuery
				if sq.SettingsAfterFormat && len(sq.Settings) > 0 && !hasSettingsAfterFormat {
					hasSettingsAfterFormat = true
					savedSettings = sq.Settings
					sq.Settings = nil
					defer func() { sq.Settings = savedSettings }()
				}
				break
			}
		}
	}

	// Count children: statement + format (if present) + settings (if present)
	children := 1
	if format != nil {
		children++
	}
	if n.HasSettings {
		children++
	}
	if hasSettingsAfterFormat {
		children++
	}

	// At top level (depth 0), ClickHouse outputs "Explain EXPLAIN <TYPE>"
	// Nested in subqueries, it outputs "Explain <TYPE>"
	if depth == 0 {
		fmt.Fprintf(sb, "%sExplain EXPLAIN%s (children %d)\n", indent, typeStr, children)
	} else {
		fmt.Fprintf(sb, "%sExplain%s (children %d)\n", indent, typeStr, children)
	}
	// EXPLAIN-level settings (like header = 0) come BEFORE the statement
	if n.HasSettings {
		fmt.Fprintf(sb, "%s Set\n", indent)
	}
	// Output the statement
	Node(sb, n.Statement, depth+1)
	// Format comes after statement
	if format != nil {
		fmt.Fprintf(sb, "%s Identifier %s\n", indent, format.Parts[len(format.Parts)-1])
	}
	// Settings after format (at the query level, e.g., FORMAT Null SETTINGS ...) come last
	if hasSettingsAfterFormat {
		fmt.Fprintf(sb, "%s Set\n", indent)
	}
}

func explainShowQuery(sb *strings.Builder, n *ast.ShowQuery, indent string) {
	// ClickHouse maps certain SHOW types to ShowTables in EXPLAIN AST
	showType := strings.Title(strings.ToLower(string(n.ShowType)))
	// SHOW SETTINGS and SHOW DATABASES are displayed as ShowTables in ClickHouse
	if showType == "Settings" || showType == "Databases" {
		showType = "Tables"
	}

	// SHOW CREATE DATABASE has special output format
	if n.ShowType == ast.ShowCreateDB && n.From != "" {
		fmt.Fprintf(sb, "%sShowCreateDatabaseQuery %s  (children 1)\n", indent, n.From)
		fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.From)
		return
	}

	// SHOW CREATE DICTIONARY has special output format
	if n.ShowType == ast.ShowCreateDictionary && (n.Database != "" || n.From != "") {
		if n.Database != "" && n.From != "" {
			children := 2
			if n.Format != "" {
				children++
			}
			if n.HasSettings {
				children++
			}
			fmt.Fprintf(sb, "%sShowCreateDictionaryQuery %s %s (children %d)\n", indent, n.Database, n.From, children)
			fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.Database)
			fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.From)
			if n.Format != "" {
				fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.Format)
			}
			if n.HasSettings {
				fmt.Fprintf(sb, "%s Set\n", indent)
			}
		} else if n.From != "" {
			children := 1
			if n.Format != "" {
				children++
			}
			if n.HasSettings {
				children++
			}
			fmt.Fprintf(sb, "%sShowCreateDictionaryQuery  %s (children %d)\n", indent, n.From, children)
			fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.From)
			if n.Format != "" {
				fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.Format)
			}
			if n.HasSettings {
				fmt.Fprintf(sb, "%s Set\n", indent)
			}
		} else if n.Database != "" {
			children := 1
			if n.Format != "" {
				children++
			}
			if n.HasSettings {
				children++
			}
			fmt.Fprintf(sb, "%sShowCreateDictionaryQuery  %s (children %d)\n", indent, n.Database, children)
			fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.Database)
			if n.Format != "" {
				fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.Format)
			}
			if n.HasSettings {
				fmt.Fprintf(sb, "%s Set\n", indent)
			}
		}
		return
	}

	// SHOW CREATE VIEW has special output format
	if n.ShowType == ast.ShowCreateView && (n.Database != "" || n.From != "") {
		var idents []string
		header := ""
		switch {
		case n.Database != "" && n.From != "":
			idents = []string{n.Database, n.From}
			header = n.Database + " " + n.From
		case n.From != "":
			idents = []string{n.From}
			header = " " + n.From
		default:
			idents = []string{n.Database}
			header = " " + n.Database
		}
		children := len(idents)
		if n.Format != "" {
			children++
		}
		if n.HasSettings {
			children++
		}
		fmt.Fprintf(sb, "%sShowCreateViewQuery %s (children %d)\n", indent, header, children)
		for _, id := range idents {
			fmt.Fprintf(sb, "%s Identifier %s\n", indent, id)
		}
		if n.Format != "" {
			fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.Format)
		}
		if n.HasSettings {
			fmt.Fprintf(sb, "%s Set\n", indent)
		}
		return
	}

	// SHOW CREATE TABLE has special output format with database and table identifiers
	if n.ShowType == ast.ShowCreate && (n.Database != "" || n.From != "") {
		// Format: ShowCreateTableQuery database table (children 2) or with FORMAT
		name := n.From
		if n.Database != "" && n.From != "" {
			children := 2
			if n.Format != "" {
				children++
			}
			if n.HasSettings {
				children++
			}
			fmt.Fprintf(sb, "%sShowCreateTableQuery %s %s (children %d)\n", indent, n.Database, n.From, children)
			fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.Database)
			fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.From)
			if n.Format != "" {
				fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.Format)
			}
			if n.HasSettings {
				fmt.Fprintf(sb, "%s Set\n", indent)
			}
		} else if n.From != "" {
			children := 1
			if n.Format != "" {
				children++
			}
			if n.HasSettings {
				children++
			}
			fmt.Fprintf(sb, "%sShowCreateTableQuery  %s (children %d)\n", indent, name, children)
			fmt.Fprintf(sb, "%s Identifier %s\n", indent, name)
			if n.Format != "" {
				fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.Format)
			}
			if n.HasSettings {
				fmt.Fprintf(sb, "%s Set\n", indent)
			}
		} else if n.Database != "" {
			children := 1
			if n.Format != "" {
				children++
			}
			if n.HasSettings {
				children++
			}
			fmt.Fprintf(sb, "%sShowCreateTableQuery  %s (children %d)\n", indent, n.Database, children)
			fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.Database)
			if n.Format != "" {
				fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.Format)
			}
			if n.HasSettings {
				fmt.Fprintf(sb, "%s Set\n", indent)
			}
		} else {
			fmt.Fprintf(sb, "%sShow%s\n", indent, showType)
		}
		return
	}

	// SHOW CREATE USER has special output format
	if n.ShowType == ast.ShowCreateUser {
		userWord := "USER"
		if n.MultipleUsers {
			userWord = "USERS"
		}
		if n.Format != "" {
			fmt.Fprintf(sb, "%sSHOW CREATE %s query (children 1)\n", indent, userWord)
			fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.Format)
		} else {
			fmt.Fprintf(sb, "%sSHOW CREATE %s query\n", indent, userWord)
		}
		return
	}

	// SHOW TABLES/DATABASES/DICTIONARIES - include FROM and FORMAT as children
	if n.ShowType == ast.ShowTables || n.ShowType == ast.ShowDatabases || n.ShowType == ast.ShowDictionaries {
		children := 0
		if n.From != "" {
			children++
		}
		if n.Format != "" {
			children++
		}
		if n.HasSettings {
			children++
		}
		if children > 0 {
			fmt.Fprintf(sb, "%sShowTables (children %d)\n", indent, children)
			if n.From != "" {
				fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.From)
			}
			if n.Format != "" {
				fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.Format)
			}
			if n.HasSettings {
				fmt.Fprintf(sb, "%s Set\n", indent)
			}
		} else {
			fmt.Fprintf(sb, "%sShowTables\n", indent)
		}
		return
	}

	fmt.Fprintf(sb, "%sShow%s\n", indent, showType)
}

func explainUseQuery(sb *strings.Builder, n *ast.UseQuery, indent string) {
	fmt.Fprintf(sb, "%sUseQuery %s (children %d)\n", indent, n.Database, 1)
	fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.Database)
}

func explainDescribeQuery(sb *strings.Builder, n *ast.DescribeQuery, indent string, depth int) {
	if n.TableExpr != nil {
		// DESCRIBE on a subquery - TableExpr contains a TableExpression with a Subquery
		children := 1
		if n.Format != "" {
			children++
		}
		if len(n.Settings) > 0 {
			children++
		}
		fmt.Fprintf(sb, "%sDescribeQuery (children %d)\n", indent, children)
		Node(sb, n.TableExpr, depth+1)
		if n.Format != "" {
			fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.Format)
		}
		if len(n.Settings) > 0 {
			fmt.Fprintf(sb, "%s Set\n", indent)
		}
	} else if n.TableFunction != nil {
		// DESCRIBE on a table function - wrap in TableExpression
		children := 1
		if n.Format != "" {
			children++
		}
		if len(n.Settings) > 0 {
			children++
		}
		fmt.Fprintf(sb, "%sDescribeQuery (children %d)\n", indent, children)
		fmt.Fprintf(sb, "%s TableExpression (children 1)\n", indent)
		explainFunctionCall(sb, n.TableFunction, indent+"  ", depth+2)
		if n.Format != "" {
			fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.Format)
		}
		if len(n.Settings) > 0 {
			fmt.Fprintf(sb, "%s Set\n", indent)
		}
	} else {
		// Regular table describe
		name := n.Table
		if n.Database != "" {
			name = n.Database + "." + n.Table
		}
		children := 1
		if n.Format != "" {
			children++
		}
		if len(n.Settings) > 0 {
			children++
		}
		fmt.Fprintf(sb, "%sDescribeQuery (children %d)\n", indent, children)
		fmt.Fprintf(sb, "%s TableExpression (children 1)\n", indent)
		fmt.Fprintf(sb, "%s  TableIdentifier %s\n", indent, name)
		if n.Format != "" {
			fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.Format)
		}
		if len(n.Settings) > 0 {
			fmt.Fprintf(sb, "%s Set\n", indent)
		}
	}
}

func explainExistsTableQuery(sb *strings.Builder, n *ast.ExistsQuery, indent string) {
	// Determine query type name based on ExistsType
	queryType := "ExistsTableQuery"
	switch n.ExistsType {
	case ast.ExistsDictionary:
		queryType = "ExistsDictionaryQuery"
	case ast.ExistsDatabase:
		queryType = "ExistsDatabaseQuery"
	case ast.ExistsView:
		queryType = "ExistsViewQuery"
	}

	hasSettings := len(n.Settings) > 0

	// EXISTS DATABASE has only one child (the database name stored in Table)
	if n.ExistsType == ast.ExistsDatabase {
		name := n.Table
		children := 1
		if hasSettings {
			children++
		}
		fmt.Fprintf(sb, "%s%s %s  (children %d)\n", indent, queryType, name, children)
		fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.Table)
		if hasSettings {
			fmt.Fprintf(sb, "%s Set\n", indent)
		}
		return
	}

	// For TABLE/DICTIONARY/VIEW, show database and object name
	name := " " + n.Table // Prefix with space for alignment (where database would be)
	children := 1
	if n.Database != "" {
		name = n.Database + " " + n.Table
		children = 2
	}
	if hasSettings {
		children++
	}
	fmt.Fprintf(sb, "%s%s %s (children %d)\n", indent, queryType, name, children)
	if n.Database != "" {
		fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.Database)
	}
	fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.Table)
	if hasSettings {
		fmt.Fprintf(sb, "%s Set\n", indent)
	}
}

func explainDataType(sb *strings.Builder, n *ast.DataType, indent string, depth int) {
	// ClickHouse 26 prints Enum types with explicit values as EnumDataType
	// without children.
	if isEnumWithValues(n) {
		fmt.Fprintf(sb, "%sEnumDataType %s\n", indent, n.Name)
		return
	}
	// ClickHouse 26 prints non-empty Tuple types as TupleDataType; element
	// names are dropped and only the element types are printed.
	if strings.EqualFold(n.Name, "Tuple") && len(n.Parameters) > 0 {
		fmt.Fprintf(sb, "%sTupleDataType %s (children %d)\n", indent, n.Name, 1)
		fmt.Fprintf(sb, "%s ExpressionList (children %d)\n", indent, len(n.Parameters))
		for _, p := range n.Parameters {
			if ntp, ok := p.(*ast.NameTypePair); ok && ntp.Type != nil {
				Node(sb, ntp.Type, depth+2)
			} else {
				Node(sb, p, depth+2)
			}
		}
		return
	}
	// If type has parameters, expand them as children
	if len(n.Parameters) > 0 {
		fmt.Fprintf(sb, "%sDataType %s (children %d)\n", indent, n.Name, 1)
		fmt.Fprintf(sb, "%s ExpressionList (children %d)\n", indent, len(n.Parameters))
		for _, p := range n.Parameters {
			Node(sb, p, depth+2)
		}
	} else {
		// No parameters; empty parentheses such as Tuple() print the same way
		fmt.Fprintf(sb, "%sDataType %s\n", indent, n.Name)
	}
}

// isEnumWithValues reports whether n is an Enum type whose elements all have
// explicit values, e.g. Enum8('a' = 1, 'b' = 2).
func isEnumWithValues(n *ast.DataType) bool {
	if !strings.HasPrefix(strings.ToLower(n.Name), "enum") || len(n.Parameters) == 0 {
		return false
	}
	for _, p := range n.Parameters {
		b, ok := p.(*ast.BinaryExpr)
		if !ok || (b.Op != "=" && b.Op != "==") {
			return false
		}
		if lit, ok := b.Left.(*ast.Literal); !ok || lit.Type != ast.LiteralString {
			return false
		}
		// A value that does not fit Int64 is left to the generic type parser
		right := b.Right
		if u, ok := right.(*ast.UnaryExpr); ok && u.Op == "-" {
			right = u.Operand
		}
		if lit, ok := right.(*ast.Literal); ok {
			if v, ok := lit.Value.(uint64); ok && v > math.MaxInt64 {
				return false
			}
		}
	}
	return true
}

func explainObjectTypeArgument(sb *strings.Builder, n *ast.ObjectTypeArgument, indent string, depth int) {
	fmt.Fprintf(sb, "%sASTObjectTypeArgument (children %d)\n", indent, 1)
	// SKIP function calls are unwrapped - only the path/pattern is shown
	if fn, ok := n.Expr.(*ast.FunctionCall); ok {
		if strings.ToUpper(fn.Name) == "SKIP" || strings.ToUpper(fn.Name) == "SKIP REGEXP" {
			if len(fn.Arguments) > 0 {
				Node(sb, fn.Arguments[0], depth+1)
				return
			}
		}
	}
	// Typed paths are printed as ObjectTypedPath since 26.x
	if ntp, ok := n.Expr.(*ast.NameTypePair); ok {
		fmt.Fprintf(sb, "%s ObjectTypedPath %s (children %d)\n", indent, ntp.Name, 1)
		Node(sb, ntp.Type, depth+2)
		return
	}
	Node(sb, n.Expr, depth+1)
}

func explainNameTypePair(sb *strings.Builder, n *ast.NameTypePair, indent string, depth int) {
	fmt.Fprintf(sb, "%sNameTypePair %s (children %d)\n", indent, n.Name, 1)
	Node(sb, n.Type, depth+1)
}

func explainParameter(sb *strings.Builder, n *ast.Parameter, indent string) {
	if n.Value != nil {
		Node(sb, n.Value, len(indent))
		return
	}
	if substituteNullParams && n.Name != "" && n.Type != nil {
		typ := FormatDataType(n.Type)
		if strings.HasPrefix(typ, "Nullable(") || strings.HasPrefix(typ, "LowCardinality(Nullable(") {
			// An unset Nullable parameter is replaced with NULL
			fmt.Fprintf(sb, "%sFunction _CAST (children 1)\n", indent)
			fmt.Fprintf(sb, "%s ExpressionList (children 2)\n", indent)
			fmt.Fprintf(sb, "%s  Literal NULL\n", indent)
			fmt.Fprintf(sb, "%s  Literal \\'%s\\'\n", indent, typ)
			return
		}
	}
	if n.Name != "" && n.Type != nil && n.Type.Name == "Identifier" && len(n.Type.Parameters) == 0 {
		// {name:Identifier} is an identifier whose name is the parameter
		fmt.Fprintf(sb, "%sIdentifier  (children 1)\n", indent)
		fmt.Fprintf(sb, "%s QueryParameter %s:Identifier\n", indent, n.Name)
		return
	}
	if n.Name != "" {
		if n.Type != nil {
			fmt.Fprintf(sb, "%sQueryParameter %s:%s\n", indent, n.Name, FormatDataType(n.Type))
		} else {
			fmt.Fprintf(sb, "%sQueryParameter %s\n", indent, n.Name)
		}
	} else {
		fmt.Fprintf(sb, "%sQueryParameter\n", indent)
	}
}

func explainDetachQuery(sb *strings.Builder, n *ast.DetachQuery, indent string) {
	// Check for database-qualified table name
	if n.Database != "" && n.Table != "" {
		// Database-qualified: DetachQuery db table (children 2)
		fmt.Fprintf(sb, "%sDetachQuery %s %s (children 2)\n", indent, n.Database, n.Table)
		fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.Database)
		fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.Table)
		return
	}
	// Check for database-qualified dictionary name
	if n.Database != "" && n.Dictionary != "" {
		// Database-qualified: DetachQuery db dict (children 2)
		fmt.Fprintf(sb, "%sDetachQuery %s %s (children 2)\n", indent, n.Database, n.Dictionary)
		fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.Database)
		fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.Dictionary)
		return
	}
	// DETACH DATABASE db: Database set, Table empty -> "DetachQuery db  (children 1)"
	if n.Database != "" && n.Table == "" && n.Dictionary == "" {
		fmt.Fprintf(sb, "%sDetachQuery %s  (children 1)\n", indent, n.Database)
		fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.Database)
		return
	}
	// DETACH TABLE table: Database empty, Table set -> "DetachQuery  table (children 1)"
	if n.Table != "" {
		fmt.Fprintf(sb, "%sDetachQuery  %s (children 1)\n", indent, n.Table)
		fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.Table)
		return
	}
	// DETACH DICTIONARY dict: Dictionary set -> "DetachQuery  dict (children 1)"
	if n.Dictionary != "" {
		fmt.Fprintf(sb, "%sDetachQuery  %s (children 1)\n", indent, n.Dictionary)
		fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.Dictionary)
		return
	}
	// No name
	fmt.Fprintf(sb, "%sDetachQuery\n", indent)
}

func explainAttachQuery(sb *strings.Builder, n *ast.AttachQuery, indent string, depth int) {
	// Count children: identifier + columns definition (if any) + select query (if any) + storage/view targets (if any)
	children := 1 // table/database identifier
	if n.Database != "" && (n.Table != "" || n.Dictionary != "") {
		children++ // extra identifier for database
	}
	hasColumns := len(n.Columns) > 0 || len(n.ColumnsPrimaryKey) > 0 || len(n.Indexes) > 0
	if hasColumns {
		children++
	}
	hasSelectQuery := n.SelectQuery != nil
	if hasSelectQuery {
		children++
	}
	hasStorage := n.Engine != nil || len(n.OrderBy) > 0 || len(n.PrimaryKey) > 0 || n.PartitionBy != nil || len(n.Settings) > 0
	if hasStorage {
		children++ // ViewTargets or Storage definition
	}

	// Output header
	if n.Database != "" && n.Table != "" {
		fmt.Fprintf(sb, "%sAttachQuery %s %s (children %d)\n", indent, n.Database, n.Table, children)
		fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.Database)
		fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.Table)
	} else if n.Database != "" && n.Dictionary != "" {
		// Database-qualified dictionary: ATTACH DICTIONARY db.dict
		fmt.Fprintf(sb, "%sAttachQuery %s %s (children %d)\n", indent, n.Database, n.Dictionary, children)
		fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.Database)
		fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.Dictionary)
		return // Dictionary doesn't have columns or storage
	} else if n.Database != "" && n.Table == "" && n.Dictionary == "" {
		fmt.Fprintf(sb, "%sAttachQuery %s  (children %d)\n", indent, n.Database, children)
		fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.Database)
	} else if n.Table != "" {
		fmt.Fprintf(sb, "%sAttachQuery %s (children %d)\n", indent, n.Table, children)
		fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.Table)
	} else if n.Dictionary != "" {
		fmt.Fprintf(sb, "%sAttachQuery %s (children %d)\n", indent, n.Dictionary, children)
		fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.Dictionary)
		return // Dictionary doesn't have columns or storage
	} else {
		fmt.Fprintf(sb, "%sAttachQuery\n", indent)
		return
	}

	// Output columns definition
	if hasColumns {
		columnsChildren := 0
		if len(n.Columns) > 0 {
			columnsChildren++
		}
		if len(n.Indexes) > 0 {
			columnsChildren++
		}
		if len(n.ColumnsPrimaryKey) > 0 || n.HasEmptyColumnsPrimaryKey {
			columnsChildren++
		}
		fmt.Fprintf(sb, "%s Columns definition (children %d)\n", indent, columnsChildren)
		if len(n.Columns) > 0 {
			fmt.Fprintf(sb, "%s  ExpressionList (children %d)\n", indent, len(n.Columns))
			for _, col := range n.Columns {
				Column(sb, col, depth+3)
			}
		}
		// Output indexes
		if len(n.Indexes) > 0 {
			fmt.Fprintf(sb, "%s  ExpressionList (children %d)\n", indent, len(n.Indexes))
			for _, idx := range n.Indexes {
				Index(sb, idx, depth+3)
			}
		}
		// Output inline PRIMARY KEY (from column list)
		if len(n.ColumnsPrimaryKey) > 0 || n.HasEmptyColumnsPrimaryKey {
			if n.HasEmptyColumnsPrimaryKey {
				// Empty PRIMARY KEY ()
				fmt.Fprintf(sb, "%s  Function tuple (children 1)\n", indent)
				fmt.Fprintf(sb, "%s   ExpressionList\n", indent)
			} else if len(n.ColumnsPrimaryKey) > 1 {
				// Multiple columns: wrap in Function tuple
				fmt.Fprintf(sb, "%s  Function tuple (children 1)\n", indent)
				fmt.Fprintf(sb, "%s   ExpressionList (children %d)\n", indent, len(n.ColumnsPrimaryKey))
				for _, pk := range n.ColumnsPrimaryKey {
					Node(sb, pk, depth+4)
				}
			} else {
				// Single column: output directly
				for _, pk := range n.ColumnsPrimaryKey {
					Node(sb, pk, depth+2)
				}
			}
		}
	}

	// Output select query (for materialized views)
	if hasSelectQuery {
		Node(sb, n.SelectQuery, depth+1)
	}

	// Output storage definition (or ViewTargets for materialized views)
	if hasStorage {
		storageChildren := 0
		if n.Engine != nil {
			storageChildren++
		}
		if n.PartitionBy != nil {
			storageChildren++
		}
		if len(n.OrderBy) > 0 {
			storageChildren++
		}
		if len(n.PrimaryKey) > 0 {
			storageChildren++
		}
		if len(n.Settings) > 0 {
			storageChildren++
		}

		// For materialized views, wrap in ViewTargets
		if n.IsMaterializedView {
			fmt.Fprintf(sb, "%s ViewTargets (children 1)\n", indent)
			fmt.Fprintf(sb, "%s  Storage definition (children %d)\n", indent, storageChildren)
			if n.Engine != nil {
				// ClickHouse 26 prints ENGINE = X() the same as ENGINE = X.
				if len(n.Engine.Parameters) > 0 {
					fmt.Fprintf(sb, "%s   Function %s (children 1)\n", indent, n.Engine.Name)
					fmt.Fprintf(sb, "%s    ExpressionList (children %d)\n", indent, len(n.Engine.Parameters))
					for _, param := range attachEngineParams(n) {
						Node(sb, param, depth+5)
					}
				} else {
					fmt.Fprintf(sb, "%s   Function %s\n", indent, n.Engine.Name)
				}
			}
			if n.PartitionBy != nil {
				Node(sb, n.PartitionBy, depth+3)
			}
			if len(n.OrderBy) > 0 {
				for _, expr := range n.OrderBy {
					Node(sb, expr, depth+3)
				}
			}
			if len(n.PrimaryKey) > 0 {
				for _, expr := range n.PrimaryKey {
					Node(sb, expr, depth+3)
				}
			}
			if len(n.Settings) > 0 {
				fmt.Fprintf(sb, "%s   Set\n", indent)
			}
		} else {
			fmt.Fprintf(sb, "%s Storage definition (children %d)\n", indent, storageChildren)
			if n.Engine != nil {
				// ClickHouse 26 prints ENGINE = X() the same as ENGINE = X.
				if len(n.Engine.Parameters) > 0 {
					fmt.Fprintf(sb, "%s  Function %s (children 1)\n", indent, n.Engine.Name)
					fmt.Fprintf(sb, "%s   ExpressionList (children %d)\n", indent, len(n.Engine.Parameters))
					for _, param := range attachEngineParams(n) {
						Node(sb, param, depth+4)
					}
				} else {
					fmt.Fprintf(sb, "%s  Function %s\n", indent, n.Engine.Name)
				}
			}
			if n.PartitionBy != nil {
				Node(sb, n.PartitionBy, depth+2)
			}
			if len(n.OrderBy) > 0 {
				for _, expr := range n.OrderBy {
					Node(sb, expr, depth+2)
				}
			}
			if len(n.PrimaryKey) > 0 {
				for _, expr := range n.PrimaryKey {
					Node(sb, expr, depth+2)
				}
			}
			if len(n.Settings) > 0 {
				fmt.Fprintf(sb, "%s  Set\n", indent)
			}
		}
	}
}

func explainBackupQuery(sb *strings.Builder, n *ast.BackupQuery, indent string) {
	if n == nil {
		fmt.Fprintf(sb, "%s*ast.BackupQuery\n", indent)
		return
	}

	// Count children: function target + format identifier
	children := 0
	if n.Target != nil {
		children++
	}
	if n.Format != "" {
		children++
	}

	if children > 0 {
		fmt.Fprintf(sb, "%sBackupQuery (children %d)\n", indent, children)
	} else {
		fmt.Fprintf(sb, "%sBackupQuery\n", indent)
	}

	// Output target function (e.g., Null, Disk('path'), Memory('b1'))
	if n.Target != nil {
		n := *n
		n.Target = maskBackupLocator(n.Target)
		if len(n.Target.Arguments) > 0 {
			fmt.Fprintf(sb, "%s Function %s (children 1)\n", indent, n.Target.Name)
			fmt.Fprintf(sb, "%s  ExpressionList (children %d)\n", indent, len(n.Target.Arguments))
			for _, arg := range n.Target.Arguments {
				Node(sb, arg, 3)
			}
		} else {
			fmt.Fprintf(sb, "%s Function %s\n", indent, n.Target.Name)
		}
	}

	// Output format identifier
	if n.Format != "" {
		fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.Format)
	}
}

func explainRestoreQuery(sb *strings.Builder, n *ast.RestoreQuery, indent string) {
	if n == nil {
		fmt.Fprintf(sb, "%s*ast.RestoreQuery\n", indent)
		return
	}

	// Count children: function source + format identifier
	children := 0
	if n.Source != nil {
		children++
	}
	if n.Format != "" {
		children++
	}

	if children > 0 {
		fmt.Fprintf(sb, "%sRestoreQuery (children %d)\n", indent, children)
	} else {
		fmt.Fprintf(sb, "%sRestoreQuery\n", indent)
	}

	// Output source function (e.g., Null, Disk('path'), Memory('b1'))
	if n.Source != nil {
		n := *n
		n.Source = maskBackupLocator(n.Source)
		if len(n.Source.Arguments) > 0 {
			fmt.Fprintf(sb, "%s Function %s (children 1)\n", indent, n.Source.Name)
			fmt.Fprintf(sb, "%s  ExpressionList (children %d)\n", indent, len(n.Source.Arguments))
			for _, arg := range n.Source.Arguments {
				Node(sb, arg, 3)
			}
		} else {
			fmt.Fprintf(sb, "%s Function %s\n", indent, n.Source.Name)
		}
	}

	// Output format identifier
	if n.Format != "" {
		fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.Format)
	}
}

func explainAlterQuery(sb *strings.Builder, n *ast.AlterQuery, indent string, depth int) {
	if n == nil {
		fmt.Fprintf(sb, "%s*ast.AlterQuery\n", indent)
		return
	}

	children := 2 // ExpressionList + Identifier for table
	if n.Database != "" {
		children = 3 // ExpressionList + Identifier for database + Identifier for table
	}
	if len(n.Settings) > 0 {
		children++ // Add Set child for SETTINGS
	}
	hasFormat := n.Format != ""
	if hasFormat {
		children++ // Add Identifier for FORMAT
	}
	if n.Database != "" {
		fmt.Fprintf(sb, "%sAlterQuery %s %s (children %d)\n", indent, n.Database, n.Table, children)
	} else {
		fmt.Fprintf(sb, "%sAlterQuery  %s (children %d)\n", indent, n.Table, children)
	}

	fmt.Fprintf(sb, "%s ExpressionList (children %d)\n", indent, len(n.Commands))
	for _, cmd := range n.Commands {
		explainAlterCommand(sb, cmd, indent+"  ", depth+2)
	}
	if n.Database != "" {
		fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.Database)
	}
	fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.Table)
	if hasFormat {
		fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.Format)
	}
	if len(n.Settings) > 0 {
		fmt.Fprintf(sb, "%s Set\n", indent)
	}
}

func explainAlterCommand(sb *strings.Builder, cmd *ast.AlterCommand, indent string, depth int) {
	children := countAlterCommandChildren(cmd)
	// Normalize command types to match ClickHouse EXPLAIN AST output
	cmdType := cmd.Type
	if cmdType == ast.AlterClearStatistics {
		cmdType = ast.AlterDropStatistics
	}
	// ATTACH PARTITION ... FROM table is shown as REPLACE_PARTITION in EXPLAIN AST
	if cmdType == ast.AlterAttachPartition && cmd.FromTable != "" {
		cmdType = ast.AlterReplacePartition
	}
	// DETACH_PARTITION is shown as DROP_PARTITION in EXPLAIN AST
	if cmdType == ast.AlterDetachPartition {
		cmdType = ast.AlterDropPartition
	}
	// CLEAR_COLUMN is shown as DROP_COLUMN in EXPLAIN AST
	if cmdType == ast.AlterClearColumn {
		cmdType = ast.AlterDropColumn
	}
	// CLEAR_INDEX is shown as DROP_INDEX in EXPLAIN AST
	if cmdType == ast.AlterClearIndex {
		cmdType = ast.AlterDropIndex
	}
	// CLEAR_PROJECTION is shown as DROP_PROJECTION in EXPLAIN AST
	if cmdType == ast.AlterClearProjection {
		cmdType = ast.AlterDropProjection
	}
	// DELETE_WHERE is shown as DELETE in EXPLAIN AST
	if cmdType == ast.AlterDeleteWhere {
		cmdType = "DELETE"
	}
	// FREEZE (without partition) is shown as FREEZE_ALL in EXPLAIN AST
	if cmdType == ast.AlterFreeze {
		cmdType = "FREEZE_ALL"
	}
	if children > 0 {
		fmt.Fprintf(sb, "%sAlterCommand %s (children %d)\n", indent, cmdType, children)
	} else {
		fmt.Fprintf(sb, "%sAlterCommand %s\n", indent, cmdType)
	}

	switch cmd.Type {
	case ast.AlterAddColumn:
		if cmd.Column != nil {
			Column(sb, cmd.Column, depth+1)
		}
		if cmd.AfterColumn != "" {
			fmt.Fprintf(sb, "%s Identifier %s\n", indent, cmd.AfterColumn)
		}
	case ast.AlterModifyColumn:
		if cmd.Column != nil {
			Column(sb, cmd.Column, depth+1)
		}
		if cmd.AfterColumn != "" {
			fmt.Fprintf(sb, "%s Identifier %s\n", indent, cmd.AfterColumn)
		}
		// For MODIFY COLUMN ... MODIFY SETTING
		if len(cmd.Settings) > 0 {
			fmt.Fprintf(sb, "%s Set\n", indent)
		}
		// For MODIFY COLUMN ... RESET SETTING (outputs ExpressionList with Identifiers)
		if len(cmd.ResetSettings) > 0 {
			fmt.Fprintf(sb, "%s ExpressionList (children %d)\n", indent, len(cmd.ResetSettings))
			for _, name := range cmd.ResetSettings {
				fmt.Fprintf(sb, "%s  Identifier %s\n", indent, name)
			}
		}
	case ast.AlterDropColumn:
		if cmd.ColumnName != "" {
			fmt.Fprintf(sb, "%s Identifier %s\n", indent, cmd.ColumnName)
		}
	case ast.AlterRenameColumn:
		if cmd.ColumnName != "" {
			fmt.Fprintf(sb, "%s Identifier %s\n", indent, cmd.ColumnName)
		}
		if cmd.NewName != "" {
			fmt.Fprintf(sb, "%s Identifier %s\n", indent, cmd.NewName)
		}
	case ast.AlterClearColumn:
		if cmd.ColumnName != "" {
			fmt.Fprintf(sb, "%s Identifier %s\n", indent, cmd.ColumnName)
		}
		explainAlterPartition(sb, cmd, indent, depth)
	case ast.AlterCommentColumn:
		if cmd.ColumnName != "" {
			fmt.Fprintf(sb, "%s Identifier %s\n", indent, cmd.ColumnName)
		}
		if cmd.Comment != "" {
			fmt.Fprintf(sb, "%s Literal \\'%s\\'\n", indent, escapeStringLiteral(cmd.Comment))
		}
	case ast.AlterModifyComment:
		if cmd.Comment != "" {
			fmt.Fprintf(sb, "%s Literal \\'%s\\'\n", indent, escapeStringLiteral(cmd.Comment))
		}
	case ast.AlterAddIndex:
		// ADD INDEX outputs the full Index definition with expression and type
		if cmd.IndexDef != nil && (cmd.IndexDef.Expression != nil || cmd.IndexDef.Type != nil) {
			Index(sb, cmd.IndexDef, depth+1)
		} else if cmd.Index != "" {
			fmt.Fprintf(sb, "%s Identifier %s\n", indent, cmd.Index)
		}
		// AFTER clause
		if cmd.AfterIndex != "" {
			fmt.Fprintf(sb, "%s Identifier %s\n", indent, cmd.AfterIndex)
		}
	case ast.AlterDropIndex, ast.AlterClearIndex:
		if cmd.Index != "" {
			fmt.Fprintf(sb, "%s Identifier %s\n", indent, cmd.Index)
		}
		explainAlterPartition(sb, cmd, indent, depth)
	case ast.AlterMaterializeIndex:
		if cmd.Index != "" {
			fmt.Fprintf(sb, "%s Identifier %s\n", indent, cmd.Index)
		}
		explainAlterPartition(sb, cmd, indent, depth)
	case ast.AlterMaterializeColumn:
		if cmd.ColumnName != "" {
			fmt.Fprintf(sb, "%s Identifier %s\n", indent, cmd.ColumnName)
		}
		explainAlterPartition(sb, cmd, indent, depth)
	case ast.AlterExecuteCommand:
		if len(cmd.ExecuteArgs) > 0 {
			fmt.Fprintf(sb, "%s ExpressionList (children %d)\n", indent, len(cmd.ExecuteArgs))
			for _, a := range cmd.ExecuteArgs {
				Node(sb, a, depth+2)
			}
		} else {
			fmt.Fprintf(sb, "%s ExpressionList\n", indent)
		}
	case ast.AlterAddConstraint, ast.AlterModifyConstraint:
		if cmd.Constraint != nil {
			if cmd.Constraint.Expression != nil {
				fmt.Fprintf(sb, "%s Constraint (children 1)\n", indent)
				Node(sb, cmd.Constraint.Expression, depth+2)
			} else {
				fmt.Fprintf(sb, "%s Constraint\n", indent)
			}
		}
	case ast.AlterDropConstraint:
		if cmd.ConstraintName != "" {
			fmt.Fprintf(sb, "%s Identifier %s\n", indent, cmd.ConstraintName)
		}
	case ast.AlterModifyTTL:
		if cmd.TTL != nil && len(cmd.TTL.Elements) > 0 {
			// TTL is wrapped in ExpressionList and TTLElement
			fmt.Fprintf(sb, "%s ExpressionList (children %d)\n", indent, len(cmd.TTL.Elements))
			for _, elem := range cmd.TTL.Elements {
				// Count children: 1 for Expr, +1 for Where if present
				ttlChildren := 1
				if elem.Where != nil {
					ttlChildren++
				}
				fmt.Fprintf(sb, "%s  TTLElement (children %d)\n", indent, ttlChildren)
				Node(sb, elem.Expr, depth+3)
				if elem.Where != nil {
					Node(sb, elem.Where, depth+3)
				}
			}
		} else if cmd.TTL != nil && cmd.TTL.Expression != nil {
			// Fallback for backward compatibility (Expression/Expressions fields)
			ttlCount := 1 + len(cmd.TTL.Expressions)
			fmt.Fprintf(sb, "%s ExpressionList (children %d)\n", indent, ttlCount)
			fmt.Fprintf(sb, "%s  TTLElement (children 1)\n", indent)
			Node(sb, cmd.TTL.Expression, depth+3)
			for _, expr := range cmd.TTL.Expressions {
				fmt.Fprintf(sb, "%s  TTLElement (children 1)\n", indent)
				Node(sb, expr, depth+3)
			}
		}
	case ast.AlterModifySetting:
		fmt.Fprintf(sb, "%s Set\n", indent)
	case ast.AlterDropPartition, ast.AlterDropDetachedPartition, ast.AlterDetachPartition, ast.AlterAttachPartition,
		ast.AlterReplacePartition, ast.AlterFetchPartition, ast.AlterMovePartition, ast.AlterFreezePartition, ast.AlterApplyPatches, ast.AlterApplyDeletedMask, ast.AlterRewriteParts:
		explainAlterPartition(sb, cmd, indent, depth)
	case ast.AlterFreeze:
		// No children
	case ast.AlterDeleteWhere:
		explainAlterPartition(sb, cmd, indent, depth)
		if cmd.Where != nil {
			Node(sb, cmd.Where, depth+1)
		}
	case ast.AlterUpdate:
		explainAlterPartition(sb, cmd, indent, depth)
		if cmd.Where != nil {
			Node(sb, cmd.Where, depth+1)
		}
		if len(cmd.Assignments) > 0 {
			fmt.Fprintf(sb, "%s ExpressionList (children %d)\n", indent, len(cmd.Assignments))
			for _, assign := range cmd.Assignments {
				fmt.Fprintf(sb, "%s  Assignment %s (children 1)\n", indent, assign.Column)
				Node(sb, assign.Value, depth+3)
			}
		}
	case ast.AlterAddProjection, ast.AlterModifyProjection:
		if cmd.Projection != nil {
			explainProjection(sb, cmd.Projection, indent+" ", depth+1)
		}
	case ast.AlterDropProjection, ast.AlterMaterializeProjection, ast.AlterClearProjection:
		if cmd.ProjectionName != "" {
			fmt.Fprintf(sb, "%s Identifier %s\n", indent, cmd.ProjectionName)
		}
	case ast.AlterAddStatistics, ast.AlterModifyStatistics:
		explainStatisticsCommand(sb, cmd, indent, depth)
	case ast.AlterDropStatistics, ast.AlterClearStatistics, ast.AlterMaterializeStatistics:
		explainStatisticsCommand(sb, cmd, indent, depth)
	case ast.AlterModifySQLSecurity:
		fmt.Fprintf(sb, "%s View SQL Security\n", indent)
	case ast.AlterModifyOrderBy:
		// When there are multiple expressions, wrap them in a tuple function
		if len(cmd.OrderByExpr) > 1 {
			fmt.Fprintf(sb, "%s Function tuple (children 1)\n", indent)
			fmt.Fprintf(sb, "%s  ExpressionList (children %d)\n", indent, len(cmd.OrderByExpr))
			for _, expr := range cmd.OrderByExpr {
				Node(sb, expr, depth+3)
			}
		} else {
			// Single expression - output directly
			for _, expr := range cmd.OrderByExpr {
				Node(sb, expr, depth+1)
			}
		}
	case ast.AlterModifySampleBy:
		// Single expression - output directly
		if cmd.SampleByExpr != nil {
			Node(sb, cmd.SampleByExpr, depth+1)
		}
	case ast.AlterModifyRefresh:
		if cmd.Refresh != nil {
			explainRefreshStrategy(sb, cmd.Refresh, strings.Repeat(" ", depth))
		}
	case ast.AlterModifyQuery:
		// MODIFY QUERY: output the SELECT statement
		if cmd.Query != nil {
			constructionDisabled++
			Node(sb, cmd.Query, depth+1)
			constructionDisabled--
		}
	case ast.AlterResetSetting:
		// RESET SETTING outputs ExpressionList with Identifier children
		if len(cmd.ResetSettings) > 0 {
			fmt.Fprintf(sb, "%s ExpressionList (children %d)\n", indent, len(cmd.ResetSettings))
			for _, name := range cmd.ResetSettings {
				fmt.Fprintf(sb, "%s  Identifier %s\n", indent, name)
			}
		}
	default:
		if cmd.Partition != nil {
			Node(sb, cmd.Partition, depth+1)
		}
	}
}

func explainProjection(sb *strings.Builder, p *ast.Projection, indent string, depth int) {
	children := 0
	if p.Select != nil {
		children++
	}
	if p.IndexExpr != nil {
		children++
	}
	if p.IndexType != nil {
		children++
	}
	if len(p.Settings) > 0 {
		children++
	}
	fmt.Fprintf(sb, "%sProjection (children %d)\n", indent, children)
	if p.Select != nil {
		explainProjectionSelectQuery(sb, p.Select, indent+" ", depth+1)
	}
	if p.IndexExpr != nil {
		fmt.Fprintf(sb, "%s ExpressionList (children 1)\n", indent)
		Node(sb, p.IndexExpr, depth+2)
	}
	if t := p.IndexType; t != nil {
		switch {
		case len(t.Arguments) > 0:
			fmt.Fprintf(sb, "%s Function %s (children 1)\n", indent, t.Name)
			fmt.Fprintf(sb, "%s  ExpressionList (children %d)\n", indent, len(t.Arguments))
			for _, a := range t.Arguments {
				Node(sb, a, depth+3)
			}
		case p.IndexTypeHasParentheses:
			fmt.Fprintf(sb, "%s Function %s (children 1)\n", indent, t.Name)
			fmt.Fprintf(sb, "%s  ExpressionList\n", indent)
		default:
			fmt.Fprintf(sb, "%s Function %s\n", indent, t.Name)
		}
	}
	if len(p.Settings) > 0 {
		fmt.Fprintf(sb, "%s Set\n", indent)
	}
}

func explainProjectionSelectQuery(sb *strings.Builder, q *ast.ProjectionSelectQuery, indent string, depth int) {
	children := 0
	if len(q.With) > 0 {
		children++
	}
	if len(q.Columns) > 0 {
		children++
	}
	if q.Where != nil {
		children++
	}
	if len(q.OrderBy) > 0 {
		children++
	}
	if len(q.GroupBy) > 0 {
		children++
	}
	fmt.Fprintf(sb, "%sProjectionSelectQuery (children %d)\n", indent, children)
	// Output WITH clause first
	if len(q.With) > 0 {
		fmt.Fprintf(sb, "%s ExpressionList (children %d)\n", indent, len(q.With))
		for _, w := range q.With {
			Node(sb, w, depth+2)
		}
	}
	if len(q.Columns) > 0 {
		fmt.Fprintf(sb, "%s ExpressionList (children %d)\n", indent, len(q.Columns))
		for _, col := range q.Columns {
			Node(sb, col, depth+2)
		}
	}
	if q.Where != nil {
		Node(sb, q.Where, depth+1)
	}
	// GROUP BY comes before ORDER BY in projection output
	if len(q.GroupBy) > 0 {
		fmt.Fprintf(sb, "%s ExpressionList (children %d)\n", indent, len(q.GroupBy))
		for _, expr := range q.GroupBy {
			Node(sb, expr, depth+2)
		}
	}
	if len(q.OrderBy) > 0 {
		if len(q.OrderBy) == 1 {
			// Single column: just output as Identifier
			Node(sb, q.OrderBy[0], depth+1)
		} else {
			// Multiple columns: wrap in Function tuple
			fmt.Fprintf(sb, "%s Function tuple (children 1)\n", indent)
			fmt.Fprintf(sb, "%s  ExpressionList (children %d)\n", indent, len(q.OrderBy))
			for _, col := range q.OrderBy {
				Node(sb, col, depth+3)
			}
		}
	}
}

func explainStatisticsCommand(sb *strings.Builder, cmd *ast.AlterCommand, indent string, depth int) {
	// Stat node has 1 child (columns only) or 2 children (columns + types)
	statChildren := 0
	if len(cmd.StatisticsColumns) > 0 {
		statChildren++
	}
	if len(cmd.StatisticsTypes) > 0 {
		statChildren++
	}

	if statChildren == 0 {
		return
	}
	fmt.Fprintf(sb, "%s Stat (children %d)\n", indent, statChildren)

	// First: column names as ExpressionList of Identifiers
	if len(cmd.StatisticsColumns) > 0 {
		fmt.Fprintf(sb, "%s  ExpressionList (children %d)\n", indent, len(cmd.StatisticsColumns))
		for _, col := range cmd.StatisticsColumns {
			fmt.Fprintf(sb, "%s   Identifier %s\n", indent, col)
		}
	}

	// Second: statistics types as ExpressionList of Functions
	if len(cmd.StatisticsTypes) > 0 {
		fmt.Fprintf(sb, "%s  ExpressionList (children %d)\n", indent, len(cmd.StatisticsTypes))
		for _, t := range cmd.StatisticsTypes {
			explainStatisticsTypeFunction(sb, t, indent+"   ", depth+3)
		}
	}
}

func explainStatisticsTypeFunction(sb *strings.Builder, fn *ast.FunctionCall, indent string, depth int) {
	// Statistics type functions always have (children 1) even if no actual arguments
	// because ClickHouse shows them with an empty ExpressionList
	if len(fn.Arguments) == 0 {
		fmt.Fprintf(sb, "%sFunction %s\n", indent, fn.Name)
	} else {
		fmt.Fprintf(sb, "%sFunction %s (children 1)\n", indent, fn.Name)
		fmt.Fprintf(sb, "%s ExpressionList (children %d)\n", indent, len(fn.Arguments))
		for _, arg := range fn.Arguments {
			Node(sb, arg, depth+2)
		}
	}
}

func countAlterCommandChildren(cmd *ast.AlterCommand) int {
	children := 0
	switch cmd.Type {
	case ast.AlterAddColumn, ast.AlterModifyColumn:
		if cmd.Column != nil {
			children++
		}
		if cmd.AfterColumn != "" {
			children++
		}
		// For MODIFY COLUMN ... MODIFY SETTING
		if len(cmd.Settings) > 0 {
			children++
		}
		// For MODIFY COLUMN ... RESET SETTING
		if len(cmd.ResetSettings) > 0 {
			children++
		}
	case ast.AlterDropColumn:
		if cmd.ColumnName != "" {
			children++
		}
	case ast.AlterCommentColumn:
		if cmd.ColumnName != "" {
			children++
		}
		if cmd.Comment != "" {
			children++
		}
	case ast.AlterModifyComment:
		if cmd.Comment != "" {
			children++
		}
	case ast.AlterRenameColumn:
		if cmd.ColumnName != "" {
			children++
		}
		if cmd.NewName != "" {
			children++
		}
	case ast.AlterClearColumn:
		if cmd.ColumnName != "" {
			children++
		}
		if cmd.Partition != nil {
			children++
		}
	case ast.AlterAddIndex:
		// ADD INDEX with IndexDef has 1 child (the Index node)
		if cmd.IndexDef != nil && (cmd.IndexDef.Expression != nil || cmd.IndexDef.Type != nil) {
			children = 1
		} else if cmd.Index != "" {
			children++
		}
		// AFTER clause adds another child
		if cmd.AfterIndex != "" {
			children++
		}
	case ast.AlterDropIndex, ast.AlterClearIndex:
		if cmd.Index != "" {
			children++
		}
		if cmd.Partition != nil {
			children++
		}
	case ast.AlterMaterializeIndex:
		if cmd.Index != "" {
			children++
		}
		// MATERIALIZE INDEX can have IN PARTITION or IN PARTITION ID clause
		if cmd.Partition != nil {
			children++
		}
	case ast.AlterMaterializeColumn:
		if cmd.ColumnName != "" {
			children++
		}
		if cmd.Partition != nil {
			children++
		}
	case ast.AlterExecuteCommand:
		children = 1
	case ast.AlterAddConstraint, ast.AlterModifyConstraint:
		if cmd.Constraint != nil {
			children++
		}
	case ast.AlterDropConstraint:
		if cmd.ConstraintName != "" {
			children++
		}
	case ast.AlterModifyTTL:
		if cmd.TTL != nil && cmd.TTL.Expression != nil {
			children++
		}
	case ast.AlterModifySetting:
		children = 1
	case ast.AlterDropPartition, ast.AlterDropDetachedPartition, ast.AlterDetachPartition, ast.AlterAttachPartition,
		ast.AlterReplacePartition, ast.AlterFetchPartition, ast.AlterMovePartition, ast.AlterFreezePartition, ast.AlterApplyPatches, ast.AlterApplyDeletedMask, ast.AlterRewriteParts:
		if cmd.Partition != nil {
			children++
		}
	case ast.AlterFreeze:
		// No children
	case ast.AlterDeleteWhere:
		if cmd.Partition != nil {
			children++
		}
		if cmd.Where != nil {
			children++
		}
	case ast.AlterUpdate:
		if cmd.Partition != nil {
			children++
		}
		if len(cmd.Assignments) > 0 {
			children++
		}
		if cmd.Where != nil {
			children++
		}
	case ast.AlterAddProjection, ast.AlterModifyProjection:
		if cmd.Projection != nil {
			children++
		}
	case ast.AlterDropProjection, ast.AlterMaterializeProjection, ast.AlterClearProjection:
		if cmd.ProjectionName != "" {
			children++
		}
	case ast.AlterAddStatistics, ast.AlterModifyStatistics:
		// Statistics commands with TYPE have one child (Stat node)
		if len(cmd.StatisticsColumns) > 0 || len(cmd.StatisticsTypes) > 0 {
			children = 1
		}
	case ast.AlterDropStatistics, ast.AlterClearStatistics, ast.AlterMaterializeStatistics:
		// Statistics commands without TYPE have one child (Stat node with just columns)
		if len(cmd.StatisticsColumns) > 0 {
			children = 1
		}
	case ast.AlterModifySQLSecurity:
		children = 1
	case ast.AlterModifyOrderBy:
		// MODIFY ORDER BY: multiple expressions wrapped in tuple (1 child), single expression (1 child)
		if len(cmd.OrderByExpr) > 0 {
			children = 1
		}
	case ast.AlterModifySampleBy:
		// MODIFY SAMPLE BY: single expression (1 child)
		if cmd.SampleByExpr != nil {
			children = 1
		}
	case ast.AlterModifyRefresh:
		if cmd.Refresh != nil {
			children = 1
		}
	case ast.AlterModifyQuery:
		// MODIFY QUERY: SELECT statement (1 child)
		if cmd.Query != nil {
			children = 1
		}
	case ast.AlterResetSetting:
		// RESET SETTING: ExpressionList with setting names (1 child)
		if len(cmd.ResetSettings) > 0 {
			children = 1
		}
	default:
		if cmd.Partition != nil {
			children++
		}
	}
	return children
}

func explainOptimizeQuery(sb *strings.Builder, n *ast.OptimizeQuery, indent string, depth int) {
	if n == nil {
		fmt.Fprintf(sb, "%s*ast.OptimizeQuery\n", indent)
		return
	}

	name := n.Table
	if n.Final {
		name += "_final"
	}
	if n.Dedupe {
		name += "_deduplicate"
	}
	if n.Cleanup {
		name += "_cleanup"
	}
	if n.DryRun {
		name += "_dry_run"
	}
	if n.Manifest {
		name += "_manifest"
	}

	hasSettings := len(n.Settings) > 0
	children := 1 // identifier
	if n.Database != "" {
		children++ // extra identifier for database
	}
	if n.Partition != nil {
		children++
	}
	if len(n.DryRunParts) > 0 {
		children++
	}
	if hasSettings {
		children++
	}
	if n.Format != "" {
		children++
	}

	if n.Database != "" {
		// Database-qualified: OptimizeQuery db table (children N)
		fmt.Fprintf(sb, "%sOptimizeQuery %s %s (children %d)\n", indent, n.Database, name, children)
	} else {
		fmt.Fprintf(sb, "%sOptimizeQuery  %s (children %d)\n", indent, name, children)
	}
	if n.Partition != nil {
		// PARTITION ALL is shown as Partition_ID (empty) in EXPLAIN AST
		if ident, ok := n.Partition.(*ast.Identifier); ok && strings.ToUpper(ident.Name()) == "ALL" {
			fmt.Fprintf(sb, "%s Partition_ID \n", indent)
		} else if n.PartitionByID {
			// PARTITION ID 'value' is shown as Partition_ID Literal_'value' (children 1)
			if lit, ok := n.Partition.(*ast.Literal); ok {
				fmt.Fprintf(sb, "%s Partition_ID Literal_\\'%s\\' (children 1)\n", indent, lit.Value)
				Node(sb, n.Partition, depth+2)
			} else {
				fmt.Fprintf(sb, "%s Partition_ID (children 1)\n", indent)
				Node(sb, n.Partition, depth+2)
			}
		} else {
			fmt.Fprintf(sb, "%s Partition (children 1)\n", indent)
			Node(sb, n.Partition, depth+2)
		}
	}
	if len(n.DryRunParts) > 0 {
		fmt.Fprintf(sb, "%s ExpressionList (children %d)\n", indent, len(n.DryRunParts))
		for _, part := range n.DryRunParts {
			Node(sb, part, depth+2)
		}
	}
	if n.Database != "" {
		fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.Database)
	}
	fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.Table)
	if n.Format != "" {
		fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.Format)
	}
	if hasSettings {
		fmt.Fprintf(sb, "%s Set\n", indent)
	}
}

func explainTruncateQuery(sb *strings.Builder, n *ast.TruncateQuery, indent string) {
	if n == nil {
		fmt.Fprintf(sb, "%s*ast.TruncateQuery\n", indent)
		return
	}

	// Count children (table identifiers + settings)
	hasSettings := len(n.Settings) > 0

	if n.Database != "" {
		// Database-qualified: TruncateQuery db table (children 2 or 3)
		children := 2
		if hasSettings {
			children++
		}
		fmt.Fprintf(sb, "%sTruncateQuery %s %s (children %d)\n", indent, n.Database, n.Table, children)
		fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.Database)
		fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.Table)
	} else {
		children := 1
		if hasSettings {
			children++
		}
		// TRUNCATE DATABASE has different spacing than TRUNCATE TABLE
		if n.TruncateDatabase {
			fmt.Fprintf(sb, "%sTruncateQuery %s  (children %d)\n", indent, n.Table, children)
		} else {
			fmt.Fprintf(sb, "%sTruncateQuery  %s (children %d)\n", indent, n.Table, children)
		}
		fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.Table)
	}
	if hasSettings {
		fmt.Fprintf(sb, "%s Set\n", indent)
	}
}

func explainDeleteQuery(sb *strings.Builder, n *ast.DeleteQuery, indent string, depth int) {
	if n == nil {
		fmt.Fprintf(sb, "%s*ast.DeleteQuery\n", indent)
		return
	}

	// Count children: Partition + Where expression + table identifier + settings
	children := 1 // table identifier
	if n.Database != "" {
		children++
	}
	if n.Partition != nil {
		children++
	}
	if n.Where != nil {
		children++
	}
	if len(n.Settings) > 0 {
		children++
	}

	fmt.Fprintf(sb, "%sDeleteQuery %s %s (children %d)\n", indent, n.Database, n.Table, children)
	// Output order: Partition, Where, Table identifier, Settings
	if n.Partition != nil {
		fmt.Fprintf(sb, "%s Partition (children 1)\n", indent)
		Node(sb, n.Partition, depth+2)
	}
	if n.Where != nil {
		Node(sb, n.Where, depth+1)
	}
	if n.Database != "" {
		fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.Database)
	}
	fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.Table)
	if len(n.Settings) > 0 {
		fmt.Fprintf(sb, "%s Set\n", indent)
	}
}

func explainKillQuery(sb *strings.Builder, n *ast.KillQuery, indent string, depth int) {
	if n == nil {
		fmt.Fprintf(sb, "%s*ast.KillQuery\n", indent)
		return
	}

	// Build the header in ClickHouse format:
	// KillQueryQuery Function_and ASYNC (children 2)
	// The function name uses underscore instead of space
	funcName := ""
	if n.Where != nil {
		switch expr := n.Where.(type) {
		case *ast.BinaryExpr:
			// Map operators to function names
			opName := strings.ToLower(expr.Op)
			switch opName {
			case "=":
				opName = "equals"
			case "!=", "<>":
				opName = "notEquals"
			case "<":
				opName = "less"
			case "<=":
				opName = "lessOrEquals"
			case ">":
				opName = "greater"
			case ">=":
				opName = "greaterOrEquals"
			}
			funcName = "Function_" + opName
		case *ast.FunctionCall:
			funcName = "Function_" + expr.Name
		case *ast.Literal:
			funcName = "Literal_" + FormatLiteral(expr)
		default:
			funcName = "Function"
		}
	}

	mode := "ASYNC"
	if n.Sync {
		mode = "SYNC"
	}
	// TEST is not part of the node ID

	// Count children: WHERE expression + FORMAT identifier + Settings
	children := 0
	if n.Where != nil {
		children++
	}
	if n.Format != "" {
		children++
	}
	if len(n.Settings) > 0 {
		children++
	}

	// Header: KillQueryQuery Function_xxx MODE (children N)
	if funcName != "" {
		fmt.Fprintf(sb, "%sKillQueryQuery %s %s (children %d)\n", indent, funcName, mode, children)
	} else {
		fmt.Fprintf(sb, "%sKillQueryQuery %s (children %d)\n", indent, mode, children)
	}

	// Output WHERE expression
	if n.Where != nil {
		Node(sb, n.Where, depth+1)
	}

	// Output FORMAT as Identifier
	if n.Format != "" {
		fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.Format)
	}

	// Output Settings
	if len(n.Settings) > 0 {
		fmt.Fprintf(sb, "%s Set\n", indent)
	}
}

func explainCheckQuery(sb *strings.Builder, n *ast.CheckQuery, indent string) {
	if n == nil {
		fmt.Fprintf(sb, "%s*ast.CheckQuery\n", indent)
		return
	}

	if n.Database != "" {
		// Database-qualified: CheckQuery db table (children N)
		children := 2 // database + table identifiers
		if n.Format != "" {
			children++
		}
		if len(n.Settings) > 0 {
			children++
		}
		fmt.Fprintf(sb, "%sCheckQuery %s %s (children %d)\n", indent, n.Database, n.Table, children)
		fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.Database)
		fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.Table)
		if n.Format != "" {
			fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.Format)
		}
		if len(n.Settings) > 0 {
			fmt.Fprintf(sb, "%s Set\n", indent)
		}
	} else {
		children := 1 // table identifier
		if n.Format != "" {
			children++
		}
		if len(n.Settings) > 0 {
			children++
		}
		fmt.Fprintf(sb, "%sCheckQuery  %s (children %d)\n", indent, n.Table, children)
		fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.Table)
		if n.Format != "" {
			fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.Format)
		}
		if len(n.Settings) > 0 {
			fmt.Fprintf(sb, "%s Set\n", indent)
		}
	}
}

func explainCreateIndexQuery(sb *strings.Builder, n *ast.CreateIndexQuery, indent string, depth int) {
	if n == nil {
		fmt.Fprintf(sb, "%s*ast.CreateIndexQuery\n", indent)
		return
	}

	// CreateIndexQuery <db> <table>; the database adds a child
	children := 3
	if n.Database != "" {
		children = 4
	}
	name := "CreateIndexQuery"
	if n.Hypothetical {
		name = "CreateHypotheticalIndexQuery"
	}
	fmt.Fprintf(sb, "%s%s %s %s (children %d)\n", indent, name, n.Database, n.Table, children)

	// Child 1: Index name
	fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.IndexName)

	// Child 2: Index wrapper with columns and type
	// Index has 1 child for columns-only, 2 children if TYPE is specified
	indexChildren := 1
	if n.Type != "" {
		indexChildren = 2
	}
	fmt.Fprintf(sb, "%s Index (children %d)\n", indent, indexChildren)

	// Output columns based on whether they were parenthesized
	if n.ColumnsParenthesized {
		if len(n.Columns) == 1 {
			// Single column in parentheses: output as identifier (if it's an identifier)
			if ident, ok := n.Columns[0].(*ast.Identifier); ok {
				fmt.Fprintf(sb, "%s  Identifier %s\n", indent, ident.Name())
			} else {
				// Non-identifier single expression - output directly
				Node(sb, n.Columns[0], depth+2)
			}
		} else {
			// Multiple columns in parentheses: Function tuple of the columns
			// (ClickHouse 26; ASC/DESC modifiers are dropped)
			fmt.Fprintf(sb, "%s  Function tuple (children 1)\n", indent)
			fmt.Fprintf(sb, "%s   ExpressionList (children %d)\n", indent, len(n.Columns))
			for _, col := range n.Columns {
				Node(sb, col, depth+4)
			}
		}
	} else if len(n.Columns) == 1 {
		// Single unparenthesized expression: output directly
		Node(sb, n.Columns[0], depth+2)
	} else if len(n.Columns) > 0 {
		// Multiple columns - wrap in Function tuple with ExpressionList
		fmt.Fprintf(sb, "%s  Function tuple (children 1)\n", indent)
		fmt.Fprintf(sb, "%s   ExpressionList (children %d)\n", indent, len(n.Columns))
		for _, col := range n.Columns {
			Node(sb, col, depth+4)
		}
	} else {
		// No columns - empty Function tuple
		fmt.Fprintf(sb, "%s  Function tuple (children 1)\n", indent)
		fmt.Fprintf(sb, "%s   ExpressionList\n", indent)
	}

	// Output TYPE as Function; without parentheses it has no argument list
	if n.Type != "" {
		if !n.TypeHasParentheses {
			fmt.Fprintf(sb, "%s  Function %s\n", indent, n.Type)
		} else if len(n.TypeArguments) == 0 {
			fmt.Fprintf(sb, "%s  Function %s (children 1)\n", indent, n.Type)
			fmt.Fprintf(sb, "%s   ExpressionList\n", indent)
		} else {
			fmt.Fprintf(sb, "%s  Function %s (children 1)\n", indent, n.Type)
			fmt.Fprintf(sb, "%s   ExpressionList (children %d)\n", indent, len(n.TypeArguments))
			for _, arg := range n.TypeArguments {
				Node(sb, arg, depth+4)
			}
		}
	}

	// Remaining children: database (if any) and table name
	if n.Database != "" {
		fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.Database)
	}
	fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.Table)
}

func explainAssignment(sb *strings.Builder, n *ast.Assignment, indent string, depth int) {
	if n == nil {
		return
	}
	// Assignment col_name (children 1)
	fmt.Fprintf(sb, "%sAssignment %s (children 1)\n", indent, n.Column)
	if n.Value != nil {
		Node(sb, n.Value, depth+1)
	}
}

func explainUpdateQuery(sb *strings.Builder, n *ast.UpdateQuery, indent string, depth int) {
	if n == nil {
		fmt.Fprintf(sb, "%s*ast.UpdateQuery\n", indent)
		return
	}

	// Count children: always 3 (identifier, where condition, assignments)
	children := 3
	if len(n.Settings) > 0 {
		children++
	}
	if n.Database != "" {
		children++
	}

	// UpdateQuery with two spaces before table name
	if n.Database != "" {
		fmt.Fprintf(sb, "%sUpdateQuery %s %s (children %d)\n", indent, n.Database, n.Table, children)
		fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.Database)
	} else {
		fmt.Fprintf(sb, "%sUpdateQuery  %s (children %d)\n", indent, n.Table, children)
	}

	// Child 1: Table identifier
	fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.Table)

	// Child 2: WHERE condition
	if n.Where != nil {
		Node(sb, n.Where, depth+1)
	}

	// Child 3: Assignments wrapped in ExpressionList
	fmt.Fprintf(sb, "%s ExpressionList (children %d)\n", indent, len(n.Assignments))
	for _, assign := range n.Assignments {
		Node(sb, assign, depth+2)
	}
	if len(n.Settings) > 0 {
		fmt.Fprintf(sb, "%s Set\n", indent)
	}
}

func explainParallelWithQuery(sb *strings.Builder, n *ast.ParallelWithQuery, indent string, depth int) {
	if n == nil || len(n.Statements) == 0 {
		fmt.Fprintf(sb, "%sParallelWithQuery\n", indent)
		return
	}

	// Build the name from the first statement
	name := getParallelWithName(n.Statements[0])
	count := len(n.Statements)

	fmt.Fprintf(sb, "%sParallelWithQuery %d %s (children %d)\n", indent, count, name, count)

	for _, stmt := range n.Statements {
		Node(sb, stmt, depth+1)
	}
}

func getParallelWithName(stmt ast.Statement) string {
	switch s := stmt.(type) {
	case *ast.DropQuery:
		tableName := ""
		if len(s.Tables) > 0 {
			if s.Tables[0].Table != "" {
				tableName = s.Tables[0].Table
			}
		}
		return "DropQuery__" + tableName
	case *ast.CreateQuery:
		return "CreateQuery_" + s.Table
	case *ast.InsertQuery:
		return "InsertQuery__"
	default:
		// getID('_') matches the EXPLAIN header with spaces as separators
		var tmp strings.Builder
		Node(&tmp, stmt, 0)
		line, _, _ := strings.Cut(tmp.String(), "\n")
		if i := strings.Index(line, " (children "); i >= 0 {
			line = line[:i]
		}
		if line == "" {
			return "Statement"
		}
		return strings.ReplaceAll(line, " ", "_")
	}
}

// explainAlterPartition prints the PARTITION / PARTITION ID / PART clause of an
// ALTER command, if present.
func explainAlterPartition(sb *strings.Builder, cmd *ast.AlterCommand, indent string, depth int) {
	if cmd.Partition == nil {
		return
	}
	if ident, ok := cmd.Partition.(*ast.Identifier); ok && strings.ToUpper(ident.Name()) == "ALL" {
		// PARTITION ALL is shown as Partition_ID (empty)
		fmt.Fprintf(sb, "%s Partition_ID \n", indent)
		return
	}
	if cmd.PartitionIsID {
		if lit, ok := cmd.Partition.(*ast.Literal); ok {
			fmt.Fprintf(sb, "%s Partition_ID Literal_\\'%s\\' (children 1)\n", indent, lit.Value)
		} else {
			fmt.Fprintf(sb, "%s Partition_ID (children 1)\n", indent)
		}
		Node(sb, cmd.Partition, depth+2)
		return
	}
	if cmd.IsPart {
		// PART expressions are output directly without a Partition wrapper
		Node(sb, cmd.Partition, depth+1)
		return
	}
	fmt.Fprintf(sb, "%s Partition (children 1)\n", indent)
	Node(sb, cmd.Partition, depth+2)
}

// explainStorageKey prints a PRIMARY KEY or UNIQUE KEY storage expression.
func explainStorageKey(sb *strings.Builder, keys []ast.Expression, storageIndent string, storageChildDepth int) {
	if len(keys) > 0 {
		if len(keys) == 1 {
			if ident, ok := keys[0].(*ast.Identifier); ok {
				fmt.Fprintf(sb, "%s Identifier %s\n", storageIndent, ident.Name())
			} else if lit, ok := keys[0].(*ast.Literal); ok && lit.Type == ast.LiteralTuple {
				// Handle tuple literal (including empty tuple from PRIMARY KEY ())
				exprs, _ := lit.Value.([]ast.Expression)
				fmt.Fprintf(sb, "%s Function tuple (children %d)\n", storageIndent, 1)
				if len(exprs) > 0 {
					fmt.Fprintf(sb, "%s  ExpressionList (children %d)\n", storageIndent, len(exprs))
					for _, e := range exprs {
						Node(sb, e, storageChildDepth+2)
					}
				} else {
					fmt.Fprintf(sb, "%s  ExpressionList\n", storageIndent)
				}
			} else {
				Node(sb, keys[0], storageChildDepth)
			}
		} else {
			fmt.Fprintf(sb, "%s Function tuple (children %d)\n", storageIndent, 1)
			fmt.Fprintf(sb, "%s  ExpressionList (children %d)\n", storageIndent, len(keys))
			for _, k := range keys {
				Node(sb, k, storageChildDepth+2)
			}
		}
	}
}

// moveInlinePrimaryKeyToStorage returns n with a PRIMARY KEY declared in the
// column list ("a T PRIMARY KEY" or "PRIMARY KEY (a, b)") moved to the storage
// PRIMARY KEY, as ClickHouse 26 does.
func moveInlinePrimaryKeyToStorage(n *ast.CreateQuery) *ast.CreateQuery {
	if len(n.PrimaryKey) > 0 {
		return n
	}
	var pk []ast.Expression
	var cols []string
	for _, col := range n.Columns {
		if col.PrimaryKey {
			cols = append(cols, col.Name)
		}
	}
	switch {
	case len(cols) > 0:
		exprs := make([]ast.Expression, len(cols))
		for i, c := range cols {
			exprs[i] = &ast.Identifier{Parts: []string{c}}
		}
		pk = []ast.Expression{&ast.Literal{Type: ast.LiteralTuple, Value: exprs}}
	case n.HasEmptyColumnsPrimaryKey:
		pk = []ast.Expression{&ast.Literal{Type: ast.LiteralTuple, Value: []ast.Expression{}}}
	case len(n.ColumnsPrimaryKey) == 1:
		pk = n.ColumnsPrimaryKey
	case len(n.ColumnsPrimaryKey) > 1:
		pk = []ast.Expression{&ast.Literal{Type: ast.LiteralTuple, Value: n.ColumnsPrimaryKey}}
	default:
		return n
	}
	c := *n
	c.PrimaryKey = pk
	c.ColumnsPrimaryKey = nil
	c.HasEmptyColumnsPrimaryKey = false
	c.Columns = make([]*ast.ColumnDeclaration, len(n.Columns))
	for i, col := range n.Columns {
		cc := *col
		cc.PrimaryKey = false
		c.Columns[i] = &cc
	}
	return &c
}

// explainCreateWasmFunction prints CREATE FUNCTION ... LANGUAGE WASM. The
// children are the name, arguments, return type, module, source function,
// module hash and ABI.
func explainCreateWasmFunction(sb *strings.Builder, n *ast.CreateQuery, indent string, depth int) {
	w := n.Wasm
	children := 1
	if w.HasArguments {
		children++
	}
	if w.Returns != nil {
		children++
	}
	for _, lit := range []*ast.Literal{w.Module, w.SourceFunction, w.Hash} {
		if lit != nil {
			children++
		}
	}
	if w.Abi != "" {
		children++
	}
	fmt.Fprintf(sb, "%sCreateWasmFunctionQuery %s (children %d)\n", indent, n.FunctionName, children)
	fmt.Fprintf(sb, "%s Identifier %s\n", indent, n.FunctionName)
	if w.HasArguments {
		if len(w.Arguments) > 0 {
			fmt.Fprintf(sb, "%s ExpressionList (children %d)\n", indent, len(w.Arguments))
			for _, arg := range w.Arguments {
				Node(sb, arg, depth+2)
			}
		} else {
			fmt.Fprintf(sb, "%s ExpressionList\n", indent)
		}
	}
	if w.Returns != nil {
		Node(sb, w.Returns, depth+1)
	}
	for _, lit := range []*ast.Literal{w.Module, w.SourceFunction, w.Hash} {
		if lit != nil {
			Node(sb, lit, depth+1)
		}
	}
	if w.Abi != "" {
		fmt.Fprintf(sb, "%s Identifier %s\n", indent, w.Abi)
	}
}

// explainTimeSeriesTargets prints the ViewTargets of a TimeSeries table: only
// inner engines (as a Storage definition) and inner columns have children.
func explainTimeSeriesTargets(sb *strings.Builder, targets []*ast.TimeSeriesTarget, indent string, depth int) {
	children := 0
	for _, t := range targets {
		if t.Storage != nil || len(t.Columns) > 0 {
			children++
		}
	}
	if children == 0 {
		fmt.Fprintf(sb, "%sViewTargets\n", indent)
		return
	}
	fmt.Fprintf(sb, "%sViewTargets (children %d)\n", indent, children)
	for _, t := range targets {
		if t.Storage != nil {
			// Render the inner engine as a table and keep only its Storage definition
			var tmp strings.Builder
			t.Storage.Table = "x"
			Node(&tmp, t.Storage, depth)
			lines := strings.Split(strings.TrimRight(tmp.String(), "\n"), "\n")
			for _, line := range lines[2:] {
				sb.WriteString(line)
				sb.WriteString("\n")
			}
		} else if len(t.Columns) > 0 {
			fmt.Fprintf(sb, "%s Columns definition (children 1)\n", indent)
			fmt.Fprintf(sb, "%s  ExpressionList (children %d)\n", indent, len(t.Columns))
			for _, col := range t.Columns {
				Column(sb, col, depth+3)
			}
		}
	}
}

func explainCreateUser(sb *strings.Builder, n *ast.CreateQuery, indent string) {
	children := 0
	if n.HasAuthenticationData {
		if len(n.AuthenticationValues) > 0 {
			children += len(n.AuthenticationValues)
		} else {
			children++
		}
	}
	// Without a password value, VALID UNTIL belongs to the authentication data
	authValidUntil := n.HasAuthenticationData && len(n.AuthenticationValues) == 0 && n.SSHKeyCount == 0 && n.UserValidUntil != nil
	if n.UserValidUntil != nil && !authValidUntil {
		children++
	}
	if children == 0 {
		fmt.Fprintf(sb, "%sCreateUserQuery\n", indent)
		return
	}
	fmt.Fprintf(sb, "%sCreateUserQuery (children %d)\n", indent, children)
	if n.HasAuthenticationData {
		if len(n.AuthenticationValues) > 0 {
			// Each authentication value is a separate AuthenticationData child
			for i, val := range n.AuthenticationValues {
				validUntil, hasValidUntil := n.AuthValidUntil[i]
				if hasValidUntil {
					fmt.Fprintf(sb, "%s AuthenticationData (children 2)\n", indent)
				} else {
					fmt.Fprintf(sb, "%s AuthenticationData (children 1)\n", indent)
				}
				fmt.Fprintf(sb, "%s  Literal \\'%s\\'\n", indent, escapeStringLiteral(val))
				if hasValidUntil {
					Node(sb, validUntil, len(indent)+2)
				}
			}
		} else if n.SSHKeyCount > 0 {
			// SSH key authentication - each key is a PublicSSHKey child
			fmt.Fprintf(sb, "%s AuthenticationData (children %d)\n", indent, n.SSHKeyCount)
			for i := 0; i < n.SSHKeyCount; i++ {
				fmt.Fprintf(sb, "%s  PublicSSHKey\n", indent)
			}
		} else if authValidUntil {
			fmt.Fprintf(sb, "%s AuthenticationData (children 1)\n", indent)
			Node(sb, n.UserValidUntil, len(indent)+2)
		} else {
			fmt.Fprintf(sb, "%s AuthenticationData\n", indent)
		}
	}
	if n.UserValidUntil != nil && !authValidUntil {
		Node(sb, n.UserValidUntil, len(indent)+1)
	}
}

// engineDropsQuerySettings reports whether a table engine has no settings of
// its own that share names with query settings, so query-level settings in
// its SETTINGS clause are dropped from the AST. Engines with overlapping
// settings (Distributed, Join, PostgreSQL, File, ...) keep them all.
func engineDropsQuerySettings(engine string) bool {
	if strings.HasSuffix(engine, "MergeTree") {
		return true
	}
	switch engine {
	case "Log", "TinyLog", "StripeLog", "Memory", "Null", "Kafka",
		"S3", "COSN", "OSS", "GCS", "AzureBlobStorage", "HDFS", "S3Queue", "AzureQueue":
		return true
	}
	return false
}

// engineKeepsSetting reports whether an engine's own settings include a name
// that is also a query-level setting.
func engineKeepsSetting(engine, name string) bool {
	switch engine {
	case "S3Queue", "AzureQueue":
		return name == "use_hive_partitioning" || formatSettingNames[name]
	case "S3", "COSN", "OSS", "GCS", "AzureBlobStorage", "HDFS", "Kafka":
		return formatSettingNames[name]
	}
	return false
}

// viewColumnAliases reports whether a view's column list only names columns.
func viewColumnAliases(n *ast.CreateQuery) bool {
	if n.View == "" || len(n.Columns) == 0 || len(n.Indexes) > 0 || len(n.Projections) > 0 || len(n.Constraints) > 0 {
		return false
	}
	for _, c := range n.Columns {
		if c.Type != nil || c.Default != nil || c.Codec != nil || c.TTL != nil || c.Comment != "" ||
			c.PrimaryKey || len(c.Statistics) > 0 || len(c.Settings) > 0 || c.Nullable != nil {
			return false
		}
	}
	return true
}

// attachEngineParams returns the ATTACH query's engine parameters with
// secrets hidden, as for CREATE.
func attachEngineParams(n *ast.AttachQuery) []ast.Expression {
	if n.Table == "" && n.Dictionary == "" {
		return maskDatabaseEngineSecrets(n.Engine.Name, n.Engine.Parameters)
	}
	return maskEngineSecrets(n.Engine.Name, n.Engine.Parameters)
}

// explainRefreshStrategy prints a REFRESH clause one level below indent.
func explainRefreshStrategy(sb *strings.Builder, n *ast.CreateQuery, indent string) {
	rc := 1
	if len(n.RefreshDependsOn) > 0 {
		rc++
	}
	if len(n.RefreshSettings) > 0 {
		rc++
	}
	fmt.Fprintf(sb, "%s Refresh strategy definition (children %d)\n", indent, rc)
	fmt.Fprintf(sb, "%s  TimeInterval\n", indent)
	if len(n.RefreshDependsOn) > 0 {
		fmt.Fprintf(sb, "%s  ExpressionList (children %d)\n", indent, len(n.RefreshDependsOn))
		for _, t := range n.RefreshDependsOn {
			explainTableIdentifier(sb, t, indent+"   ")
		}
	}
	if len(n.RefreshSettings) > 0 {
		fmt.Fprintf(sb, "%s  Set\n", indent)
	}
}
