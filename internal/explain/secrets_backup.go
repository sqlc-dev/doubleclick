package explain

import (
	"strings"

	"github.com/sqlc-dev/doubleclick/ast"
)

// Backup locators, database engines and bigquery, ported from
// FunctionSecretArgumentsFinder.cpp.

func credentialFreeBackupArity(name string) int {
	switch name {
	case "File", "Memory":
		return 1
	case "Disk":
		return 2
	case "Null":
		return 0
	}
	return -1
}

func isCredentialFreeBackupLocator(name string, args []ast.Expression) bool {
	arity := credentialFreeBackupArity(name)
	if arity < 0 || len(args) != arity {
		return false
	}
	for _, a := range args {
		if _, ok := argTryGetString(a, false); !ok {
			return false
		}
	}
	return true
}

func hasOnlyLiteralArguments(args []ast.Expression) bool {
	for _, a := range args {
		if !isLiteralLike(a) {
			return false
		}
	}
	return true
}

func (f *secretFinder) maskS3PositionalsFrom(positional []int, first int) {
	for i := first; i < len(positional); i++ {
		f.markSecret(positional[i], false)
	}
}

func (f *secretFinder) findBackupName() {
	switch f.name {
	case "S3":
		if f.isNamedCollectionName(0) {
			f.maskS3PositionalsFrom(f.classifyS3Arguments(1, true), 1)
			return
		}
		pos := f.classifyS3Arguments(0, true)
		f.maskS3UrlArgument(pos, 0)
		first := 1
		if len(pos) == 3 {
			first = 2
		}
		f.maskS3PositionalsFrom(pos, first)
	case "AzureBlobStorage":
		f.findAzureBlobStorageBackup()
	default:
		if !isCredentialFreeBackupLocator(f.name, f.args) {
			f.maskEveryArgument()
		}
	}
}

func (f *secretFinder) findAzureBlobStorageBackup() {
	if f.isNamedCollectionName(0) {
		if !f.azureCollectionArgumentsAreShowable(1, 1) {
			f.maskEveryArgument()
			return
		}
		if f.maskAzureConnectionString(-1, true, 1) {
			return
		}
		f.findSecretNamedArgument("account_key", 1)
		return
	}
	count := len(f.args)
	if (count != 3 && count != 5) || !hasOnlyLiteralArguments(f.args) {
		f.maskEveryArgument()
		return
	}
	value, ok := f.tryGetString(0, true)
	if count == 3 {
		if !ok || classifyAzureConnectionValue(value) == azureUnmaskable {
			f.maskEveryArgument()
			return
		}
		f.maskAzureConnectionString(0, false, 0)
		return
	}
	if !ok || classifyAzureConnectionValue(value) != azurePlainStorageAccountURL {
		f.maskEveryArgument()
		return
	}
	f.markSecret(4, false)
}

func (f *secretFinder) findDatabaseEngine() {
	var find func()
	switch f.name {
	case "MySQL", "PostgreSQL", "MaterializedPostgreSQL", "Remote", "RemoteSecure":
		find = func() { f.findPositionalAndNamed(3, mysqlSecretKeys) }
	case "S3", "DataLakeCatalog":
		find = f.findS3Database
	case "Backup":
		find = f.findBackupDatabase
	case "URL":
		find = func() { f.findURL(0) }
	default:
		return
	}
	f.classifyPositionalArguments(0)
	find()
}

func (f *secretFinder) findS3Database() {
	if f.isNamedCollectionName(0) {
		f.findS3NamedCollection(1)
		return
	}
	pos := f.classifyS3Arguments(0, false)
	f.maskS3UrlArgument(pos, 0)
	f.maskS3PositionalsFrom(pos, 2)
}

func newIdentifier(name string) *ast.Identifier {
	return &ast.Identifier{Parts: []string{name}}
}

func equalsCall(key, value ast.Expression) *ast.FunctionCall {
	return &ast.FunctionCall{Name: "equals", Arguments: []ast.Expression{key, value}}
}

func keyNode(orig ast.Expression, key string) ast.Expression {
	if id, ok := orig.(*ast.Identifier); ok {
		return id
	}
	return newIdentifier(key)
}

func (f *secretFinder) findBackupDatabase() {
	if len(f.args) != 2 || !isLiteralLike(f.args[0]) {
		f.maskEveryArgument()
		return
	}
	storage, ok := f.args[1].(*ast.FunctionCall)
	if !ok {
		f.replaceArg(1, stringLiteral(hiddenValue))
		return
	}
	if storage.Name != "S3" {
		if isCredentialFreeBackupLocator(storage.Name, storage.Arguments) {
			return
		}
		if strings.EqualFold(storage.Name, "COLUMNS") {
			// COLUMNS('[HIDDEN]') reparses as a matcher, which is hidden whole
			f.replaceArg(1, stringLiteral(hiddenValue))
			return
		}
		c := &ast.FunctionCall{Name: storage.Name}
		for range storage.Arguments {
			c.Arguments = append(c.Arguments, stringLiteral(hiddenValue))
		}
		f.replaceArg(1, c)
		return
	}
	nested := storage.Arguments
	if len(nested) == 0 {
		return
	}
	isNamedCollection := argIsIdentifier(nested[0])
	totalPositionals := 0
	for _, a := range nested {
		if name, args, ok := argFunction(a); ok && (name == "extra_credentials" || (name == "equals" && len(args) == 2)) {
			continue
		}
		totalPositionals++
	}
	firstHidden := 1
	if isNamedCollection || totalPositionals == 3 {
		firstHidden = 2
	}
	hidden := func() ast.Expression { return stringLiteral(hiddenValue) }
	out := &ast.FunctionCall{Name: "S3"}
	hasSecret := false
	slot := 0
	for _, a := range nested {
		name, args, isFn := argFunction(a)
		if isFn && name == "equals" && len(args) == 2 {
			key, ok := argTryGetString(args[0], true)
			if !ok {
				out.Arguments = append(out.Arguments, hidden())
				hasSecret = true
				continue
			}
			k := keyNode(args[0], key)
			if containsString(s3SecretKeys, key) {
				out.Arguments = append(out.Arguments, equalsCall(k, hidden()))
				hasSecret = true
			} else if v, ok := argTryGetString(args[1], true); ok {
				masked, changed := maskS3URICredentials(v)
				hasSecret = hasSecret || changed
				out.Arguments = append(out.Arguments, equalsCall(k, stringLiteral(masked)))
			} else if isLiteralLike(args[1]) {
				out.Arguments = append(out.Arguments, equalsCall(k, args[1]))
			} else {
				out.Arguments = append(out.Arguments, equalsCall(k, hidden()))
				hasSecret = true
			}
			continue
		}
		if isFn && name == "extra_credentials" && len(args) > 0 {
			m := &ast.FunctionCall{Name: "extra_credentials"}
			reconstructed := true
			for _, ca := range args {
				cn, cargs, ok := argFunction(ca)
				if !ok || cn != "equals" || len(cargs) != 2 {
					reconstructed = false
					break
				}
				ck, ok := argTryGetString(cargs[0], true)
				if !ok {
					reconstructed = false
					break
				}
				if cv, ok := argTryGetString(cargs[1], true); ok && ck == "role_arn" {
					m.Arguments = append(m.Arguments, equalsCall(keyNode(cargs[0], ck), stringLiteral(cv)))
				} else {
					m.Arguments = append(m.Arguments, equalsCall(keyNode(cargs[0], ck), hidden()))
				}
			}
			if reconstructed {
				out.Arguments = append(out.Arguments, m)
			} else {
				out.Arguments = append(out.Arguments, hidden())
			}
			hasSecret = true
			continue
		}
		s := slot
		slot++
		if s >= firstHidden {
			out.Arguments = append(out.Arguments, hidden())
			hasSecret = true
			continue
		}
		if argIsIdentifier(a) {
			out.Arguments = append(out.Arguments, a)
		} else if v, ok := argTryGetString(a, true); ok {
			masked, changed := maskS3URICredentials(v)
			hasSecret = hasSecret || changed
			out.Arguments = append(out.Arguments, stringLiteral(masked))
		} else {
			out.Arguments = append(out.Arguments, hidden())
			hasSecret = true
		}
	}
	if hasSecret {
		f.replaceArg(1, out)
	}
}

var bigQueryPlainKeys = []string{"project", "dataset", "table", "client_id", "billing_project", "base_url", "token_url"}
var bigQueryPositionalSlots = []string{"project", "dataset", "table", "access_token"}

func (f *secretFinder) findBigQuery() {
	start := 0
	if f.isNamedCollectionName(0) {
		start = 1
	}
	namedSlots := map[string]bool{}
	allKeysReadable := true
	for i := start; i < len(f.args); i++ {
		name, args, ok := argFunction(f.args[i])
		if !ok || name != "equals" {
			continue
		}
		key, ok := "", false
		if len(args) == 2 {
			key, ok = argTryGetString(args[0], true)
		}
		if !ok {
			allKeysReadable = false
			continue
		}
		if containsString(bigQueryPositionalSlots, key) {
			namedSlots[key] = true
		}
	}
	numPositional := 0
	for i := start; i < len(f.args); i++ {
		if isSettingsArg(f.args[i]) {
			continue
		}
		name, args, ok := argFunction(f.args[i])
		if ok && name == "equals" {
			key, ok := "", false
			if len(args) == 2 {
				key, ok = argTryGetString(args[0], true)
			}
			if !ok {
				f.markSecret(i, false)
			} else if !containsString(bigQueryPlainKeys, key) {
				f.markSecret(i, true)
			}
			continue
		}
		s := numPositional
		numPositional++
		if start == 1 || !allKeysReadable || s >= 3 || namedSlots[bigQueryPositionalSlots[s]] {
			f.markSecret(i, false)
		}
	}
}

func maskWith(name string, args []ast.Expression, find func(f *secretFinder)) ([]ast.Expression, bool) {
	if len(args) == 0 {
		return args, false
	}
	f := &secretFinder{name: name, args: args, res: secretResult{start: -1}}
	find(f)
	if !f.res.hasSecrets() {
		return args, false
	}
	return applySecretResult(name, args, &f.res), true
}

// maskBackupLocator returns the BACKUP/RESTORE locator with secrets hidden.
func maskBackupLocator(fn *ast.FunctionCall) *ast.FunctionCall {
	if fn == nil {
		return fn
	}
	args, changed := maskWith(fn.Name, fn.Arguments, (*secretFinder).findBackupName)
	if !changed {
		return fn
	}
	c := *fn
	c.Arguments = args
	return &c
}

// maskDatabaseEngineSecrets returns database engine parameters with secrets hidden.
func maskDatabaseEngineSecrets(name string, params []ast.Expression) []ast.Expression {
	args, _ := maskWith(name, params, (*secretFinder).findDatabaseEngine)
	return args
}
