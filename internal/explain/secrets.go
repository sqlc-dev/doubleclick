package explain

import (
	"strings"

	"github.com/sqlc-dev/doubleclick/ast"
)

// This file ports ClickHouse's FunctionSecretArgumentsFinder (src/Parsers/FunctionSecretArgumentsFinder.cpp)
// and the HideSecretArgumentsMatcher of InterpreterExplainQuery. Since 26.x, EXPLAIN AST replaces
// credentials passed to functions, table functions and table engines with '[HIDDEN]'.

const hiddenValue = "[HIDDEN]"

// settingsArg stands for a table function's SETTINGS clause, which ClickHouse
// keeps as the last argument (an ASTSetQuery).
var settingsArg ast.Expression = &ast.Literal{Type: ast.LiteralString, Value: "\x00settings"}

func isSettingsArg(e ast.Expression) bool { return e == settingsArg }

var (
	s3SecretKeys = []string{"secret_access_key", "session_token", "google_adc_client_secret",
		"google_adc_refresh_token", "external_id", "role_session_name"}
	passwordKey     = []string{"password"}
	mysqlSecretKeys = []string{"password", "ssl_ca_pem", "ssl_cert_pem", "ssl_key_pem", "sslrootcert_pem",
		"sslcert_pem", "sslkey_pem"}
	ytsaurusSecretKeys = []string{"oauth_token"}
	kafkaSecretKeys    = []string{"kafka_sasl_password"}
	natsSecretKeys     = []string{"nats_password", "nats_token", "nats_credential_file", "nats_credentials",
		"nats_server_list"}
	rabbitmqSecretKeys  = []string{"rabbitmq_password"}
	azureCollectionKeys = map[string]bool{"blob_path": true, "container": true, "format": true, "compression": true,
		"structure": true, "compression_method": true, "account_name": true, "account_key": true,
		"connection_string": true, "storage_account_url": true, "partition_strategy": true,
		"partition_columns_in_data_file": true, "client_id": true, "tenant_id": true}
)

func containsString(list []string, s string) bool {
	for _, x := range list {
		if x == s {
			return true
		}
	}
	return false
}

// secretResult mirrors FunctionSecretArgumentsFinder::Result.
type secretResult struct {
	start, count int
	areNamed     bool
	nestedMaps   []string
	replacement  string
	replaced     map[int]ast.Expression // argument index -> replacement node
	masked       map[int]bool           // argument index -> is a named key = value
}

func (r *secretResult) hasSecrets() bool {
	return r.count != 0 || len(r.nestedMaps) > 0 || len(r.replaced) > 0 || len(r.masked) > 0
}

type secretFinder struct {
	name string
	args []ast.Expression
	res  secretResult
}

// argFunction returns the function name and arguments of an argument, treating
// a = b as equals(a, b).
func argFunction(e ast.Expression) (string, []ast.Expression, bool) {
	if isSettingsArg(e) {
		return "", nil, false
	}
	switch n := e.(type) {
	case *ast.FunctionCall:
		return n.Name, n.Arguments, true
	case *ast.BinaryExpr:
		return OperatorToFunction(n.Op), []ast.Expression{n.Left, n.Right}, true
	}
	return "", nil, false
}

func isEqualsArg(e ast.Expression) bool {
	name, args, ok := argFunction(e)
	return ok && name == "equals" && len(args) == 2
}

func argTryGetString(e ast.Expression, allowIdentifier bool) (string, bool) {
	if isSettingsArg(e) {
		return "", false
	}
	switch n := e.(type) {
	case *ast.Literal:
		if n.Type == ast.LiteralString {
			s, _ := n.Value.(string)
			return s, true
		}
	case *ast.Identifier:
		if allowIdentifier {
			return n.Name(), true
		}
	}
	return "", false
}

func argIsLiteral(e ast.Expression) bool {
	if isSettingsArg(e) {
		return false
	}
	lit, ok := e.(*ast.Literal)
	if !ok {
		return false
	}
	// An array or tuple with non-literal elements is a function call in ClickHouse
	if elems, isList := lit.Value.([]ast.Expression); isList && (lit.Type == ast.LiteralArray || lit.Type == ast.LiteralTuple) {
		for _, el := range elems {
			if _, isLit := el.(*ast.Literal); isLit && !argIsLiteral(el) || !isLiteralLike(el) {
				return false
			}
		}
	}
	return true
}

func argIsIdentifier(e ast.Expression) bool {
	_, ok := e.(*ast.Identifier)
	return ok
}

func (f *secretFinder) markSecret(i int, named bool) {
	if i < 0 || i >= len(f.args) {
		return
	}
	if f.res.masked == nil {
		f.res.masked = map[int]bool{}
	}
	if prev, ok := f.res.masked[i]; ok {
		f.res.masked[i] = prev && named
	} else {
		f.res.masked[i] = named
	}
}

func (f *secretFinder) replaceArg(i int, e ast.Expression) {
	if f.res.replaced == nil {
		f.res.replaced = map[int]ast.Expression{}
	}
	f.res.replaced[i] = e
}

func stringLiteral(s string) *ast.Literal {
	return &ast.Literal{Type: ast.LiteralString, Value: s}
}

// replaceNamedValue replaces the value of the key = value argument i.
func (f *secretFinder) replaceNamedValue(i int, value string) {
	if b, ok := f.args[i].(*ast.BinaryExpr); ok {
		c := *b
		c.Right = stringLiteral(value)
		f.replaceArg(i, &c)
		return
	}
	if fn, ok := f.args[i].(*ast.FunctionCall); ok && len(fn.Arguments) == 2 {
		c := *fn
		c.Arguments = []ast.Expression{fn.Arguments[0], stringLiteral(value)}
		f.replaceArg(i, &c)
		return
	}
	f.markSecret(i, true)
}

func (f *secretFinder) maskEveryArgument() {
	for i := range f.args {
		f.markSecret(i, false)
	}
}

func (f *secretFinder) isNamedCollectionName(i int) bool {
	return i < len(f.args) && argIsIdentifier(f.args[i])
}

func (f *secretFinder) tryGetString(i int, allowIdentifier bool) (string, bool) {
	if i < 0 || i >= len(f.args) {
		return "", false
	}
	return argTryGetString(f.args[i], allowIdentifier)
}

func (f *secretFinder) findNamedArgument(key string, start int) (int, string) {
	for i := start; i < len(f.args); i++ {
		name, args, ok := argFunction(f.args[i])
		if !ok || name != "equals" || len(args) != 2 {
			continue
		}
		k, ok := argTryGetString(args[0], true)
		if !ok || k != key {
			continue
		}
		v, _ := argTryGetString(args[1], true)
		return i, v
	}
	return -1, ""
}

func (f *secretFinder) findSecretNamedArgument(key string, start int) bool {
	found := false
	for i, _ := f.findNamedArgument(key, start); i >= 0; i, _ = f.findNamedArgument(key, i+1) {
		f.markSecret(i, true)
		found = true
	}
	return found
}

func (f *secretFinder) markNamedArgumentsWithUnreadableKeys(start int) {
	for i := start; i < len(f.args); i++ {
		name, args, ok := argFunction(f.args[i])
		if !ok || name != "equals" || len(args) != 2 {
			continue
		}
		if _, ok := argTryGetString(args[0], true); ok {
			continue
		}
		f.markSecret(i, true)
	}
}

func (f *secretFinder) classifyPositionalArguments(start int) []int {
	var positional []int
	seenNamed := false
	for i := start; i < len(f.args); i++ {
		if isSettingsArg(f.args[i]) {
			continue
		}
		if isEqualsArg(f.args[i]) {
			seenNamed = true
			continue
		}
		if seenNamed {
			f.markSecret(i, false)
			continue
		}
		positional = append(positional, i)
	}
	return positional
}

func (f *secretFinder) findPositionalAndNamed(slot int, keys []string) {
	if slot >= 0 {
		positional := f.classifyPositionalArguments(0)
		if slot < len(positional) {
			f.markSecret(positional[slot], false)
		}
		if slot < len(f.args) {
			name, args, ok := argFunction(f.args[slot])
			if ok && name == "equals" && (!argIsIdentifier(f.args[0]) || len(args) != 2 || !argIsIdentifier(args[0])) {
				f.markSecret(slot, false)
			}
		}
	}
	for _, k := range keys {
		f.findSecretNamedArgument(k, 0)
	}
	f.markNamedArgumentsWithUnreadableKeys(0)
}

func (f *secretFinder) maskNestedSecretMaps() {
	for _, a := range f.args {
		fn, ok := a.(*ast.FunctionCall)
		if !ok {
			continue
		}
		if (fn.Name == "headers" || fn.Name == "extra_credentials") && !containsString(f.res.nestedMaps, fn.Name) {
			f.res.nestedMaps = append(f.res.nestedMaps, fn.Name)
		}
	}
}

func (f *secretFinder) classifyS3Arguments(start int, positionalsAllowedAfterNamed bool) []int {
	f.maskNestedSecretMaps()
	var positional []int
	seenNamed := false
	for i := start; i < len(f.args); i++ {
		if name, args, ok := argFunction(f.args[i]); ok {
			if name == "headers" || name == "extra_credentials" {
				continue
			}
			if name == "equals" && len(args) == 2 {
				seenNamed = true
				key, ok := argTryGetString(args[0], true)
				switch {
				case !ok:
					f.markSecret(i, true)
				case containsString(s3SecretKeys, key):
					f.markSecret(i, true)
				case key == "url":
					if url, ok := argTryGetString(args[1], false); ok {
						if masked, changed := maskS3URICredentials(url); changed {
							f.replaceNamedValue(i, masked)
						}
					} else {
						f.markSecret(i, true)
					}
				default:
					if _, ok := argTryGetString(args[1], true); !ok && !argIsLiteral(args[1]) {
						f.markSecret(i, true)
					}
				}
				continue
			}
		}
		if seenNamed && !positionalsAllowedAfterNamed {
			f.markSecret(i, false)
			continue
		}
		positional = append(positional, i)
	}
	return positional
}

func (f *secretFinder) maskS3PositionalSecrets(positional []int, urlSlot int, withStructure bool) {
	if urlSlot >= len(positional) {
		return
	}
	count := len(positional) - urlSlot
	valueIs := func(slot int, pred func(string) bool) bool {
		if urlSlot+slot >= len(positional) {
			return false
		}
		v, ok := f.tryGetString(positional[urlSlot+slot], true)
		return ok && pred(v)
	}
	isNosign := func(slot int) bool {
		return valueIs(slot, func(v string) bool { return strings.EqualFold(v, "NOSIGN") })
	}
	isFormat := func(slot int) bool {
		return valueIs(slot, func(v string) bool { return v == "auto" || knownFormatNames[v] })
	}
	secretAccessKey, sessionToken := false, false
	switch {
	case count <= 2:
	case count == 3:
		secretAccessKey = !isNosign(1) && !isFormat(1)
	case count == 4:
		secretAccessKey = !isNosign(1) && !(withStructure && isFormat(1))
		sessionToken = secretAccessKey && !isFormat(3)
	case count == 5:
		secretAccessKey = !withStructure || !isNosign(1)
		sessionToken = secretAccessKey && !isFormat(3)
	case count == 6:
		secretAccessKey = true
		sessionToken = !withStructure || !isFormat(3)
	default:
		secretAccessKey, sessionToken = true, true
	}
	if secretAccessKey {
		f.markSecret(positional[urlSlot+2], false)
	}
	if sessionToken {
		f.markSecret(positional[urlSlot+3], false)
	}
}

func (f *secretFinder) maskS3UrlArgument(positional []int, urlSlot int) {
	if urlSlot >= len(positional) {
		return
	}
	url, ok := f.tryGetString(positional[urlSlot], false)
	if !ok {
		f.markSecret(positional[urlSlot], false)
		return
	}
	if masked, changed := maskS3URICredentials(url); changed {
		f.replaceArg(positional[urlSlot], stringLiteral(masked))
	}
}

func (f *secretFinder) findS3NamedCollection(start int) {
	for _, i := range f.classifyS3Arguments(start, false) {
		f.markSecret(i, false)
	}
}

func (f *secretFinder) findS3Function(isCluster bool) {
	urlSlot := 0
	if isCluster {
		urlSlot = 1
	}
	if f.isNamedCollectionName(urlSlot) {
		f.findS3NamedCollection(urlSlot + 1)
		return
	}
	positional := f.classifyS3Arguments(0, false)
	f.maskS3UrlArgument(positional, urlSlot)
	withStructure := true
	for _, a := range f.args {
		name, args, ok := argFunction(a)
		if !ok || name != "equals" || len(args) != 2 {
			continue
		}
		if key, ok := argTryGetString(args[0], true); !ok || key == "structure" {
			withStructure = false
			break
		}
	}
	f.maskS3PositionalSecrets(positional, urlSlot, withStructure)
}

func (f *secretFinder) findS3TableEngine() {
	if f.isNamedCollectionName(0) {
		f.findS3NamedCollection(1)
		return
	}
	positional := f.classifyS3Arguments(0, false)
	f.maskS3UrlArgument(positional, 0)
	f.maskS3PositionalSecrets(positional, 0, false)
}

func (f *secretFinder) findURL(urlOffset int) {
	f.maskNestedSecretMaps()
	if f.isNamedCollectionName(urlOffset) {
		for i := urlOffset + 1; i < len(f.args); i++ {
			name, args, ok := argFunction(f.args[i])
			if !ok || name != "equals" || len(args) != 2 {
				continue
			}
			key, ok := argTryGetString(args[0], true)
			switch {
			case !ok:
				f.markSecret(i, true)
			case key == "url":
				if url, ok := argTryGetString(args[1], false); ok {
					if masked, changed := maskURIPassword(url); changed {
						f.replaceNamedValue(i, masked)
					}
				} else {
					f.markSecret(i, true)
				}
			default:
				if _, ok := argTryGetString(args[1], true); !ok && !argIsLiteral(args[1]) {
					f.markSecret(i, true)
				}
			}
		}
		return
	}
	if uri, ok := f.tryGetString(urlOffset, false); ok {
		if masked, changed := maskURIPassword(uri); changed {
			f.replaceArg(urlOffset, stringLiteral(masked))
		}
	} else {
		f.markSecret(urlOffset, false)
	}
}

func (f *secretFinder) findRemote() {
	f.findSecretNamedArgument("password", 0)
	f.markNamedArgumentsWithUnreadableKeys(0)
	if len(f.args) < 3 {
		return
	}
	argNum := 1
	isString := func(i int) bool {
		_, ok := f.tryGetString(i, false)
		return ok
	}
	if fn, ok := f.args[argNum].(*ast.FunctionCall); ok && knownTableFunctionNames[fn.Name] {
		argNum++
	} else {
		str, ok := f.tryGetString(argNum, true)
		if !ok {
			if isString(argNum + 2) {
				f.markSecret(argNum+2, false)
			}
			if isString(argNum + 3) {
				f.markSecret(argNum+3, false)
			}
			return
		}
		isDatabase := str == "" || !strings.Contains(str, ".")
		argNum++
		if isDatabase {
			argNum++
		}
	}
	argNum++ // user
	if isString(argNum) {
		f.markSecret(argNum, false)
	}
}

func (f *secretFinder) findMongoDB() {
	f.findPositionalAndNamed(4, passwordKey)
	maskURI := func(i int, value ast.Expression, named bool) {
		uri, ok := argTryGetString(value, false)
		if !ok {
			f.markSecret(i, named)
		} else if masked, changed := maskURIPassword(uri); changed {
			if named {
				f.replaceNamedValue(i, masked)
			} else {
				f.replaceArg(i, stringLiteral(masked))
			}
		}
	}
	if len(f.args) > 0 {
		first := f.args[0]
		if id, ok := first.(*ast.Identifier); ok {
			if masked, changed := maskURIPassword(id.Name()); changed {
				f.replaceArg(0, &ast.Identifier{Position: id.Position, Parts: []string{masked}})
			}
		} else if !isEqualsArg(first) {
			maskURI(0, first, false)
		}
	}
	for i, _ := f.findNamedArgument("uri", 0); i >= 0; i, _ = f.findNamedArgument("uri", i+1) {
		_, args, _ := argFunction(f.args[i])
		maskURI(i, args[1], true)
	}
}

func (f *secretFinder) findXDBC() {
	if f.isNamedCollectionName(0) {
		ds, _ := f.findNamedArgument("datasource", 1)
		cs, _ := f.findNamedArgument("connection_settings", 1)
		if ds >= 0 && cs >= 0 {
			f.res.start = 1
			f.res.count = len(f.args) - 1
			f.res.areNamed = true
			return
		}
		f.findSecretNamedArgument("datasource", 1)
		f.findSecretNamedArgument("connection_settings", 1)
		f.markNamedArgumentsWithUnreadableKeys(1)
		for i := 1; i < len(f.args); i++ {
			if !isEqualsArg(f.args[i]) {
				f.markSecret(i, false)
			}
		}
		return
	}
	f.markSecret(0, false)
	f.findSecretNamedArgument("datasource", 1)
	f.findSecretNamedArgument("connection_settings", 1)
	f.markNamedArgumentsWithUnreadableKeys(1)
}

func (f *secretFinder) findBroker(secretKeys []string, addressKey string) {
	for i := range f.args {
		name, args, ok := argFunction(f.args[i])
		if !ok || name != "equals" || len(args) != 2 {
			if i > 0 || !argIsIdentifier(f.args[i]) {
				f.markSecret(i, false)
			}
			continue
		}
		key, ok := argTryGetString(args[0], true)
		switch {
		case !ok:
			f.markSecret(i, true)
		case key == addressKey:
			if url, ok := argTryGetString(args[1], false); !ok || strings.Contains(url, "@") {
				f.markSecret(i, true)
			}
		case containsString(secretKeys, key):
			f.markSecret(i, true)
		}
	}
}

// Azure

type azureConnectionValue int

const (
	azurePlainStorageAccountURL azureConnectionValue = iota
	azureConnectionString
	azureUnmaskable
)

func isAlphaASCII(c byte) bool { return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') }

func classifyAzureConnectionValue(value string) azureConnectionValue {
	sep := strings.Index(value, "://")
	scheme := value
	if sep >= 0 {
		scheme = value[:sep]
	}
	isURL := sep >= 0 && scheme != "" && isAlphaASCII(scheme[0]) && strings.IndexFunc(scheme, func(r rune) bool {
		return !(r < 128 && (isAlphaASCII(byte(r)) || (r >= '0' && r <= '9') || r == '+' || r == '.' || r == '-'))
	}) < 0
	if !isURL {
		if strings.HasPrefix(value, "http") {
			return azureUnmaskable
		}
		return azureConnectionString
	}
	if (!strings.EqualFold(scheme, "http") && !strings.EqualFold(scheme, "https")) || strings.ContainsAny(value, "?#") {
		return azureUnmaskable
	}
	authorityBegin := sep + 3
	authorityEnd := strings.Index(value[authorityBegin:], "/")
	if authorityEnd < 0 {
		authorityEnd = len(value)
	} else {
		authorityEnd += authorityBegin
	}
	if authorityEnd == authorityBegin || strings.Contains(value[authorityBegin:authorityEnd], "@") {
		return azureUnmaskable
	}
	return azurePlainStorageAccountURL
}

func (f *secretFinder) maskAzureExtraCredentials() {
	for i, a := range f.args {
		if fn, ok := a.(*ast.FunctionCall); ok && fn.Name == "extra_credentials" {
			f.markSecret(i, false)
		}
	}
}

func tryGetAzureKey(args []ast.Expression) (string, bool) {
	if len(args) != 2 {
		return "", false
	}
	key, ok := argTryGetString(args[0], true)
	if !ok || !azureCollectionKeys[key] {
		return "", false
	}
	return key, true
}

func (f *secretFinder) maskUnreadAzureCollectionOverrides(start int) {
	var connectionOverrides []int
	for i := start; i < len(f.args); i++ {
		name, args, ok := argFunction(f.args[i])
		if !ok || name != "equals" {
			continue
		}
		key, ok := tryGetAzureKey(args)
		if !ok {
			f.markSecret(i, false)
		} else if _, isStr := argTryGetString(args[1], true); !isStr && !argIsLiteral(args[1]) {
			f.markSecret(i, true)
		}
		if key == "connection_string" || key == "storage_account_url" {
			connectionOverrides = append(connectionOverrides, i)
		}
	}
	if len(connectionOverrides) > 1 {
		for _, i := range connectionOverrides {
			f.markSecret(i, true)
		}
	}
}

func (f *secretFinder) azureSlotArguments(start int) []int {
	var slots []int
	extraCredentials := 0
	for i, a := range f.args {
		if isSettingsArg(a) {
			continue
		}
		name, args, ok := "", []ast.Expression(nil), false
		if i >= start {
			name, args, ok = argFunction(a)
		}
		if ok && name == "extra_credentials" {
			extraCredentials++
			continue
		}
		if ok && name == "equals" && len(args) == 2 {
			key, ok := tryGetAzureKey(args)
			if !ok {
				f.markSecret(i, false)
			} else if (key != "partition_strategy" && key != "partition_columns_in_data_file") || !argIsLiteral(args[1]) {
				f.markSecret(i, true)
			}
			continue
		}
		slots = append(slots, i)
	}
	if extraCredentials > 1 {
		f.maskEveryArgument()
		return nil
	}
	return slots
}

func (f *secretFinder) azureCredentialArgument(slots []int, urlArg int) (int, bool) {
	count := len(slots)
	if count == urlArg+2 {
		return slots[urlArg+1], true
	}
	if count <= urlArg+4 {
		return 0, false
	}
	if count <= urlArg+7 {
		if v, ok := f.tryGetString(slots[urlArg+3], true); ok && (v == "auto" || knownFormatNames[v]) {
			return 0, false
		}
	}
	return slots[urlArg+4], true
}

func (f *secretFinder) maskPositionalsAfterAzureCollection(start int) {
	for i := start; i < len(f.args); i++ {
		name, _, ok := argFunction(f.args[i])
		if !ok || (name != "equals" && name != "extra_credentials") {
			f.markSecret(i, false)
		}
	}
}

func (f *secretFinder) maskAzureConnectionString(urlArgIdx int, named bool, start int) bool {
	var urlArg string
	if named {
		var v string
		urlArgIdx, v = f.findNamedArgument("connection_string", start)
		urlArg = v
		if urlArgIdx == -1 || urlArg == "" {
			urlArgIdx, urlArg = f.findNamedArgument("storage_account_url", start)
		}
		if urlArgIdx == -1 || urlArg == "" {
			return false
		}
	} else {
		v, ok := f.tryGetString(urlArgIdx, true)
		if !ok {
			return false
		}
		urlArg = v
	}
	if masked, changed := maskAzureConnectionStringSecrets(urlArg); !strings.HasPrefix(urlArg, "http") && changed {
		f.res.start = urlArgIdx
		f.res.areNamed = named
		f.res.count = 1
		f.res.replacement = masked
		return true
	}
	return false
}

func (f *secretFinder) maskUnshowableAzureConnectionValue(i int, value ast.Expression, named bool) {
	text, ok := argTryGetString(value, false)
	if !ok || classifyAzureConnectionValue(text) == azureUnmaskable {
		f.markSecret(i, named)
	}
}

func (f *secretFinder) maskUnshowableAzureConnectionOverrides(start int) {
	for _, key := range []string{"connection_string", "storage_account_url"} {
		for i, _ := f.findNamedArgument(key, start); i >= 0; i, _ = f.findNamedArgument(key, i+1) {
			_, args, _ := argFunction(f.args[i])
			f.maskUnshowableAzureConnectionValue(i, args[1], true)
		}
	}
}

func (f *secretFinder) azureCollectionArgumentsAreShowable(start, positionalLimit int) bool {
	positionals := 0
	for i := start; i < len(f.args); i++ {
		name, args, ok := argFunction(f.args[i])
		if ok && name == "equals" {
			if _, ok := tryGetAzureKey(args); ok {
				if _, isStr := argTryGetString(args[1], true); isStr || argIsLiteral(args[1]) {
					continue
				}
			}
			return false
		}
		positionals++
		if positionals > positionalLimit || !argIsLiteral(f.args[i]) {
			return false
		}
	}
	overrides := 0
	for _, key := range []string{"connection_string", "storage_account_url"} {
		for i, _ := f.findNamedArgument(key, start); i >= 0; i, _ = f.findNamedArgument(key, i+1) {
			overrides++
		}
	}
	if overrides > 1 {
		return false
	}
	for _, key := range []string{"connection_string", "storage_account_url"} {
		i, value := f.findNamedArgument(key, start)
		if i < 0 {
			continue
		}
		shape := classifyAzureConnectionValue(value)
		accountKey, _ := f.findNamedArgument("account_key", start)
		if value == "" || shape == azureUnmaskable || (shape == azureConnectionString && accountKey >= 0) {
			return false
		}
	}
	return true
}

func (f *secretFinder) findAzureFunction(isCluster bool) {
	urlArg := 0
	if isCluster {
		urlArg = 1
	}
	f.maskAzureExtraCredentials()
	if f.isNamedCollectionName(urlArg) {
		start := urlArg + 1
		f.maskPositionalsAfterAzureCollection(start)
		f.maskUnreadAzureCollectionOverrides(start)
		f.findSecretNamedArgument("account_key", start)
		if f.maskAzureConnectionString(-1, true, start) {
			return
		}
		f.maskUnshowableAzureConnectionOverrides(start)
		return
	}
	slots := f.azureSlotArguments(urlArg)
	arg := func(slot int) int {
		if slot < len(slots) {
			return slots[slot]
		}
		return len(f.args)
	}
	if cred, ok := f.azureCredentialArgument(slots, urlArg); ok {
		f.markSecret(cred, false)
	}
	if f.maskAzureConnectionString(arg(urlArg), false, 0) {
		return
	}
	if i := arg(urlArg); i < len(f.args) {
		f.maskUnshowableAzureConnectionValue(i, f.args[i], false)
	}
}

func (f *secretFinder) findAzureTableEngine() {
	f.maskAzureExtraCredentials()
	if f.isNamedCollectionName(0) {
		if !f.azureCollectionArgumentsAreShowable(1, 0) {
			f.maskEveryArgument()
			return
		}
		if f.maskAzureConnectionString(-1, true, 1) {
			return
		}
		f.findSecretNamedArgument("account_key", 1)
		return
	}
	slots := f.azureSlotArguments(0)
	arg := func(slot int) int {
		if slot < len(slots) {
			return slots[slot]
		}
		return len(f.args)
	}
	cred, hasCred := f.azureCredentialArgument(slots, 0)
	value, ok := f.tryGetString(arg(0), true)
	shape := azureUnmaskable
	if ok {
		shape = classifyAzureConnectionValue(value)
	}
	if shape == azureUnmaskable || (shape == azureConnectionString && hasCred) {
		f.maskEveryArgument()
		return
	}
	if f.maskAzureConnectionString(arg(0), false, 0) {
		return
	}
	if hasCred {
		f.markSecret(cred, false)
	}
}

func (f *secretFinder) findOrdinaryFunction() {
	name := f.name
	switch {
	case name == "encrypt" || name == "decrypt" || name == "aes_encrypt_mysql" || name == "aes_decrypt_mysql" || name == "tryDecrypt":
		if len(f.args) > 0 {
			f.res.start = 1
			f.res.count = len(f.args) - 1
		}
		return
	case strings.EqualFold(name, "HMAC"):
		if len(f.args) >= 3 {
			f.res.start = 2
			f.res.count = len(f.args) - 2
		}
		return
	case name == "sipHash64Keyed" || name == "sipHash128Keyed" || name == "sipHash128ReferenceKeyed":
		f.markSecret(0, false)
		return
	case name == "bigquery":
		f.findBigQuery()
		return
	}

	var find func()
	switch name {
	case "mysql", "postgresql":
		find = func() { f.findPositionalAndNamed(4, mysqlSecretKeys) }
	case "mongodb":
		find = f.findMongoDB
	case "s3", "cosn", "oss", "deltaLake", "deltaLakeS3", "hudi", "iceberg", "gcs", "icebergS3", "paimon", "paimonS3":
		find = func() { f.findS3Function(false) }
	case "s3Cluster", "hudiCluster", "deltaLakeCluster", "deltaLakeS3Cluster", "icebergS3Cluster", "icebergCluster",
		"paimonCluster", "paimonS3Cluster":
		find = func() { f.findS3Function(true) }
	case "azureBlobStorage", "deltaLakeAzure", "icebergAzure", "paimonAzure":
		find = func() { f.findAzureFunction(false) }
	case "azureBlobStorageCluster", "icebergAzureCluster", "deltaLakeAzureCluster", "paimonAzureCluster":
		find = func() { f.findAzureFunction(true) }
	case "remote", "remoteSecure":
		find = f.findRemote
	case "url":
		find = func() { f.findURL(0) }
	case "urlCluster":
		find = func() { f.findURL(1) }
	case "redis":
		find = func() { f.findPositionalAndNamed(4, passwordKey) }
	case "ytsaurus":
		find = func() { f.findPositionalAndNamed(2, ytsaurusSecretKeys) }
	case "arrowFlight", "arrowflight":
		find = func() { f.findPositionalAndNamed(3, passwordKey) }
	case "jdbc", "odbc":
		find = f.findXDBC
	default:
		return
	}
	f.classifyPositionalArguments(0)
	find()
}

func (f *secretFinder) findTableEngine() {
	if f.name == "BigQuery" {
		f.findBigQuery()
		return
	}
	var find func()
	switch f.name {
	case "ExternalDistributed":
		find = func() { f.findPositionalAndNamed(5, passwordKey) }
	case "MySQL", "PostgreSQL", "MaterializedPostgreSQL":
		find = func() { f.findPositionalAndNamed(4, mysqlSecretKeys) }
	case "MongoDB":
		find = f.findMongoDB
	case "S3", "COSN", "OSS", "GCS", "DeltaLake", "DeltaLakeS3", "Hudi", "Iceberg", "IcebergS3", "Paimon", "PaimonS3", "S3Queue":
		find = f.findS3TableEngine
	case "URL":
		find = func() { f.findURL(0) }
	case "AzureBlobStorage", "AzureQueue":
		find = f.findAzureTableEngine
	case "Redis":
		find = func() { f.findPositionalAndNamed(2, passwordKey) }
	case "YTsaurus":
		find = func() { f.findPositionalAndNamed(2, ytsaurusSecretKeys) }
	case "ArrowFlight":
		find = func() { f.findPositionalAndNamed(3, passwordKey) }
	case "Remote", "RemoteSecure":
		find = f.findRemote
	case "NATS":
		find = func() { f.findBroker(natsSecretKeys, "nats_url") }
	case "RabbitMQ":
		find = func() { f.findBroker(rabbitmqSecretKeys, "rabbitmq_address") }
	case "Kafka":
		find = func() { f.findPositionalAndNamed(-1, kafkaSecretKeys) }
	case "JDBC", "ODBC":
		find = f.findXDBC
	default:
		return
	}
	f.classifyPositionalArguments(0)
	find()
}

// applySecretResult returns the arguments with the secrets hidden, the way
// HideSecretArgumentsMatcher rewrites the AST before dumping it.
func applySecretResult(name string, args []ast.Expression, res *secretResult) []ast.Expression {
	out := make([]ast.Expression, len(args))
	copy(out, args)
	isEncryption := name == "encrypt" || name == "decrypt" || name == "aes_encrypt_mysql" ||
		name == "aes_decrypt_mysql" || name == "tryDecrypt" || strings.EqualFold(name, "HMAC")
	for i := range out {
		if fn, ok := out[i].(*ast.FunctionCall); ok && containsString(res.nestedMaps, fn.Name) {
			c := *fn
			c.Arguments = make([]ast.Expression, len(fn.Arguments))
			for j, entry := range fn.Arguments {
				c.Arguments[j] = hideValueSlot(entry)
			}
			out[i] = &c
			continue
		}
		if r, ok := res.replaced[i]; ok {
			out[i] = r
			continue
		}
		if named, ok := res.masked[i]; ok {
			if named {
				out[i] = hideValueSlot(out[i])
			} else {
				out[i] = hiddenNode(out[i])
			}
			continue
		}
		if !(res.start <= i && i < res.start+res.count) {
			continue
		}
		if res.replacement != "" {
			if res.areNamed {
				out[i] = replaceValueSlot(out[i], stringLiteral(res.replacement))
			} else {
				out[i] = stringLiteral(res.replacement)
			}
			continue
		}
		if res.areNamed {
			out[i] = hideValueSlot(out[i])
			continue
		}
		if isEncryption && !isEqualsArg(out[i]) {
			out[i] = hideLiteralsInSubtree(out[i])
		} else {
			out[i] = hiddenNode(out[i])
		}
	}
	return out
}

func hiddenNode(e ast.Expression) ast.Expression {
	return stringLiteral(hiddenValue)
}

func replaceValueSlot(e ast.Expression, value ast.Expression) ast.Expression {
	switch n := e.(type) {
	case *ast.BinaryExpr:
		if OperatorToFunction(n.Op) == "equals" {
			c := *n
			c.Right = value
			return &c
		}
	case *ast.FunctionCall:
		if n.Name == "equals" && len(n.Arguments) == 2 {
			c := *n
			c.Arguments = []ast.Expression{n.Arguments[0], value}
			return &c
		}
	}
	return value
}

func hideValueSlot(e ast.Expression) ast.Expression {
	return replaceValueSlot(e, stringLiteral(hiddenValue))
}

// isLiteralLike reports whether ClickHouse parses e as a literal (-1 is one).
func isLiteralLike(e ast.Expression) bool {
	switch n := e.(type) {
	case *ast.Literal:
		return true
	case *ast.UnaryExpr:
		if lit, ok := n.Operand.(*ast.Literal); ok && n.Op == "-" &&
			(lit.Type == ast.LiteralInteger || lit.Type == ast.LiteralFloat) {
			return true
		}
	}
	return false
}

func hideLiteralsInSubtree(e ast.Expression) ast.Expression {
	if isLiteralLike(e) {
		if _, ok := e.(*ast.UnaryExpr); ok {
			return stringLiteral(hiddenValue)
		}
	}
	switch n := e.(type) {
	case *ast.Literal:
		// An array or tuple with non-literal elements is a function call in ClickHouse
		if n.Type == ast.LiteralArray || n.Type == ast.LiteralTuple {
			if elems, ok := n.Value.([]ast.Expression); ok {
				allLiterals := true
				for _, el := range elems {
					if !isLiteralLike(el) {
						allLiterals = false
					}
				}
				if !allLiterals {
					name := "array"
					if n.Type == ast.LiteralTuple {
						name = "tuple"
					}
					fn := &ast.FunctionCall{Position: n.Position, Name: name}
					for _, el := range elems {
						fn.Arguments = append(fn.Arguments, hideLiteralsInSubtree(el))
					}
					return fn
				}
			}
		}
		return stringLiteral(hiddenValue)
	case *ast.CastExpr:
		// CAST(x AS T) is CAST(x, 'T'): both arguments are literals or expressions
		typeArg := ast.Expression(stringLiteral(hiddenValue))
		if n.TypeExpr != nil {
			typeArg = hideLiteralsInSubtree(n.TypeExpr)
		}
		return &ast.FunctionCall{Position: n.Position, Name: "CAST", Alias: n.Alias,
			Arguments: []ast.Expression{hideLiteralsInSubtree(n.Expr), typeArg}}
	case *ast.FunctionCall:
		c := *n
		c.Arguments = make([]ast.Expression, len(n.Arguments))
		for i, a := range n.Arguments {
			c.Arguments[i] = hideLiteralsInSubtree(a)
		}
		if n.Parameters != nil {
			c.Parameters = make([]ast.Expression, len(n.Parameters))
			for i, a := range n.Parameters {
				c.Parameters[i] = hideLiteralsInSubtree(a)
			}
		}
		return &c
	case *ast.BinaryExpr:
		c := *n
		c.Left = hideLiteralsInSubtree(n.Left)
		c.Right = hideLiteralsInSubtree(n.Right)
		return &c
	case *ast.UnaryExpr:
		c := *n
		c.Operand = hideLiteralsInSubtree(n.Operand)
		return &c
	case *ast.InExpr:
		c := *n
		c.Expr = hideLiteralsInSubtree(n.Expr)
		if n.List != nil {
			allLiterals := true
			for _, el := range n.List {
				if !isLiteralLike(el) {
					allLiterals = false
				}
			}
			if allLiterals {
				// The list is one tuple literal in ClickHouse
				c.List = []ast.Expression{stringLiteral(hiddenValue)}
				c.TrailingComma = false
			} else {
				c.List = make([]ast.Expression, len(n.List))
				for i, el := range n.List {
					c.List[i] = hideLiteralsInSubtree(el)
				}
			}
		}
		return &c
	case *ast.Subquery:
		if q := hideLiteralsInQuery(n.Query); q != nil {
			c := *n
			c.Query = q
			return &c
		}
	}
	return e
}

// hideLiteralsInQuery hides the literals of a subquery's expressions.
func hideLiteralsInQuery(stmt ast.Statement) ast.Statement {
	hideAll := func(exprs []ast.Expression) []ast.Expression {
		if exprs == nil {
			return nil
		}
		out := make([]ast.Expression, len(exprs))
		for i, x := range exprs {
			out[i] = hideLiteralsInSubtree(x)
		}
		return out
	}
	hide := func(x ast.Expression) ast.Expression {
		if x == nil {
			return nil
		}
		return hideLiteralsInSubtree(x)
	}
	switch q := stmt.(type) {
	case *ast.SelectWithUnionQuery:
		c := *q
		c.Selects = make([]ast.Statement, len(q.Selects))
		for i, sel := range q.Selects {
			if h := hideLiteralsInQuery(sel); h != nil {
				c.Selects[i] = h
			} else {
				c.Selects[i] = sel
			}
		}
		return &c
	case *ast.SelectQuery:
		c := *q
		c.Columns = hideAll(q.Columns)
		c.Where = hide(q.Where)
		c.PreWhere = hide(q.PreWhere)
		c.Having = hide(q.Having)
		return &c
	}
	return nil
}

// maskFunctionSecrets returns fn, or a copy of it with secret arguments hidden.
func maskFunctionSecrets(fn *ast.FunctionCall) *ast.FunctionCall {
	if len(fn.Arguments) == 0 && len(fn.Settings) == 0 {
		return fn
	}
	args := fn.Arguments
	if len(fn.Settings) > 0 {
		args = append(append([]ast.Expression{}, fn.Arguments...), settingsArg)
	}
	f := &secretFinder{name: fn.Name, args: args, res: secretResult{start: -1}}
	f.findOrdinaryFunction()
	if !f.res.hasSecrets() {
		return fn
	}
	c := *fn
	c.Arguments = applySecretResult(fn.Name, args, &f.res)
	if len(fn.Settings) > 0 {
		last := c.Arguments[len(c.Arguments)-1]
		if isSettingsArg(last) {
			c.Arguments = c.Arguments[:len(c.Arguments)-1]
		} else {
			// The SETTINGS clause itself was hidden
			c.Settings = nil
		}
	}
	return &c
}

// maskEngineSecrets returns the engine parameters with secrets hidden.
func maskEngineSecrets(name string, params []ast.Expression) []ast.Expression {
	if len(params) == 0 {
		return params
	}
	f := &secretFinder{name: name, args: params, res: secretResult{start: -1}}
	f.findTableEngine()
	if !f.res.hasSecrets() {
		return params
	}
	return applySecretResult(name, params, &f.res)
}

// URL masking helpers (src/Common/maskURIPassword.h)

func maskS3URICredentials(url string) (string, bool) {
	url, a := maskURIUserinfo(url)
	url, b := maskPresignedURLParameters(url)
	return url, a || b
}

func maskURIPassword(uri string) (string, bool) {
	const sep = "://"
	for searchFrom := 0; ; {
		idx := strings.Index(uri[searchFrom:], sep)
		if idx < 0 {
			return uri, false
		}
		separator := searchFrom + idx
		searchFrom = separator + len(sep)
		schemeBegin := 0
		if separator > 0 {
			if c := strings.LastIndex(uri[:separator], ":"); c >= 0 {
				schemeBegin = c + 1
			}
		}
		if schemeBegin >= separator {
			continue
		}
		pb := strings.Index(uri[separator+len(sep):], ":")
		if pb < 0 {
			continue
		}
		passwordBegin := separator + len(sep) + pb + 1
		pe := strings.Index(uri[passwordBegin:], "@")
		if pe < 0 {
			continue
		}
		passwordEnd := passwordBegin + pe
		return uri[:passwordBegin] + hiddenValue + uri[passwordEnd:], true
	}
}

func findURIAuthority(uri string) int {
	isLetter := func(c byte) bool { return isAlphaASCII(c) }
	if uri == "" || !isLetter(uri[0]) {
		return -1
	}
	end := 1
	for end < len(uri) && (isLetter(uri[end]) || (uri[end] >= '0' && uri[end] <= '9') || uri[end] == '+' || uri[end] == '.' || uri[end] == '-') {
		end++
	}
	if !strings.HasPrefix(uri[end:], "://") {
		return -1
	}
	return end + 3
}

func maskURIUserinfo(url string) (string, bool) {
	begin := findURIAuthority(url)
	if begin < 0 {
		return url, false
	}
	end := strings.IndexAny(url[begin:], "/?#")
	if end < 0 {
		end = len(url)
	} else {
		end += begin
	}
	at := strings.LastIndex(url[:end], "@")
	if at < 0 || at < begin || at >= end || at == begin {
		return url, false
	}
	return url[:begin] + hiddenValue + url[at:], true
}

func isSecretURLParameter(name string) bool {
	switch name {
	case "AWSAccessKeyId", "Signature", "Expires", "GoogleAccessId":
		return true
	}
	for _, prefix := range []string{"X-Amz-", "X-Goog-"} {
		if !strings.HasPrefix(name, prefix) {
			continue
		}
		ok := true
		for _, c := range name[len(prefix):] {
			if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-') {
				ok = false
			}
		}
		if ok {
			return true
		}
	}
	return false
}

func maskPresignedURLParameters(url string) (string, bool) {
	var sb strings.Builder
	copied := 0
	for position := strings.IndexAny(url, "?&"); position >= 0; {
		nameBegin := position + 1
		ne := strings.IndexAny(url[nameBegin:], "=?&")
		if ne < 0 {
			break
		}
		nameEnd := nameBegin + ne
		next := func(from int) int {
			if from >= len(url) {
				return -1
			}
			i := strings.IndexAny(url[from:], "?&")
			if i < 0 {
				return -1
			}
			return from + i
		}
		if url[nameEnd] != '=' {
			position = next(nameEnd)
			continue
		}
		if !isSecretURLParameter(url[nameBegin:nameEnd]) {
			position = next(position + 1)
			continue
		}
		valueBegin := nameEnd + 1
		valueEnd := len(url)
		if ve := strings.IndexAny(url[valueBegin:], "&#"); ve >= 0 {
			valueEnd = valueBegin + ve
		}
		sb.WriteString(url[copied:valueBegin])
		sb.WriteString(hiddenValue)
		copied = valueEnd
		position = next(valueEnd)
	}
	if copied == 0 {
		return url, false
	}
	sb.WriteString(url[copied:])
	return sb.String(), true
}

func maskAzureConnectionStringSecrets(str string) (string, bool) {
	isSecretKey := func(k string) bool { return k == "AccountKey" || k == "SharedAccessSignature" }
	hasURLDelimiters := strings.ContainsAny(str, "?#@")
	urlOutsideValues := false
	var result strings.Builder
	copied := 0
	masked := false
	for partBegin := 0; partBegin <= len(str); {
		partEnd := len(str)
		if i := strings.Index(str[partBegin:], ";"); i >= 0 {
			partEnd = partBegin + i
		}
		part := str[partBegin:partEnd]
		eq := strings.Index(part, "=")
		keyPart := part
		if eq >= 0 {
			keyPart = part[:eq]
		}
		if strings.ContainsAny(keyPart, ":/") {
			urlOutsideValues = true
		}
		if eq >= 0 && (isSecretKey(part[:eq]) || strings.ContainsAny(part[eq+1:], "?@")) {
			valueBegin := partBegin + eq + 1
			result.WriteString(str[copied:valueBegin])
			result.WriteString(hiddenValue)
			copied = partEnd
			masked = true
		}
		partBegin = partEnd + 1
	}
	if masked {
		result.WriteString(str[copied:])
		str = result.String()
	}
	if strings.ContainsAny(str, "?#@") || (urlOutsideValues && hasURLDelimiters) {
		return hiddenValue, true
	}
	return str, masked
}
