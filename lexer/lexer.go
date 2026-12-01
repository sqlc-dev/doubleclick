// Package lexer implements a lexer for ClickHouse SQL.
package lexer

import (
	"bufio"
	"io"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/sqlc-dev/doubleclick/token"
)

// Lexer tokenizes ClickHouse SQL input.
type Lexer struct {
	reader *bufio.Reader
	ch     rune // current character
	pos    token.Position
	eof    bool
}

// Item represents a lexical token with its value and position.
type Item struct {
	Token      token.Token
	Value      string
	Pos        token.Position
	Quoted     bool // true if this identifier was double-quoted
	Backquoted bool // true if this identifier was backtick-quoted
}

// New creates a new Lexer from an io.Reader.
func New(r io.Reader) *Lexer {
	l := &Lexer{
		reader: bufio.NewReader(r),
		pos:    token.Position{Offset: 0, Line: 1, Column: 0},
	}
	l.readChar()
	return l
}

func (l *Lexer) readChar() {
	if l.eof {
		l.ch = 0
		return
	}

	r, size, err := l.reader.ReadRune()
	if err != nil {
		l.ch = 0
		l.eof = true
		return
	}

	if l.ch == '\n' {
		l.pos.Line++
		l.pos.Column = 1
	} else {
		l.pos.Column++
	}
	l.pos.Offset += size
	l.ch = r
}

func (l *Lexer) peekChar() rune {
	if l.eof {
		return 0
	}
	bytes, err := l.reader.Peek(1)
	if err != nil || len(bytes) == 0 {
		return 0
	}
	r, _ := utf8.DecodeRune(bytes)
	return r
}

// peekCharN peeks N characters ahead (1-indexed, so peekCharN(1) is same as peekChar)
func (l *Lexer) peekCharN(n int) rune {
	if l.eof || n < 1 {
		return 0
	}
	bytes, _ := l.reader.Peek(n * 4) // max 4 bytes per UTF-8 rune, ignore error
	if len(bytes) == 0 {
		return 0
	}
	// Decode runes until we reach the n-th one
	offset := 0
	for i := 0; i < n && offset < len(bytes); i++ {
		r, size := utf8.DecodeRune(bytes[offset:])
		if i == n-1 {
			return r
		}
		offset += size
	}
	return 0
}

func (l *Lexer) skipWhitespace() {
	// Skip whitespace, BOM, and other Unicode characters that ClickHouse treats as whitespace.
	// See: https://github.com/ClickHouse/ClickHouse/blob/master/src/Parsers/Lexer.cpp
	for unicode.IsSpace(l.ch) || isClickHouseWhitespace(l.ch) {
		l.readChar()
	}
}

// isIdentifierAfterDot checks if what follows the DOT looks like an identifier pattern.
// This handles cases like db.03711_table where 03711_table should be treated as an identifier.
// We look ahead to see if we have: digits followed by underscore followed by letter/digit
func (l *Lexer) isIdentifierAfterDot() bool {
	// We're currently at '.', peek ahead to check the pattern
	// Save current reader position by peeking
	bytes, _ := l.reader.Peek(32) // peek enough to see the pattern, ignore EOF error
	if len(bytes) == 0 {
		return false
	}

	idx := 0
	// Skip initial digits
	for idx < len(bytes) && bytes[idx] >= '0' && bytes[idx] <= '9' {
		idx++
	}
	// If no digits found, it's not our pattern
	if idx == 0 {
		return false
	}
	// Check for underscore followed by letter/digit (identifier pattern)
	if idx < len(bytes) && bytes[idx] == '_' {
		idx++
		if idx < len(bytes) && isIdentContinueByte(bytes[idx]) {
			return true
		}
	}
	// Also check for letter directly after digits (like 1abc)
	if idx < len(bytes) {
		ch, _ := utf8.DecodeRune(bytes[idx:])
		// Check it's a letter but not exponent (e/E followed by digit/+/-)
		if unicode.IsLetter(ch) {
			if (ch == 'e' || ch == 'E') && idx+1 < len(bytes) {
				next := bytes[idx+1]
				if next >= '0' && next <= '9' || next == '+' || next == '-' {
					return false // This is a scientific notation number
				}
			}
			return true
		}
	}
	return false
}

// isIdentContinueByte checks if a byte is a valid identifier continuation character
func isIdentContinueByte(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || (b >= '0' && b <= '9') || b == '_'
}

// isClickHouseWhitespace returns true for characters ClickHouse treats as whitespace
// but Go's unicode.IsSpace does not recognize.
func isClickHouseWhitespace(ch rune) bool {
	switch ch {
	case '\uFEFF': // BOM (Byte Order Mark)
		return true
	case '\u180E': // MONGOLIAN VOWEL SEPARATOR
		return true
	case '\u200B': // ZERO WIDTH SPACE
		return true
	case '\u200C': // ZERO WIDTH NON-JOINER
		return true
	case '\u200D': // ZERO WIDTH JOINER
		return true
	case '\u2060': // WORD JOINER
		return true
	}
	return false
}

// NextToken returns the next token from the input.
func (l *Lexer) NextToken() Item {
	l.skipWhitespace()

	pos := l.pos

	if l.eof || l.ch == 0 {
		return Item{Token: token.EOF, Value: "", Pos: pos}
	}

	// Handle comments
	if l.ch == '-' && l.peekChar() == '-' {
		return l.readLineComment()
	}
	if l.ch == '#' {
		return l.readHashComment()
	}
	if l.ch == '/' && l.peekChar() == '*' {
		return l.readBlockComment()
	}
	// Unicode minus (U+2212) is a minus operator in ClickHouse 26
	if l.ch == '\u2212' {
		l.readChar()
		return Item{Token: token.MINUS, Value: "-", Pos: pos}
	}

	switch l.ch {
	case '+':
		l.readChar()
		return Item{Token: token.PLUS, Value: "+", Pos: pos}
	case '-':
		if l.peekChar() == '>' {
			l.readChar()
			l.readChar()
			return Item{Token: token.ARROW, Value: "->", Pos: pos}
		}
		l.readChar()
		return Item{Token: token.MINUS, Value: "-", Pos: pos}
	case '*':
		l.readChar()
		return Item{Token: token.ASTERISK, Value: "*", Pos: pos}
	case '/':
		l.readChar()
		return Item{Token: token.SLASH, Value: "/", Pos: pos}
	case '%':
		l.readChar()
		return Item{Token: token.PERCENT, Value: "%", Pos: pos}
	case '=':
		l.readChar()
		if l.ch == '=' {
			l.readChar()
			return Item{Token: token.EQ, Value: "==", Pos: pos}
		}
		return Item{Token: token.EQ, Value: "=", Pos: pos}
	case '!':
		if l.peekChar() == '=' {
			l.readChar()
			l.readChar()
			return Item{Token: token.NEQ, Value: "!=", Pos: pos}
		}
		if l.peekChar() == '~' {
			l.readChar()
			l.readChar()
			if l.ch == '*' {
				l.readChar()
				return Item{Token: token.REGEX_OP, Value: "!~*", Pos: pos}
			}
			return Item{Token: token.REGEX_OP, Value: "!~", Pos: pos}
		}
		l.readChar()
		return Item{Token: token.ILLEGAL, Value: "!", Pos: pos}
	case '~':
		l.readChar()
		if l.ch == '*' {
			l.readChar()
			return Item{Token: token.REGEX_OP, Value: "~*", Pos: pos}
		}
		return Item{Token: token.REGEX_OP, Value: "~", Pos: pos}
	case '<':
		if l.peekChar() == '=' {
			l.readChar()
			l.readChar()
			// Check for <=>
			if l.ch == '>' {
				l.readChar()
				return Item{Token: token.NULL_SAFE_EQ, Value: "<=>", Pos: pos}
			}
			return Item{Token: token.LTE, Value: "<=", Pos: pos}
		}
		if l.peekChar() == '>' {
			l.readChar()
			l.readChar()
			return Item{Token: token.NEQ, Value: "<>", Pos: pos}
		}
		l.readChar()
		return Item{Token: token.LT, Value: "<", Pos: pos}
	case '>':
		if l.peekChar() == '=' {
			l.readChar()
			l.readChar()
			return Item{Token: token.GTE, Value: ">=", Pos: pos}
		}
		l.readChar()
		return Item{Token: token.GT, Value: ">", Pos: pos}
	case '|':
		if l.peekChar() == '|' {
			l.readChar()
			l.readChar()
			return Item{Token: token.CONCAT, Value: "||", Pos: pos}
		}
		if l.peekChar() == '>' {
			l.readChar()
			l.readChar()
			return Item{Token: token.PIPE, Value: "|>", Pos: pos}
		}
		l.readChar()
		return Item{Token: token.ILLEGAL, Value: "|", Pos: pos}
	case ':':
		if l.peekChar() == ':' {
			l.readChar()
			l.readChar()
			return Item{Token: token.COLONCOLON, Value: "::", Pos: pos}
		}
		l.readChar()
		return Item{Token: token.COLON, Value: ":", Pos: pos}
	case '(':
		l.readChar()
		return Item{Token: token.LPAREN, Value: "(", Pos: pos}
	case ')':
		l.readChar()
		return Item{Token: token.RPAREN, Value: ")", Pos: pos}
	case '[':
		l.readChar()
		return Item{Token: token.LBRACKET, Value: "[", Pos: pos}
	case ']':
		l.readChar()
		return Item{Token: token.RBRACKET, Value: "]", Pos: pos}
	case '{':
		return l.readParameter()
	case '}':
		l.readChar()
		return Item{Token: token.RBRACE, Value: "}", Pos: pos}
	case ',':
		l.readChar()
		return Item{Token: token.COMMA, Value: ",", Pos: pos}
	case '.':
		if unicode.IsDigit(l.peekChar()) {
			// Before treating .digits as a number, check if it's part of an identifier pattern
			// For example, db.03711_table should be DOT + IDENT, not DOT + NUMBER + IDENT
			if l.isIdentifierAfterDot() {
				l.readChar()
				return Item{Token: token.DOT, Value: ".", Pos: pos}
			}
			return l.readNumber()
		}
		l.readChar()
		return Item{Token: token.DOT, Value: ".", Pos: pos}
	case ';':
		l.readChar()
		return Item{Token: token.SEMICOLON, Value: ";", Pos: pos}
	case '?':
		l.readChar()
		return Item{Token: token.QUESTION, Value: "?", Pos: pos}
	case '^':
		l.readChar()
		return Item{Token: token.CARET, Value: "^", Pos: pos}
	case '$':
		// Dollar-quoted strings: $$...$$ or $tag$...$tag$
		if l.peekChar() == '$' {
			return l.readDollarQuotedString("")
		}
		// Check for tagged dollar quote: $tag$...$tag$
		if tag := l.tryReadDollarTag(); tag != "" {
			return l.readDollarQuotedString(tag)
		}
		// Otherwise $ starts an identifier (e.g., $alias$name$)
		return l.readDollarIdentifier()
	case '\'':
		return l.readString('\'')
	case '\u2018', '\u2019': // Unicode curly single quotes ' '
		return l.readUnicodeString(l.ch)
	case '"':
		return l.readQuotedIdentifier()
	case '\u201C', '\u201D': // Unicode curly double quotes " "
		return l.readUnicodeQuotedIdentifier(l.ch)
	case '`':
		return l.readBacktickIdentifier()
	case '@':
		// Handle @@ system variables and @ for user@host syntax
		if l.peekChar() == '@' {
			l.readChar() // skip first @
			l.readChar() // skip second @
			// Read the variable name
			if isIdentStart(l.ch) || unicode.IsDigit(l.ch) {
				var sb strings.Builder
				sb.WriteString("@@")
				for isIdentChar(l.ch) {
					sb.WriteRune(l.ch)
					l.readChar()
				}
				return Item{Token: token.IDENT, Value: sb.String(), Pos: pos}
			}
			return Item{Token: token.IDENT, Value: "@@", Pos: pos}
		}
		// Single @ - used in user@host syntax, return as IDENT
		l.readChar()
		return Item{Token: token.IDENT, Value: "@", Pos: pos}
	default:
		if unicode.IsDigit(l.ch) {
			// Check if this is a number or an identifier starting with digits
			// In ClickHouse, identifiers like "02422_data" start with digits
			return l.readNumberOrIdent()
		}
		if isIdentStart(l.ch) {
			return l.readIdentifier()
		}
		ch := l.ch
		l.readChar()
		return Item{Token: token.ILLEGAL, Value: string(ch), Pos: pos}
	}
}

func (l *Lexer) readLineComment() Item {
	pos := l.pos
	var sb strings.Builder
	// Skip --
	sb.WriteRune(l.ch)
	l.readChar()
	sb.WriteRune(l.ch)
	l.readChar()

	for l.ch != '\n' && l.ch != 0 && !l.eof {
		sb.WriteRune(l.ch)
		l.readChar()
	}
	// Strip trailing semicolon from comment - it's a statement terminator, not part of comment
	text := strings.TrimRight(sb.String(), ";")
	return Item{Token: token.LINE_COMMENT, Value: text, Pos: pos}
}

func (l *Lexer) readHashComment() Item {
	pos := l.pos
	var sb strings.Builder
	// Skip #
	sb.WriteRune(l.ch)
	l.readChar()

	for l.ch != '\n' && l.ch != 0 && !l.eof {
		sb.WriteRune(l.ch)
		l.readChar()
	}
	// Strip trailing semicolon from comment - it's a statement terminator, not part of comment
	text := strings.TrimRight(sb.String(), ";")
	return Item{Token: token.LINE_COMMENT, Value: text, Pos: pos}
}

// readUnicodeMinusComment reads from a unicode minus (U+2212) to the end of line or semicolon.
// ClickHouse doesn't recognize unicode minus as an operator, so we treat it as a comment.
func (l *Lexer) readUnicodeMinusComment() Item {
	pos := l.pos
	var sb strings.Builder
	// Skip −
	sb.WriteRune(l.ch)
	l.readChar()

	for l.ch != '\n' && l.ch != ';' && l.ch != 0 && !l.eof {
		sb.WriteRune(l.ch)
		l.readChar()
	}
	return Item{Token: token.LINE_COMMENT, Value: sb.String(), Pos: pos}
}

func (l *Lexer) readBlockComment() Item {
	pos := l.pos
	var sb strings.Builder
	// Skip /*
	sb.WriteRune(l.ch)
	l.readChar()
	sb.WriteRune(l.ch)
	l.readChar()

	// Track nesting level for nested comments (ClickHouse supports nested /* */ comments)
	nesting := 1

	for !l.eof && nesting > 0 {
		if l.ch == '*' && l.peekChar() == '/' {
			sb.WriteRune(l.ch)
			l.readChar()
			sb.WriteRune(l.ch)
			l.readChar()
			nesting--
		} else if l.ch == '/' && l.peekChar() == '*' {
			sb.WriteRune(l.ch)
			l.readChar()
			sb.WriteRune(l.ch)
			l.readChar()
			nesting++
		} else {
			sb.WriteRune(l.ch)
			l.readChar()
		}
	}
	return Item{Token: token.LINE_COMMENT, Value: sb.String(), Pos: pos}
}

func (l *Lexer) readString(quote rune) Item {
	pos := l.pos
	var sb strings.Builder
	l.readChar() // skip opening quote

	for !l.eof {
		if l.ch == quote {
			// Check for escaped quote (e.g., '' becomes ')
			if l.peekChar() == quote {
				sb.WriteRune(l.ch) // Write one quote (the escaped result)
				l.readChar()       // skip first quote
				l.readChar()       // skip second quote
				continue
			}
			l.readChar() // skip closing quote
			break
		}
		if l.ch == '\\' {
			l.readChar() // consume backslash
			if l.eof {
				break
			}
			// Interpret escape sequence
			switch l.ch {
			case '\'':
				sb.WriteRune('\'')
			case '"':
				sb.WriteRune('"')
			case '\\':
				sb.WriteRune('\\')
			case 'n':
				sb.WriteRune('\n')
			case 't':
				sb.WriteRune('\t')
			case 'r':
				sb.WriteRune('\r')
			case '0':
				sb.WriteRune('\x00')
			case 'a':
				sb.WriteRune('\a')
			case 'b':
				sb.WriteRune('\b')
			case 'f':
				sb.WriteRune('\f')
			case 'v':
				sb.WriteRune('\v')
			case 'e':
				sb.WriteRune('\x1b') // escape character (ASCII 27)
			case 'x':
				// Hex escape: \xNN
				l.readChar()
				if l.eof {
					break
				}
				hex1 := l.ch
				l.readChar()
				if l.eof {
					sb.WriteRune(rune(hexValue(hex1)))
					continue
				}
				hex2 := l.ch
				// Convert hex digits to byte
				val := hexValue(hex1)*16 + hexValue(hex2)
				sb.WriteByte(byte(val))
			default:
				// Unknown escape, preserve both the backslash and the character
				sb.WriteRune('\\')
				sb.WriteRune(l.ch)
			}
			l.readChar()
			continue
		}
		sb.WriteRune(l.ch)
		l.readChar()
	}
	return Item{Token: token.STRING, Value: sb.String(), Pos: pos}
}

func (l *Lexer) readHexString() Item {
	pos := l.pos
	var sb strings.Builder
	l.readChar() // skip opening quote

	var digits []rune
	for !l.eof {
		if l.ch == '\'' {
			l.readChar() // skip closing quote
			break
		}
		digits = append(digits, l.ch)
		l.readChar()
	}
	// An odd number of digits is padded on the left
	if len(digits)%2 == 1 {
		digits = append([]rune{'0'}, digits...)
	}
	for i := 0; i+1 < len(digits); i += 2 {
		sb.WriteByte(byte(hexValue(digits[i])*16 + hexValue(digits[i+1])))
	}
	return Item{Token: token.STRING, Value: sb.String(), Pos: pos}
}

func (l *Lexer) readBinaryString() Item {
	pos := l.pos
	var sb strings.Builder
	l.readChar() // skip opening quote

	// Collect all binary digits first
	var bits []byte
	for !l.eof {
		if l.ch == '\'' {
			l.readChar() // skip closing quote
			break
		}
		if l.ch == '0' || l.ch == '1' {
			bits = append(bits, byte(l.ch-'0'))
		}
		l.readChar()
	}

	// Convert groups of 8 bits to bytes
	// Process bits from left to right, grouping from the left
	// If we have fewer than 8 bits, pad with zeros on the left
	if len(bits) > 0 {
		// Pad the bits to make them a multiple of 8 (pad on left)
		remainder := len(bits) % 8
		if remainder != 0 {
			padding := 8 - remainder
			paddedBits := make([]byte, len(bits)+padding)
			copy(paddedBits[padding:], bits)
			bits = paddedBits
		}

		// A leading partial byte that is zero is dropped (binStringDecode)
		if remainder != 0 && len(bits) > 8 {
			zero := true
			for _, b := range bits[:8] {
				if b != 0 {
					zero = false
				}
			}
			if zero {
				bits = bits[8:]
			}
		}

		// Convert each group of 8 bits to a byte
		for i := 0; i < len(bits); i += 8 {
			var byteVal byte
			for j := 0; j < 8; j++ {
				byteVal = byteVal<<1 | bits[i+j]
			}
			sb.WriteByte(byteVal)
		}
	}

	return Item{Token: token.STRING, Value: sb.String(), Pos: pos}
}

func (l *Lexer) readQuotedIdentifier() Item {
	pos := l.pos
	var sb strings.Builder
	l.readChar() // skip opening quote

	for !l.eof {
		if l.ch == '"' {
			// Check for SQL-style doubled quote escape ""
			l.readChar()
			if l.ch == '"' {
				// Doubled quote - add single quote and continue
				sb.WriteRune('"')
				l.readChar()
				continue
			}
			// Single quote - end of identifier
			break
		}
		if l.ch == '\\' {
			l.readChar()
			if !l.eof {
				l.readIdentifierEscape(&sb)
				l.readChar()
			}
			continue
		}
		sb.WriteRune(l.ch)
		l.readChar()
	}
	return Item{Token: token.IDENT, Value: sb.String(), Pos: pos, Quoted: true}
}

// readUnicodeString reads a string enclosed in Unicode curly quotes (' or ')
func (l *Lexer) readUnicodeString(openQuote rune) Item {
	pos := l.pos
	var sb strings.Builder
	l.readChar() // skip opening quote

	// Unicode curly quotes: ' (U+2018) opens, ' (U+2019) closes
	closeQuote := '\u2019' // '
	if openQuote == '\u2019' {
		closeQuote = '\u2019'
	}

	for !l.eof && l.ch != closeQuote {
		sb.WriteRune(l.ch)
		l.readChar()
	}
	if l.ch == closeQuote {
		l.readChar() // skip closing quote
	}
	return Item{Token: token.STRING, Value: sb.String(), Pos: pos}
}

// readUnicodeQuotedIdentifier reads an identifier enclosed in Unicode curly double quotes (" or ")
func (l *Lexer) readUnicodeQuotedIdentifier(openQuote rune) Item {
	pos := l.pos
	var sb strings.Builder
	l.readChar() // skip opening quote

	// Unicode curly double quotes: " (U+201C) opens, " (U+201D) closes
	closeQuote := '\u201D' // "
	if openQuote == '\u201D' {
		closeQuote = '\u201D'
	}

	for !l.eof && l.ch != closeQuote {
		sb.WriteRune(l.ch)
		l.readChar()
	}
	if l.ch == closeQuote {
		l.readChar() // skip closing quote
	}
	return Item{Token: token.IDENT, Value: sb.String(), Pos: pos, Quoted: true}
}

func (l *Lexer) readBacktickIdentifier() Item {
	pos := l.pos
	var sb strings.Builder
	l.readChar() // skip opening backtick

	for !l.eof {
		if l.ch == '`' {
			// Check for escaped backtick (`` becomes `)
			if l.peekChar() == '`' {
				sb.WriteRune('`') // Write one backtick (the escaped result)
				l.readChar()      // skip first backtick
				l.readChar()      // skip second backtick
				continue
			}
			l.readChar() // skip closing backtick
			break
		}
		if l.ch == '\\' {
			l.readChar() // consume backslash
			if l.eof {
				break
			}
			l.readIdentifierEscape(&sb)
			l.readChar()
			continue
		}
		sb.WriteRune(l.ch)
		l.readChar()
	}
	return Item{Token: token.IDENT, Value: sb.String(), Pos: pos, Backquoted: true}
}

// tryReadDollarTag checks if we have a tagged dollar quote like $tag$...$tag$ and returns the tag
// It looks ahead without consuming characters to check, then consumes if found
// Returns empty string if this is not a valid dollar-quoted string (e.g., just an identifier like $alias$name$)
func (l *Lexer) tryReadDollarTag() string {
	// Peek ahead to check the pattern $tag$ where tag is identifier chars
	// We're currently at $, so peek from position 1 onwards
	// Peek a large buffer to find both opening and closing tags
	bytes, _ := l.reader.Peek(8192) // peek enough to find closing tag
	if len(bytes) == 0 {
		return ""
	}

	// Check if first char after $ is a valid tag start (letter or _)
	r, size := utf8.DecodeRune(bytes)
	if !unicode.IsLetter(r) && r != '_' {
		return ""
	}

	// Read the tag name
	var tag strings.Builder
	tag.WriteRune(r)
	offset := size

	for offset < len(bytes) {
		r, size := utf8.DecodeRune(bytes[offset:])
		if unicode.IsLetter(r) || unicode.IsDigit(r) || r == '_' {
			tag.WriteRune(r)
			offset += size
		} else {
			break
		}
	}

	// Check if followed by $
	if offset >= len(bytes) {
		return ""
	}
	r, sz := utf8.DecodeRune(bytes[offset:])
	if r != '$' {
		return ""
	}
	openingTagEnd := offset + sz // position after the opening $tag$

	// Now verify there's a matching closing $tag$ somewhere
	// Build the closing tag string
	closingTag := "$" + tag.String() + "$"
	closingTagBytes := []byte(closingTag)

	// Search for the closing tag in the remaining bytes
	found := false
	for i := openingTagEnd; i <= len(bytes)-len(closingTagBytes); i++ {
		match := true
		for j := 0; j < len(closingTagBytes); j++ {
			if bytes[i+j] != closingTagBytes[j] {
				match = false
				break
			}
		}
		if match {
			found = true
			break
		}
	}

	if !found {
		// No matching closing tag found - this is an identifier, not a dollar-quoted string
		return ""
	}

	// Now consume the opening $tag$
	l.readChar() // skip the initial $
	for i := 0; i < tag.Len(); i++ {
		l.readChar()
	}
	l.readChar() // skip the closing $

	return tag.String()
}

// readDollarQuotedString reads a dollar-quoted string $$...$$ or $tag$...$tag$
func (l *Lexer) readDollarQuotedString(tag string) Item {
	pos := l.pos
	var sb strings.Builder

	// For untagged ($$...$$), skip the initial $$
	if tag == "" {
		l.readChar() // skip first $
		l.readChar() // skip second $
	}
	// For tagged ($tag$...$tag$), the tag was already consumed by tryReadDollarTag

	// Build the closing delimiter
	closingDelim := "$" + tag + "$"

	for !l.eof {
		// Check for closing delimiter
		if l.ch == '$' {
			// Check if this is the start of our closing delimiter
			match := true
			for i := 1; i < len(closingDelim) && match; i++ {
				if l.peekCharN(i) != rune(closingDelim[i]) {
					match = false
				}
			}
			if match {
				// Skip the closing delimiter
				for i := 0; i < len(closingDelim); i++ {
					l.readChar()
				}
				break
			}
		}
		sb.WriteRune(l.ch)
		l.readChar()
	}
	return Item{Token: token.STRING, Value: sb.String(), Pos: pos}
}

// readDollarIdentifier reads an identifier that starts with $ (e.g., $alias$name$)
func (l *Lexer) readDollarIdentifier() Item {
	pos := l.pos
	var sb strings.Builder
	// Include the initial $
	sb.WriteRune(l.ch)
	l.readChar()

	// Continue reading valid identifier characters (including $)
	for isIdentChar(l.ch) || l.ch == '$' {
		sb.WriteRune(l.ch)
		l.readChar()
	}

	return Item{Token: token.IDENT, Value: sb.String(), Pos: pos}
}

func (l *Lexer) readNumber() Item {
	pos := l.pos
	var sb strings.Builder

	// Handle leading dot for decimals like .5
	if l.ch == '.' {
		sb.WriteRune(l.ch)
		l.readChar()
	}

	// Check for hex (0x), binary (0b), or octal (0o) prefix
	if l.ch == '0' {
		sb.WriteRune(l.ch)
		l.readChar()
		if l.ch == 'x' || l.ch == 'X' {
			// Hex literal (may include P notation for floats: 0x1p4, 0x1.2p-3)
			// Also allows underscores as digit separators: 0xbad_cafe
			sb.WriteRune(l.ch)
			l.readChar()
			for isHexDigit(l.ch) || l.ch == '_' {
				sb.WriteRune(l.ch)
				l.readChar()
			}
			// Check for hex float decimal point
			if l.ch == '.' {
				sb.WriteRune(l.ch)
				l.readChar()
				for isHexDigit(l.ch) {
					sb.WriteRune(l.ch)
					l.readChar()
				}
			}
			// Check for P exponent (hex float notation)
			if l.ch == 'p' || l.ch == 'P' {
				sb.WriteRune(l.ch)
				l.readChar()
				if l.ch == '+' || l.ch == '-' {
					sb.WriteRune(l.ch)
					l.readChar()
				}
				for unicode.IsDigit(l.ch) {
					sb.WriteRune(l.ch)
					l.readChar()
				}
			}
			return Item{Token: token.NUMBER, Value: sb.String(), Pos: pos}
		} else if l.ch == 'b' || l.ch == 'B' {
			// Binary literal (allows underscores as digit separators: 0b0010_0100_0111)
			sb.WriteRune(l.ch)
			l.readChar()
			for l.ch == '0' || l.ch == '1' || l.ch == '_' {
				sb.WriteRune(l.ch)
				l.readChar()
			}
			return Item{Token: token.NUMBER, Value: sb.String(), Pos: pos}
		} else if l.ch == 'o' || l.ch == 'O' {
			// Octal literal (allows underscores as digit separators: 0o755_644)
			sb.WriteRune(l.ch)
			l.readChar()
			for (l.ch >= '0' && l.ch <= '7') || l.ch == '_' {
				sb.WriteRune(l.ch)
				l.readChar()
			}
			return Item{Token: token.NUMBER, Value: sb.String(), Pos: pos}
		}
		// Otherwise, continue with normal number parsing (leading 0)
	}

	// Read integer part (including underscores as separators, but only between digits)
	for unicode.IsDigit(l.ch) {
		sb.WriteRune(l.ch)
		l.readChar()
		// Handle underscore separators (only if followed by a digit)
		for l.ch == '_' && unicode.IsDigit(l.peekChar()) {
			l.readChar() // skip underscore
		}
	}

	// Check for decimal point (either followed by digit or end of number like 1.)
	if l.ch == '.' {
		nextCh := l.peekChar()
		// Allow 1. (trailing dot with no digits) and 1.5 (dot with digits)
		// But not 1.something (identifier-like)
		if unicode.IsDigit(nextCh) || (!isIdentStart(nextCh) && nextCh != '.') {
			sb.WriteRune(l.ch)
			l.readChar()
			for unicode.IsDigit(l.ch) {
				sb.WriteRune(l.ch)
				l.readChar()
				// Handle underscore separators
				for l.ch == '_' && unicode.IsDigit(l.peekChar()) {
					l.readChar()
				}
			}
		}
	}

	// Check for exponent
	if l.ch == 'e' || l.ch == 'E' {
		sb.WriteRune(l.ch)
		l.readChar()
		if l.ch == '+' || l.ch == '-' {
			sb.WriteRune(l.ch)
			l.readChar()
		}
		for unicode.IsDigit(l.ch) {
			sb.WriteRune(l.ch)
			l.readChar()
			// Handle underscore separators
			for l.ch == '_' && unicode.IsDigit(l.peekChar()) {
				l.readChar()
			}
		}
	}

	return Item{Token: token.NUMBER, Value: sb.String(), Pos: pos}
}

// readNumberOrIdent handles tokens that start with digits.
// In ClickHouse, identifiers can start with digits if followed by underscore and letters
// e.g., "02422_data" is a valid identifier
func (l *Lexer) readNumberOrIdent() Item {
	pos := l.pos
	var sb strings.Builder

	// Peek ahead to see if this will become an identifier
	// We need to look for pattern: digits followed by underscore followed by letter
	// Save position for potential rollback
	startCh := l.ch

	// Read initial digits
	for unicode.IsDigit(l.ch) {
		sb.WriteRune(l.ch)
		l.readChar()
	}

	// Check if followed by underscore and then letter (identifier pattern)
	if l.ch == '_' {
		// Peek to see what follows the underscore
		nextCh := l.peekChar()
		if unicode.IsLetter(nextCh) || nextCh == '_' {
			// This is an identifier that starts with digits
			sb.WriteRune(l.ch)
			l.readChar()
			// Continue reading as identifier
			for isIdentChar(l.ch) {
				sb.WriteRune(l.ch)
				l.readChar()
			}
			return Item{Token: token.IDENT, Value: sb.String(), Pos: pos}
		}
	}

	// Check if directly followed by letter (identifier like 1alias1name1)
	// Exclude exponent (e/E followed by digit/+/-) and base prefixes (0x, 0b, 0o)
	if unicode.IsLetter(l.ch) {
		val := sb.String()
		isExponent := (l.ch == 'e' || l.ch == 'E') && (unicode.IsDigit(l.peekChar()) || l.peekChar() == '+' || l.peekChar() == '-')
		isBasePrefix := val == "0" && (l.ch == 'x' || l.ch == 'X' || l.ch == 'b' || l.ch == 'B' || l.ch == 'o' || l.ch == 'O')
		if !isExponent && !isBasePrefix {
			// This is an identifier that starts with digits (e.g., 1alias1name1)
			for isIdentChar(l.ch) {
				sb.WriteRune(l.ch)
				l.readChar()
			}
			return Item{Token: token.IDENT, Value: sb.String(), Pos: pos}
		}
	}

	// Not an identifier, continue as number
	// But we already consumed the digits, so continue from here
	// Handle underscore separators in numbers (only if followed by a digit)
	for l.ch == '_' && unicode.IsDigit(l.peekChar()) {
		l.readChar() // skip underscore
		for unicode.IsDigit(l.ch) {
			sb.WriteRune(l.ch)
			l.readChar()
		}
	}

	// Check for decimal point (either followed by digit or end of number like 1.)
	if l.ch == '.' {
		nextCh := l.peekChar()
		// Allow 1. (trailing dot with no digits) and 1.5 (dot with digits)
		// But not 1.something (identifier-like)
		if unicode.IsDigit(nextCh) || (!isIdentStart(nextCh) && nextCh != '.') {
			sb.WriteRune(l.ch)
			l.readChar()
			for unicode.IsDigit(l.ch) {
				sb.WriteRune(l.ch)
				l.readChar()
				for l.ch == '_' && unicode.IsDigit(l.peekChar()) {
					l.readChar()
				}
			}
		}
	}

	// Check for exponent
	if l.ch == 'e' || l.ch == 'E' {
		sb.WriteRune(l.ch)
		l.readChar()
		if l.ch == '+' || l.ch == '-' {
			sb.WriteRune(l.ch)
			l.readChar()
		}
		for unicode.IsDigit(l.ch) {
			sb.WriteRune(l.ch)
			l.readChar()
			for l.ch == '_' && unicode.IsDigit(l.peekChar()) {
				l.readChar()
			}
		}
	}

	// Special case: if the token was just "0" and current char is 'x', 'b', or 'o',
	// this might be a hex/binary/octal number that we need to handle specially
	val := sb.String()
	if val == "0" && (l.ch == 'x' || l.ch == 'X') {
		sb.WriteRune(l.ch)
		l.readChar()
		// Also allow underscores as digit separators: 0xbad_cafe
		for isHexDigit(l.ch) || l.ch == '_' {
			sb.WriteRune(l.ch)
			l.readChar()
		}
		// Check for hex float decimal point
		if l.ch == '.' {
			sb.WriteRune(l.ch)
			l.readChar()
			for isHexDigit(l.ch) {
				sb.WriteRune(l.ch)
				l.readChar()
			}
		}
		// Check for P exponent (hex float notation)
		if l.ch == 'p' || l.ch == 'P' {
			sb.WriteRune(l.ch)
			l.readChar()
			if l.ch == '+' || l.ch == '-' {
				sb.WriteRune(l.ch)
				l.readChar()
			}
			for unicode.IsDigit(l.ch) {
				sb.WriteRune(l.ch)
				l.readChar()
			}
		}
	} else if val == "0" && (l.ch == 'b' || l.ch == 'B') && (l.peekChar() == '0' || l.peekChar() == '1') {
		// Binary literal (allows underscores as digit separators: 0b0010_0100_0111)
		sb.WriteRune(l.ch)
		l.readChar()
		for l.ch == '0' || l.ch == '1' || l.ch == '_' {
			sb.WriteRune(l.ch)
			l.readChar()
		}
	}

	// Handle special case where number starts with 0 but we're inside readNumberOrIdent
	// and the number already consumed is just the leading zero (checking for 0x, 0b, 0o)
	if startCh == '0' && len(sb.String()) == 1 {
		// Already handled above for 0x, 0b
		// Handle 0o for octal (allows underscores as digit separators: 0o755_644)
		if l.ch == 'o' || l.ch == 'O' {
			sb.WriteRune(l.ch)
			l.readChar()
			for (l.ch >= '0' && l.ch <= '7') || l.ch == '_' {
				sb.WriteRune(l.ch)
				l.readChar()
			}
		}
	}

	return Item{Token: token.NUMBER, Value: sb.String(), Pos: pos}
}

func isHexDigit(ch rune) bool {
	return unicode.IsDigit(ch) || (ch >= 'a' && ch <= 'f') || (ch >= 'A' && ch <= 'F')
}

func hexValue(ch rune) int {
	if ch >= '0' && ch <= '9' {
		return int(ch - '0')
	}
	if ch >= 'a' && ch <= 'f' {
		return int(ch-'a') + 10
	}
	if ch >= 'A' && ch <= 'F' {
		return int(ch-'A') + 10
	}
	return 0
}

func (l *Lexer) readIdentifier() Item {
	pos := l.pos
	var sb strings.Builder

	// Check for hex string literal: x'...' or X'...'
	if (l.ch == 'x' || l.ch == 'X') && l.peekChar() == '\'' {
		l.readChar()             // skip x
		return l.readHexString() // read as hex-decoded string
	}

	// Check for binary string literal: b'...' or B'...'
	if (l.ch == 'b' || l.ch == 'B') && l.peekChar() == '\'' {
		l.readChar()                // skip b
		return l.readBinaryString() // read as binary-decoded string
	}

	for isIdentChar(l.ch) {
		sb.WriteRune(l.ch)
		l.readChar()
	}

	ident := sb.String()
	tok := token.Lookup(strings.ToUpper(ident))
	return Item{Token: tok, Value: ident, Pos: pos}
}

func (l *Lexer) readParameter() Item {
	pos := l.pos
	var sb strings.Builder
	l.readChar() // skip opening brace

	for !l.eof && l.ch != '}' {
		sb.WriteRune(l.ch)
		l.readChar()
	}
	if l.ch == '}' {
		l.readChar() // skip closing brace
	}
	return Item{Token: token.PARAM, Value: sb.String(), Pos: pos}
}

func isIdentStart(ch rune) bool {
	return ch == '_' || unicode.IsLetter(ch)
}

func isIdentChar(ch rune) bool {
	return ch == '_' || ch == '$' || unicode.IsLetter(ch) || unicode.IsDigit(ch)
}

// Tokenize returns all tokens from the reader.
func Tokenize(r io.Reader) []Item {
	l := New(r)
	var items []Item
	for {
		item := l.NextToken()
		items = append(items, item)
		if item.Token == token.EOF {
			break
		}
	}
	return items
}

// readIdentifierEscape interprets the escape sequence after a backslash in a
// quoted identifier. l.ch is the character after the backslash. Unknown
// escapes keep the backslash, as ClickHouse does.
func (l *Lexer) readIdentifierEscape(sb *strings.Builder) {
	switch l.ch {
	case '\'':
		sb.WriteRune('\'')
	case '"':
		sb.WriteRune('"')
	case '\\':
		sb.WriteRune('\\')
	case '`':
		sb.WriteRune('`')
	case 'n':
		sb.WriteRune('\n')
	case 't':
		sb.WriteRune('\t')
	case 'r':
		sb.WriteRune('\r')
	case '0':
		sb.WriteRune('\x00')
	case 'a':
		sb.WriteRune('\a')
	case 'b':
		sb.WriteRune('\b')
	case 'f':
		sb.WriteRune('\f')
	case 'v':
		sb.WriteRune('\v')
	case 'e':
		sb.WriteRune('\x1b') // escape character (ASCII 27)
	case 'x':
		// Hex escape: \xNN
		l.readChar()
		if l.eof {
			break
		}
		hex1 := l.ch
		l.readChar()
		if l.eof {
			sb.WriteRune(rune(hexValue(hex1)))
			return
		}
		hex2 := l.ch
		// Convert hex digits to byte
		val := hexValue(hex1)*16 + hexValue(hex2)
		sb.WriteByte(byte(val))
	default:
		// Unknown escape, preserve both the backslash and the character
		sb.WriteRune('\\')
		sb.WriteRune(l.ch)
	}
}
