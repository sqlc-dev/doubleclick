package parser

import (
	"context"
	"strings"
	"testing"
	"time"
)

// TestMalformed checks that malformed SQL is reported as an error. Each query
// once looped forever, panicked, or parsed with an operand missing.
func TestMalformed(t *testing.T) {
	for _, tc := range []struct {
		name  string
		query string
		want  string
	}{
		{"dictionary source", "CREATE DICTIONARY d (id UInt64) PRIMARY KEY id SOURCE(FILE(path ; ))", "unexpected token ; at line 1, column 65"},
		{"dictionary source nested", "CREATE DICTIONARY d (id UInt64) PRIMARY KEY id SOURCE(HTTP(headers(a = )))", "unexpected token = at line 1, column 70"},
		{"dictionary layout", "CREATE DICTIONARY d (id UInt64) PRIMARY KEY id LAYOUT(HASHED(size ; ))", "unexpected token ; at line 1, column 67"},
		{"replace unclosed", "SELECT * REPLACE (a AS b", "unexpected token EOF at line 1, column 24"},
		{"replace without expression", "SELECT * REPLACE (; ) FROM t", "unexpected token ; at line 1, column 19"},
		{"intersect without operand", "SELECT 1 INTERSECT SELECT 2 INTERSECT", "expected SELECT, got EOF"},
		{"binary operator without operand", "SELECT 1 WHERE a = 1 AND > 2", "unexpected token > at line 1, column 26"},
		{"not without operand", "SELECT 1 WHERE NOT", "unexpected token EOF"},
		{"alias without expression", "SELECT substring(s, 1, CAST length)", "expected expression before alias length at line 1, column 35"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			done := make(chan error, 1)
			go func() {
				_, err := Parse(context.Background(), strings.NewReader(tc.query))
				done <- err
			}()
			select {
			case err := <-done:
				if err == nil {
					t.Fatalf("no error for %s", tc.query)
				}
				if !strings.Contains(err.Error(), tc.want) {
					t.Errorf("got error %q, want it to contain %q", err, tc.want)
				}
			case <-time.After(10 * time.Second):
				t.Fatalf("timed out parsing %s", tc.query)
			}
		})
	}
}
