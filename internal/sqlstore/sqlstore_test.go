package sqlstore

import (
	"strings"
	"testing"
	"unicode/utf8"
)

func TestSanitizeError(t *testing.T) {
	cases := []string{"plain", "bad \xff\xfe", "nul\x00byte", strings.Repeat("é", 3000), strings.Repeat("a", 1999) + "é"}
	for _, in := range cases {
		out := SanitizeError(in)
		if !utf8.ValidString(out) || strings.ContainsRune(out, 0) || len(out) > maxErrorLen {
			t.Errorf("SanitizeError(%.20q) = %.20q (len %d)", in, out, len(out))
		}
	}
	if SanitizeError("plain") != "plain" {
		t.Fatal("clean input must be unchanged")
	}
}

func TestPlaceholders(t *testing.T) {
	if Placeholders(3) != "?, ?, ?" || Placeholders(1) != "?" {
		t.Fatal(Placeholders(3))
	}
}

func TestWithTableRejectsInjection(t *testing.T) {
	for _, name := range []string{"outbox; DROP TABLE users", "a.b.c", "1abc", ""} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("%q accepted", name)
				}
			}()
			WithTable(name)
		}()
	}
	WithTable("public.outbox_v2")
}
