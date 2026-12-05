package document

import (
	"regexp"
	"strings"
	"testing"
)

func TestValidIdentifierMatchesPreviousPattern(t *testing.T) {
	previous := regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`)
	values := []string{
		"", "a", "A0._-", strings.Repeat("x", 64), strings.Repeat("x", 65),
		".field", "_field", "-field", "field\n", "field\x00", "é", "猫",
	}
	for value := byte(0); value < 128; value++ {
		values = append(values, string([]byte{value}))
		for suffix := byte(0); suffix < 128; suffix++ {
			values = append(values, string([]byte{value, suffix}))
		}
	}
	for _, value := range values {
		if got, want := validIdentifier(value), previous.MatchString(value); got != want {
			t.Errorf("validIdentifier(%q)=%t, previous pattern=%t", value, got, want)
		}
	}
}

func FuzzValidIdentifierMatchesPreviousPattern(f *testing.F) {
	for _, value := range []string{"", "id", "0a", "a_b.c-1", strings.Repeat("x", 64), strings.Repeat("x", 65), "猫", "a\n"} {
		f.Add(value)
	}
	previous := regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`)
	f.Fuzz(func(t *testing.T, value string) {
		if got, want := validIdentifier(value), previous.MatchString(value); got != want {
			t.Fatalf("validIdentifier(%q)=%t, previous pattern=%t", value, got, want)
		}
	})
}

func BenchmarkIdentifierValidation(b *testing.B) {
	values := []string{"users", "document-00000001", "A_1.field", "0", strings.Repeat("x", 64)}
	previous := regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`)
	b.Run("previous-regexp", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if !previous.MatchString(values[i%len(values)]) {
				b.Fatal("valid benchmark identifier rejected")
			}
		}
	})
	b.Run("ascii-validator", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if !validIdentifier(values[i%len(values)]) {
				b.Fatal("valid benchmark identifier rejected")
			}
		}
	})
}
