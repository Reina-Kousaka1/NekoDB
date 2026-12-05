package document

import (
	"reflect"
	"strings"
	"testing"
)

func TestSplitIndexSuffixMatchesStringsSplit(t *testing.T) {
	for _, value := range []string{"", "/", "a", "a/b", "a/b/", "/b/c", "a//c", "a/b/c", "a/b/c/d"} {
		assertIndexSuffixSplitMatches(t, value)
	}
	for length := 0; length <= 7; length++ {
		limit := 1
		for range length {
			limit *= 3
		}
		for value := 0; value < limit; value++ {
			candidate := make([]byte, length)
			encoded := value
			for index := range candidate {
				candidate[index] = "ab/"[encoded%3]
				encoded /= 3
			}
			assertIndexSuffixSplitMatches(t, string(candidate))
		}
	}
}

func FuzzSplitIndexSuffixMatchesStringsSplit(f *testing.F) {
	for _, seed := range []string{"", "/", "field/value", "field/value/id", "field/value/id/extra", "//"} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, value string) {
		assertIndexSuffixSplitMatches(t, value)
	})
}

func assertIndexSuffixSplitMatches(t testing.TB, value string) {
	t.Helper()
	parts := strings.Split(value, "/")
	first2, second2, ok2 := splitIndexSuffix2(value)
	want2 := len(parts) == 2
	if ok2 != want2 || (ok2 && !reflect.DeepEqual([]string{first2, second2}, parts)) {
		t.Fatalf("two-part split %q = (%q, %q, %t), strings.Split=%q", value, first2, second2, ok2, parts)
	}
	first3, second3, third3, ok3 := splitIndexSuffix3(value)
	want3 := len(parts) == 3
	if ok3 != want3 || (ok3 && !reflect.DeepEqual([]string{first3, second3, third3}, parts)) {
		t.Fatalf("three-part split %q = (%q, %q, %q, %t), strings.Split=%q", value, first3, second3, third3, ok3, parts)
	}
}
