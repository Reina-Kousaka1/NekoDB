package vectordb

import (
	"errors"
	"strings"
	"testing"
	"time"
)

func TestDecodeSearchRecordValidatesCanonicalDigestWithoutHexDecode(t *testing.T) {
	const prefix = "_vector/item/test/"
	record := Record{
		ID:        "vector-1",
		Values:    []float32{1, 2, 3},
		UpdatedAt: time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC),
	}
	encoded, err := marshalRecord(record)
	if err != nil {
		t.Fatal("marshal record:", err)
	}

	validKey := prefix + digestParts(record.ID)
	decoded, err := decodeSearchRecord(prefix, validKey, encoded, len(record.Values))
	if err != nil || decoded.ID != record.ID {
		t.Fatalf("valid record=%+v err=%v", decoded, err)
	}

	badKeys := []string{
		prefix + strings.Repeat("z", 64),
		prefix + digestParts("another-vector"),
		prefix + strings.ToUpper(digestParts(record.ID)),
	}
	for _, key := range badKeys {
		if _, err := decodeSearchRecord(prefix, key, encoded, len(record.Values)); !errors.Is(err, ErrCorrupt) {
			t.Errorf("decode with key %q returned %v, want ErrCorrupt", key, err)
		}
	}
}

func TestSearchRecordDecoderReusesBuffersWithoutRetainingPriorFields(t *testing.T) {
	const prefix = "_vector/item/test/"
	decoder := searchRecordDecoder{}
	records := []Record{
		{ID: "with-metadata", Values: []float32{1, 2, 3}, Metadata: map[string]string{"module": "storage"},
			UpdatedAt: time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)},
		{ID: "without-metadata", Values: []float32{4, 5, 6},
			UpdatedAt: time.Date(2026, 12, 5, 12, 1, 0, 0, time.UTC)},
		{ID: "different-metadata", Values: []float32{7, 8, 9}, Metadata: map[string]string{"source": "api"},
			UpdatedAt: time.Date(2026, 12, 5, 12, 2, 0, 0, time.UTC)},
	}
	for _, want := range records {
		encoded, err := marshalRecord(want)
		if err != nil {
			t.Fatal("marshal record:", err)
		}
		got, err := decoder.decode(prefix, prefix+digestParts(want.ID), encoded, len(want.Values))
		if err != nil || got.ID != want.ID || len(got.Values) != len(want.Values) ||
			got.Values[0] != want.Values[0] || !equalMetadata(got.Metadata, want.Metadata) {
			t.Fatalf("decoded record=%+v err=%v, want %+v", got, err, want)
		}
	}

	if _, err := decoder.decode(prefix, prefix+strings.Repeat("z", 64), []byte("{"), 3); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("malformed record error=%v, want ErrCorrupt", err)
	}
	last := records[len(records)-1]
	encoded, err := marshalRecord(last)
	if err != nil {
		t.Fatal("marshal final record:", err)
	}
	got, err := decoder.decode(prefix, prefix+digestParts(last.ID), encoded, len(last.Values))
	if err != nil || got.ID != last.ID || !equalMetadata(got.Metadata, last.Metadata) {
		t.Fatalf("decoder did not recover after malformed input: record=%+v err=%v", got, err)
	}
}

func TestSinglePartDigestMatcherMatchesCanonicalDigestParts(t *testing.T) {
	for _, part := range []string{"", "vector-1", "ümlaut", strings.Repeat("x", maxVectorIDBytes)} {
		want := digestParts(part)
		if !matchesSinglePartDigest(part, want) {
			t.Errorf("valid digest rejected for part %q", part)
		}
		for _, invalid := range []string{strings.ToUpper(want), want[:len(want)-1], strings.Repeat("z", len(want))} {
			if matchesSinglePartDigest(part, invalid) {
				t.Errorf("invalid digest accepted for part %q: %q", part, invalid)
			}
		}
	}
	if matchesSinglePartDigest(strings.Repeat("x", maxVectorIDBytes+1), digestParts(strings.Repeat("x", maxVectorIDBytes+1))) {
		t.Fatal("oversized part was accepted")
	}
}

func FuzzDecodeSearchRecord(f *testing.F) {
	valid, err := marshalRecord(Record{
		ID:        "vector-1",
		Values:    []float32{1, 2, 3},
		UpdatedAt: time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC),
	})
	if err != nil {
		f.Fatal("marshal fuzz seed:", err)
	}
	f.Add(valid, digestParts("vector-1"))
	f.Add([]byte(`{"version":1,"values":[1,2,3]}`), strings.Repeat("z", 64))
	f.Add([]byte("{"), "")
	f.Fuzz(func(t *testing.T, encoded []byte, keySuffix string) {
		// Valid records remain below this cap at the current dimension and
		// metadata limits. Keep arbitrary fuzz inputs bounded as well.
		if len(encoded) > 64<<10 || len(keySuffix) > 128 {
			return
		}
		_, _ = decodeSearchRecord("_vector/item/test/", "_vector/item/test/"+keySuffix, encoded, 3)
	})
}
