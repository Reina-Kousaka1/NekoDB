package document

import (
	"encoding/json"
	"errors"
	"path/filepath"
	"testing"

	"github.com/Reina-Kousaka1/NekoDB/storage"
)

func TestVerifyIndexesChecksEveryIndexWithoutWriting(t *testing.T) {
	store, _ := openTestStore(t)
	collection, err := Open(store, "products", []Index{
		{Field: "color"},
		{Field: "score", Range: true},
		{Field: "sku", Unique: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, item := range []struct{ id, document string }{
		{"item-a", `{"color":"rose","score":2,"sku":"tea"}`},
		{"item-b", `{"color":"gold","score":10,"sku":"cake"}`},
	} {
		if _, err := collection.Put("put-"+item.id, item.id, json.RawMessage(item.document)); err != nil {
			t.Fatal(err)
		}
	}
	before, err := store.Stats()
	if err != nil {
		t.Fatal(err)
	}
	stats, err := collection.VerifyIndexes()
	if err != nil || stats != (IndexStats{Documents: 2, SecondaryEntries: 6, UniqueEntries: 2, RangeEntries: 2}) {
		t.Fatalf("verified index stats=%+v err=%v", stats, err)
	}
	after, err := store.Stats()
	if err != nil || after.Sequence != before.Sequence {
		t.Fatalf("index verification wrote to the store: before=%+v after=%+v err=%v", before, after, err)
	}
}

func TestVerifyIndexesRejectsMissingAndStaleEntries(t *testing.T) {
	tests := []struct {
		name   string
		damage func(*testing.T, *storage.Store)
	}{
		{
			name: "missing secondary entry",
			damage: func(t *testing.T, store *storage.Store) {
				value, _ := scalarValue("rose")
				commitIntegrityDamage(t, store, "damage-secondary", storage.Mutation{
					Key: indexPrefix("products", "color", value) + "item-a", Delete: true,
				})
			},
		},
		{
			name: "incorrect unique owner",
			damage: func(t *testing.T, store *storage.Store) {
				value, _ := scalarValue("tea")
				commitIntegrityDamage(t, store, "damage-unique", storage.Mutation{
					Key: uniqueKey("products", "sku", value), Value: []byte("item-b"),
				})
			},
		},
		{
			name: "stale range entry",
			damage: func(t *testing.T, store *storage.Store) {
				ordered, _ := orderedScalar(json.Number("7"))
				commitIntegrityDamage(t, store, "damage-range", storage.Mutation{
					Key: rangeIndexPrefix("products", "score") + ordered + "/ghost", Value: []byte("ghost"),
				})
			},
		},
		{
			name: "undeclared secondary index",
			damage: func(t *testing.T, store *storage.Store) {
				value, _ := scalarValue("hidden")
				commitIntegrityDamage(t, store, "damage-unknown", storage.Mutation{
					Key: indexPrefix("products", "unknown", value) + "item-a", Value: []byte("item-a"),
				})
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			store, err := storage.Open(filepath.Join(t.TempDir(), "integrity.wal"), testDocumentKey())
			if err != nil {
				t.Fatal(err)
			}
			defer store.Close()
			collection, err := Open(store, "products", []Index{
				{Field: "color"},
				{Field: "score", Range: true},
				{Field: "sku", Unique: true},
			})
			if err != nil {
				t.Fatal(err)
			}
			for _, item := range []struct{ id, document string }{
				{"item-a", `{"color":"rose","score":2,"sku":"tea"}`},
				{"item-b", `{"color":"gold","score":10,"sku":"cake"}`},
			} {
				if _, err := collection.Put("put-"+item.id, item.id, json.RawMessage(item.document)); err != nil {
					t.Fatal(err)
				}
			}
			test.damage(t, store)
			before, err := store.Stats()
			if err != nil {
				t.Fatal(err)
			}
			if _, err := collection.VerifyIndexes(); !errors.Is(err, ErrIndexCorrupt) {
				t.Fatalf("corrupt index error=%v", err)
			}
			after, err := store.Stats()
			if err != nil || after.Sequence != before.Sequence {
				t.Fatalf("failed verification wrote to store: before=%+v after=%+v err=%v", before, after, err)
			}
		})
	}
}

func commitIntegrityDamage(t *testing.T, store *storage.Store, id string, mutation storage.Mutation) {
	t.Helper()
	if _, err := store.Commit(id, []storage.Mutation{mutation}); err != nil {
		t.Fatal(err)
	}
}
