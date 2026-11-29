package document

import (
	"encoding/json"
	"errors"
	"testing"
	"time"
)

func TestScanPagesDocumentsByIDWithoutSkippingBoundaries(t *testing.T) {
	store, _ := openTestStore(t)
	items, err := Open(store, "wardrobe", nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"item-2", "item-10", "item-1"} {
		if _, err := items.Put("put-"+id, id, json.RawMessage(`{"kind":"outfit"}`)); err != nil {
			t.Fatal(err)
		}
	}
	first, err := items.Scan("", 2)
	if err != nil || len(first.Documents) != 2 || first.Documents[0].ID != "item-1" ||
		first.Documents[1].ID != "item-10" || first.NextAfter != "item-10" || !first.HasMore {
		t.Fatalf("first page=%+v err=%v", first, err)
	}
	second, err := items.Scan(first.NextAfter, 2)
	if err != nil || len(second.Documents) != 1 || second.Documents[0].ID != "item-2" ||
		second.NextAfter != "item-2" || second.HasMore {
		t.Fatalf("second page=%+v err=%v", second, err)
	}
	if _, err := items.Scan("../outside", 10); !errors.Is(err, ErrInvalidCollection) {
		t.Fatalf("invalid cursor error=%v", err)
	}
	if _, err := items.Scan("", 0); !errors.Is(err, ErrInvalidCollection) {
		t.Fatalf("invalid page limit error=%v", err)
	}
}

func TestScanAdvancesAcrossExpiredDocuments(t *testing.T) {
	store, _ := openTestStore(t)
	items, err := Open(store, "sessions", nil)
	if err != nil {
		t.Fatal(err)
	}
	expiresAt := time.Now().Add(50 * time.Millisecond)
	if _, err := items.PutWithTTL("put-expired", "a-expired", json.RawMessage(`{"v":1}`), expiresAt); err != nil {
		t.Fatal(err)
	}
	if _, err := items.Put("put-live", "b-live", json.RawMessage(`{"v":2}`)); err != nil {
		t.Fatal(err)
	}
	time.Sleep(time.Until(expiresAt) + 5*time.Millisecond)
	first, err := items.Scan("", 1)
	if err != nil || len(first.Documents) != 0 || first.NextAfter != "a-expired" || !first.HasMore {
		t.Fatalf("expired page=%+v err=%v", first, err)
	}
	second, err := items.Scan(first.NextAfter, 1)
	if err != nil || len(second.Documents) != 1 || second.Documents[0].ID != "b-live" || second.HasMore {
		t.Fatalf("live page after expired record=%+v err=%v", second, err)
	}
}

func TestScanEmptyCollectionAndExactFinalPage(t *testing.T) {
	store, _ := openTestStore(t)
	items, err := Open(store, "empty", nil)
	if err != nil {
		t.Fatal(err)
	}
	page, err := items.Scan("", 1)
	if err != nil || len(page.Documents) != 0 || page.NextAfter != "" || page.HasMore {
		t.Fatalf("empty page=%+v err=%v", page, err)
	}
	if _, err := items.Put("put-one", "one", json.RawMessage(`{"v":1}`)); err != nil {
		t.Fatal(err)
	}
	page, err = items.Scan("", 1)
	if err != nil || len(page.Documents) != 1 || page.NextAfter != "one" || page.HasMore {
		t.Fatalf("final page=%+v err=%v", page, err)
	}
}
