package document

import (
	"encoding/json"
	"strings"
	"time"

	"github.com/Reina-Kousaka1/NekoDB/storage"
)

// Page is one consistent collection scan page. NextAfter is an opaque
// document-ID cursor for the next call; HasMore reports remaining stored
// documents, which may be expired and therefore omitted from Documents.
type Page struct {
	Documents []Document
	NextAfter string
	HasMore   bool
}

// Scan returns one bounded page ordered by document ID from a single Store
// view. Separate calls are not a cross-page snapshot: concurrent writes may
// change later pages, matching the underlying Store.Scan contract.
func (c *Collection) Scan(afterID string, limit int) (Page, error) {
	if c == nil || c.store == nil || limit < 1 || limit > maxCollectionPage || (afterID != "" && !identifierPattern.MatchString(afterID)) {
		return Page{}, ErrInvalidCollection
	}
	page := Page{Documents: make([]Document, 0, limit)}
	prefix := documentPrefix(c.name)
	afterKey := ""
	if afterID != "" {
		afterKey = documentKey(c.name, afterID)
	}
	err := c.store.View(func(tx storage.ReadTx) error {
		entries, next, more, err := tx.Scan(prefix, afterKey, limit)
		if err != nil {
			return err
		}
		now := time.Now().UTC()
		for _, entry := range entries {
			id := strings.TrimPrefix(entry.Key, prefix)
			if !identifierPattern.MatchString(id) || entry.Key != documentKey(c.name, id) {
				return storage.ErrCorrupt
			}
			expiresAt, hasExpiration, err := readExpiration(tx, c.name, id)
			if err != nil {
				return err
			}
			page.NextAfter = id
			if hasExpiration && !expiresAt.After(now) {
				continue
			}
			version, err := readVersion(tx, c.name, id)
			if err != nil {
				return err
			}
			document := Document{ID: id, Data: json.RawMessage(entry.Value), Version: version}
			if hasExpiration {
				document.ExpiresAt = &expiresAt
			}
			page.Documents = append(page.Documents, document)
		}
		if len(entries) > 0 && next != entries[len(entries)-1].Key {
			return storage.ErrCorrupt
		}
		page.HasMore = more
		return nil
	})
	if err != nil {
		return Page{}, err
	}
	return page, nil
}

func documentPrefix(name string) string { return "_doc/" + name + "/" }
