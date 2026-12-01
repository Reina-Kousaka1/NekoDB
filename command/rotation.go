package command

import (
	"crypto/sha256"
	"encoding/binary"
	"sort"
	"strconv"
	"strings"
	"time"
)

// selectCatalogProducts returns products visible in the current calendar
// collection and, when configured, a stable weighted rotation for the UTC
// interval. The period is derived from the clock, so all processes and restarts
// using the same definition observe the same selection.
func selectCatalogProducts(definition Definition, applicationID, namespace, guildID string, now time.Time,
	activeCollectionID string) ([]Product, string, error) {
	if definition.Kind != KindPurchase {
		return nil, "", nil
	}
	candidates := make([]Product, 0, len(definition.Products))
	for _, product := range definition.Products {
		if product.CollectionID != "" && product.CollectionID != activeCollectionID {
			continue
		}
		candidates = append(candidates, product)
	}
	if definition.Rotation == nil {
		return candidates, "", nil
	}
	intervalMS := definition.Rotation.IntervalMS
	if intervalMS <= 0 || definition.Rotation.Count <= 0 || definition.Rotation.Count > 30 {
		return nil, "", ErrInvalid
	}
	period := now.UTC().UnixMilli() / intervalMS
	if period < 0 {
		return nil, "", ErrInvalid
	}
	scope := "rotation-v" + strconv.FormatUint(definition.Version, 10) + "-p" + strconv.FormatInt(period, 10)
	if len(scope) > 64 {
		return nil, "", ErrInvalid
	}
	if len(candidates) <= definition.Rotation.Count {
		return candidates, scope, nil
	}
	sort.Slice(candidates, func(i, j int) bool { return candidates[i].ID < candidates[j].ID })
	seed := strings.Join([]string{"nekodb-catalog-rotation:v1", applicationID, namespace, guildID,
		definition.Name, strconv.FormatUint(definition.Version, 10), strconv.FormatInt(period, 10)}, "\x00")
	selected := make([]Product, 0, definition.Rotation.Count)
	for draw := 0; draw < definition.Rotation.Count; draw++ {
		var total uint64
		for _, candidate := range candidates {
			weight := candidate.RotationWeight
			if weight == 0 {
				weight = 1
			}
			total += uint64(weight)
		}
		if total == 0 {
			break
		}
		drawInput := seed + "\x00" + strconv.Itoa(draw)
		sum := sha256.Sum256([]byte(drawInput))
		choice := binary.BigEndian.Uint64(sum[:8]) % total
		selectedIndex := 0
		for index, candidate := range candidates {
			weight := candidate.RotationWeight
			if weight == 0 {
				weight = 1
			}
			if choice < uint64(weight) {
				selectedIndex = index
				break
			}
			choice -= uint64(weight)
		}
		selected = append(selected, candidates[selectedIndex])
		candidates = append(candidates[:selectedIndex], candidates[selectedIndex+1:]...)
	}
	sort.Slice(selected, func(i, j int) bool { return selected[i].ID < selected[j].ID })
	return selected, scope, nil
}
