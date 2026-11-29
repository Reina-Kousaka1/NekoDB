package command

import (
	"errors"
	"path/filepath"
	"testing"
	"time"
)

func sampleFashionCalendar() FashionCalendar {
	return FashionCalendar{
		TimeZone: "Europe/Berlin", Region: "de", DefaultCollection: "everyday",
		Seasons: []SeasonRange{{Name: "winter", StartDate: "10-01", EndDate: "03-31"}},
		Segments: []DaySegment{{Name: "day", StartTime: "06:00", EndTime: "18:00"},
			{Name: "evening", StartTime: "18:00", EndTime: "22:00"}, {Name: "night", StartTime: "22:00", EndTime: "06:00"}},
		Events: []CalendarEvent{{ID: "halloween", Name: "Halloween", Date: "2026-10-31", Region: "de"},
			{ID: "global", Name: "Global Fashion Day", Date: "2026-10-31"}},
		Rules: []CollectionRule{{CollectionID: "winter", Name: "Frosted Bells", Priority: 20, Season: "winter"},
			{CollectionID: "night", Name: "Midnight Neko", Priority: 10, Segment: "night"},
			{CollectionID: "haunted", Name: "Haunted Kitty", Priority: 100, EventID: "halloween"}},
	}
}

func TestFashionCalendarUsesTimezoneSeasonSegmentsAndExplicitRegionalEvents(t *testing.T) {
	calendar := sampleFashionCalendar()
	cases := []struct {
		instant string
		id      string
		name    string
		date    string
		season  string
		segment string
	}{
		{"2026-10-31T12:00:00Z", "haunted", "Halloween - Haunted Kitty", "2026-10-31", "winter", "day"},
		{"2026-01-01T23:30:00Z", "winter", "Frosted Bells", "2026-01-02", "winter", "night"},
		{"2026-07-01T12:00:00Z", "everyday", "everyday", "2026-07-01", "", "day"},
	}
	for _, test := range cases {
		instant, err := time.Parse(time.RFC3339, test.instant)
		if err != nil {
			t.Fatal(err)
		}
		got, err := calendar.Evaluate(instant)
		if err != nil || got.CollectionID != test.id || got.Name != test.name || got.LocalDate != test.date ||
			got.Season != test.season || got.Segment != test.segment || got.TimeZone != "Europe/Berlin" {
			t.Errorf("Evaluate(%s)=%+v err=%v", test.instant, got, err)
		}
	}
}

func TestFashionCalendarTieBreakAndRejectsInvalidConfiguration(t *testing.T) {
	calendar := sampleFashionCalendar()
	calendar.Rules = []CollectionRule{{CollectionID: "zeta", Name: "Zeta", Priority: 1, Segment: "day"},
		{CollectionID: "alpha", Name: "Alpha", Priority: 1, Segment: "day"}}
	instant := time.Date(2026, time.July, 1, 12, 0, 0, 0, time.UTC)
	got, err := calendar.Evaluate(instant)
	if err != nil || got.CollectionID != "alpha" {
		t.Fatalf("deterministic tie-break=%+v err=%v", got, err)
	}
	invalid := sampleFashionCalendar()
	invalid.TimeZone = "Mars/Olympus_Mons"
	if _, err := invalid.Evaluate(instant); !errors.Is(err, ErrInvalidCalendar) {
		t.Fatalf("unknown time zone error=%v", err)
	}
	invalid = sampleFashionCalendar()
	invalid.Segments = invalid.Segments[:2]
	if err := invalid.Validate(); !errors.Is(err, ErrInvalidCalendar) {
		t.Fatalf("missing required day segment error=%v", err)
	}
	invalid = sampleFashionCalendar()
	invalid.Rules[0].Season = "monsoon"
	if err := invalid.Validate(); !errors.Is(err, ErrInvalidCalendar) {
		t.Fatalf("undeclared season error=%v", err)
	}
}

func TestFashionCalendarSupportsGuildTimezoneAndCollectionOverrides(t *testing.T) {
	calendar := sampleFashionCalendar()
	calendar.Guilds = []GuildCalendarSettings{{GuildID: "guild-2", TimeZone: "America/Los_Angeles", Region: "us",
		DefaultCollection: "west-coast"}}
	calendar.Rules = append(calendar.Rules, CollectionRule{GuildID: "guild-2", CollectionID: "west-evening",
		Name: "Pacific Evening", Priority: 50, Segment: "evening"})
	instant := time.Date(2026, time.January, 2, 2, 0, 0, 0, time.UTC)
	berlin, err := calendar.EvaluateForGuild(instant, "guild-1")
	if err != nil || berlin.TimeZone != "Europe/Berlin" || berlin.LocalDate != "2026-01-02" || berlin.Segment != "night" {
		t.Fatalf("Berlin calendar=%+v err=%v", berlin, err)
	}
	la, err := calendar.EvaluateForGuild(instant, "guild-2")
	if err != nil || la.GuildID != "guild-2" || la.TimeZone != "America/Los_Angeles" || la.LocalDate != "2026-01-01" ||
		la.Segment != "evening" || la.CollectionID != "west-evening" {
		t.Fatalf("Los Angeles calendar=%+v err=%v", la, err)
	}
}

func TestFashionCalendarUsesIANAWallClockAcrossDaylightSavingTransitions(t *testing.T) {
	calendar := sampleFashionCalendar()
	calendar.Segments = []DaySegment{{Name: "day", StartTime: "02:00", EndTime: "18:00"},
		{Name: "evening", StartTime: "18:00", EndTime: "22:00"}, {Name: "night", StartTime: "22:00", EndTime: "02:00"}}
	for _, test := range []struct {
		instant string
		segment string
	}{
		{"2026-03-29T00:30:00Z", "night"}, // 01:30 CET, before the spring jump.
		{"2026-03-29T01:30:00Z", "day"},   // 03:30 CEST, after the skipped hour.
		{"2026-10-25T00:30:00Z", "day"},   // First occurrence of 02:30.
		{"2026-10-25T01:30:00Z", "day"},   // Repeated 02:30 after the fall-back.
	} {
		instant, err := time.Parse(time.RFC3339, test.instant)
		if err != nil {
			t.Fatal(err)
		}
		got, err := calendar.Evaluate(instant)
		if err != nil || got.Segment != test.segment {
			t.Errorf("Evaluate(%s) segment=%q err=%v; want %q", test.instant, got.Segment, err, test.segment)
		}
	}
}

func TestFashionCalendarDefinitionPersistsAcrossStoreRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "fashion-calendar.wal")
	store := openCommandStore(t, path)
	engine, err := New(store)
	if err != nil {
		t.Fatal(err)
	}
	instant := time.Date(2026, time.October, 31, 12, 0, 0, 0, time.UTC)
	engine.now = func() time.Time { return instant }
	definition := Definition{Name: "collection", Version: 1, Kind: KindFashionCalendar, Enabled: true, Calendar: ptrCalendar(sampleFashionCalendar())}
	if _, err := engine.PutDefinition("nekotori", "boutique", definition); err != nil {
		t.Fatal(err)
	}
	first, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "boutique", Name: "collection", GuildID: "guild-1", UserID: "user-1"})
	if err != nil || first.ActiveCollection == nil || first.ActiveCollection.CollectionID != "haunted" {
		t.Fatalf("initial calendar execution=%+v err=%v", first, err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	reopened := openCommandStore(t, path)
	defer reopened.Close()
	restarted, err := New(reopened)
	if err != nil {
		t.Fatal(err)
	}
	restarted.now = func() time.Time { return instant }
	second, err := restarted.Execute(Invocation{ApplicationID: "nekotori", Namespace: "boutique", Name: "collection", GuildID: "guild-1", UserID: "user-1"})
	if err != nil || second.ActiveCollection == nil || second.ActiveCollection.CollectionID != first.ActiveCollection.CollectionID ||
		second.ActiveCollection.LocalDate != first.ActiveCollection.LocalDate || second.ActiveCollection.EventID != first.ActiveCollection.EventID {
		t.Fatalf("calendar after restart=%+v err=%v first=%+v", second, err, first)
	}
}

func ptrCalendar(calendar FashionCalendar) *FashionCalendar { return &calendar }
