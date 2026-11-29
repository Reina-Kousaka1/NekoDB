package command

import (
	"errors"
	"fmt"
	"sort"
	"time"
	_ "time/tzdata"
)

// ErrInvalidCalendar reports a malformed calendar definition.
var ErrInvalidCalendar = errors.New("invalid fashion calendar")

// FashionCalendar is a bounded, data-only schedule evaluated in one IANA zone.
type FashionCalendar struct {
	TimeZone          string                  `json:"time_zone"`
	Region            string                  `json:"region,omitempty"`
	DefaultCollection string                  `json:"default_collection"`
	Guilds            []GuildCalendarSettings `json:"guilds,omitempty"`
	Seasons           []SeasonRange           `json:"seasons,omitempty"`
	Segments          []DaySegment            `json:"segments"`
	Events            []CalendarEvent         `json:"events,omitempty"`
	Rules             []CollectionRule        `json:"rules,omitempty"`
}

// GuildCalendarSettings applies timezone and regional event defaults to one guild.
type GuildCalendarSettings struct {
	GuildID           string `json:"guild_id"`
	TimeZone          string `json:"time_zone"`
	Region            string `json:"region,omitempty"`
	DefaultCollection string `json:"default_collection,omitempty"`
}

// SeasonRange declares an explicitly maintained recurring month/day range.
// End dates are inclusive; ranges may cross the year boundary.
type SeasonRange struct {
	Name      string `json:"name"`
	StartDate string `json:"start_date"`
	EndDate   string `json:"end_date"`
}

// DaySegment selects a local-time window such as day, evening, or night.
type DaySegment struct {
	Name      string `json:"name"`
	StartTime string `json:"start_time"`
	EndTime   string `json:"end_time"`
	Priority  int    `json:"priority"`
}

// CalendarEvent is an explicitly maintained event date, not an inferred holiday.
type CalendarEvent struct {
	ID     string `json:"id"`
	Name   string `json:"name"`
	Date   string `json:"date"`
	Region string `json:"region,omitempty"`
}

// CollectionRule selects a collection when all configured conditions match.
type CollectionRule struct {
	GuildID      string `json:"guild_id,omitempty"`
	CollectionID string `json:"collection_id"`
	Name         string `json:"name"`
	Priority     int    `json:"priority"`
	Season       string `json:"season,omitempty"`
	Weekday      *int   `json:"weekday,omitempty"` // Sunday=0 through Saturday=6.
	Segment      string `json:"segment,omitempty"`
	EventID      string `json:"event_id,omitempty"`
}

// ActiveCollection is the deterministic calendar result for one local instant.
type ActiveCollection struct {
	GuildID      string    `json:"guild_id"`
	CollectionID string    `json:"collection_id"`
	Name         string    `json:"name"`
	TimeZone     string    `json:"time_zone"`
	LocalDate    string    `json:"local_date"`
	Season       string    `json:"season,omitempty"`
	Segment      string    `json:"segment,omitempty"`
	EventID      string    `json:"event_id,omitempty"`
	EvaluatedAt  time.Time `json:"evaluated_at"`
}

// Validate checks calendar size, identifiers, time zones and every configured rule.
func (c FashionCalendar) Validate() error {
	if len(c.TimeZone) > 128 || c.TimeZone == "Local" || (c.Region != "" && (len(c.Region) > 32 || !productID.MatchString(c.Region))) ||
		c.DefaultCollection == "" || len(c.DefaultCollection) > 32 ||
		!productID.MatchString(c.DefaultCollection) || len(c.Seasons) > 16 || len(c.Segments) == 0 || len(c.Segments) > 8 ||
		len(c.Guilds) > 64 || len(c.Events) > 128 || len(c.Rules) > 128 {
		return ErrInvalidCalendar
	}
	if _, err := time.LoadLocation(c.TimeZone); err != nil {
		return ErrInvalidCalendar
	}
	guildIDs := make(map[string]bool, len(c.Guilds))
	for _, guild := range c.Guilds {
		if !entityID.MatchString(guild.GuildID) || guildIDs[guild.GuildID] || guild.TimeZone == "" || guild.TimeZone == "Local" ||
			len(guild.TimeZone) > 128 || (guild.Region != "" && (len(guild.Region) > 32 || !productID.MatchString(guild.Region))) ||
			(guild.DefaultCollection != "" && !productID.MatchString(guild.DefaultCollection)) {
			return ErrInvalidCalendar
		}
		if _, err := time.LoadLocation(guild.TimeZone); err != nil {
			return ErrInvalidCalendar
		}
		guildIDs[guild.GuildID] = true
	}
	seasonNames := make(map[string]bool, len(c.Seasons))
	seasonCoverage := make([]int, 366)
	for _, season := range c.Seasons {
		if !validNailEnum(season.Name, "spring", "summer", "autumn", "winter") || seasonNames[season.Name] ||
			!validMonthDay(season.StartDate) || !validMonthDay(season.EndDate) {
			return ErrInvalidCalendar
		}
		seasonNames[season.Name] = true
		start, _ := time.Parse("01-02", season.StartDate)
		end, _ := time.Parse("01-02", season.EndDate)
		for day := 0; day < 366; day++ {
			date := time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC).AddDate(0, 0, day)
			if monthDayWithin(date, start, end) {
				seasonCoverage[day]++
				if seasonCoverage[day] > 1 {
					return ErrInvalidCalendar
				}
			}
		}
	}
	segmentNames := make(map[string]bool, len(c.Segments))
	for _, segment := range c.Segments {
		if !productID.MatchString(segment.Name) || segmentNames[segment.Name] || !validClock(segment.StartTime) ||
			!validClock(segment.EndTime) || segment.StartTime == segment.EndTime {
			return ErrInvalidCalendar
		}
		segmentNames[segment.Name] = true
	}
	if !segmentNames["day"] || !segmentNames["evening"] || !segmentNames["night"] {
		return ErrInvalidCalendar
	}
	eventIDs := make(map[string]bool, len(c.Events))
	for _, event := range c.Events {
		if !productID.MatchString(event.ID) || !validProductName(event.Name) || len(event.Region) > 32 ||
			(event.Region != "" && !productID.MatchString(event.Region)) || !validDate(event.Date) || eventIDs[event.ID] {
			return ErrInvalidCalendar
		}
		eventIDs[event.ID] = true
	}
	ruleIDs := make(map[string]bool, len(c.Rules))
	for _, rule := range c.Rules {
		if (rule.GuildID != "" && !entityID.MatchString(rule.GuildID)) || !productID.MatchString(rule.CollectionID) ||
			!validProductName(rule.Name) || rule.Priority < -1000 || rule.Priority > 1000 ||
			(rule.Season != "" && !seasonNames[rule.Season]) || (rule.Weekday != nil && (*rule.Weekday < 0 || *rule.Weekday > 6)) ||
			(rule.Segment != "" && !segmentNames[rule.Segment]) || (rule.EventID != "" && !eventIDs[rule.EventID]) {
			return ErrInvalidCalendar
		}
		key := fmt.Sprintf("%s\x00%s\x00%d\x00%s\x00%s\x00%s", rule.GuildID, rule.CollectionID, rule.Priority,
			rule.Season, rule.Segment, rule.EventID)
		if rule.Weekday != nil {
			key += fmt.Sprintf("\x00%d", *rule.Weekday)
		}
		if ruleIDs[key] {
			return ErrInvalidCalendar
		}
		ruleIDs[key] = true
	}
	return nil
}

func validMonthDay(value string) bool {
	parsed, err := time.Parse("01-02", value)
	return err == nil && parsed.Format("01-02") == value
}

func validClock(value string) bool {
	parsed, err := time.Parse("15:04", value)
	return err == nil && parsed.Format("15:04") == value
}

func validDate(value string) bool {
	parsed, err := time.Parse("2006-01-02", value)
	return err == nil && parsed.Format("2006-01-02") == value
}

func monthDayWithin(date, start, end time.Time) bool {
	point := int(date.Month())*100 + date.Day()
	a, b := int(start.Month())*100+start.Day(), int(end.Month())*100+end.Day()
	if a <= b {
		return point >= a && point <= b
	}
	return point >= a || point <= b
}

func (c FashionCalendar) Evaluate(now time.Time) (ActiveCollection, error) {
	return c.EvaluateForGuild(now, "")
}

// EvaluateForGuild applies the timezone, region and default collection override for one guild.
func (c FashionCalendar) EvaluateForGuild(now time.Time, guildID string) (ActiveCollection, error) {
	if err := c.Validate(); err != nil || now.IsZero() {
		return ActiveCollection{}, ErrInvalidCalendar
	}
	if guildID != "" && !entityID.MatchString(guildID) {
		return ActiveCollection{}, ErrInvalidCalendar
	}
	timeZone, region, defaultCollection := c.TimeZone, c.Region, c.DefaultCollection
	for _, guild := range c.Guilds {
		if guild.GuildID == guildID {
			timeZone, region = guild.TimeZone, guild.Region
			if guild.DefaultCollection != "" {
				defaultCollection = guild.DefaultCollection
			}
			break
		}
	}
	location, _ := time.LoadLocation(timeZone)
	local := now.In(location)
	date := local.Format("2006-01-02")
	season := ""
	for _, candidate := range c.Seasons {
		start, _ := time.Parse("01-02", candidate.StartDate)
		end, _ := time.Parse("01-02", candidate.EndDate)
		if monthDayWithin(local, start, end) {
			season = candidate.Name
			break
		}
	}
	segment := ""
	activeSegments := make([]DaySegment, 0, len(c.Segments))
	for _, candidate := range c.Segments {
		if clockWithin(local, candidate.StartTime, candidate.EndTime) {
			activeSegments = append(activeSegments, candidate)
		}
	}
	sort.Slice(activeSegments, func(i, j int) bool {
		if activeSegments[i].Priority != activeSegments[j].Priority {
			return activeSegments[i].Priority > activeSegments[j].Priority
		}
		return activeSegments[i].Name < activeSegments[j].Name
	})
	if len(activeSegments) > 0 {
		segment = activeSegments[0].Name
	}
	activeEvents := make(map[string]bool)
	eventNames := make(map[string]string)
	for _, event := range c.Events {
		if event.Date == date && (event.Region == "" || event.Region == region) {
			activeEvents[event.ID] = true
			eventNames[event.ID] = event.Name
		}
	}
	var selected *CollectionRule
	for i := range c.Rules {
		rule := &c.Rules[i]
		if rule.GuildID != "" && rule.GuildID != guildID || rule.Season != "" && rule.Season != season || rule.Segment != "" && rule.Segment != segment ||
			rule.Weekday != nil && int(local.Weekday()) != *rule.Weekday || rule.EventID != "" && !activeEvents[rule.EventID] {
			continue
		}
		if selected == nil || rule.Priority > selected.Priority ||
			(rule.Priority == selected.Priority && rule.CollectionID < selected.CollectionID) {
			selected = rule
		}
	}
	result := ActiveCollection{GuildID: guildID, CollectionID: defaultCollection, Name: defaultCollection, TimeZone: timeZone,
		LocalDate: date, Season: season, Segment: segment, EvaluatedAt: now.UTC()}
	if selected != nil {
		result.CollectionID, result.Name = selected.CollectionID, selected.Name
		result.EventID = selected.EventID
		if selected.EventID != "" && eventNames[selected.EventID] != "" {
			result.Name = eventNames[selected.EventID] + " - " + selected.Name
		}
	}
	return result, nil
}

func clockWithin(local time.Time, startText, endText string) bool {
	start, _ := time.Parse("15:04", startText)
	end, _ := time.Parse("15:04", endText)
	minute := local.Hour()*60 + local.Minute()
	a, b := start.Hour()*60+start.Minute(), end.Hour()*60+end.Minute()
	if a < b {
		return minute >= a && minute < b
	}
	return minute >= a || minute < b
}
