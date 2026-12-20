package routex

import (
	"crypto/rand"
	"fmt"
	"math/big"
	"sync"
	"time"
	_ "time/tzdata" // embed timezone database for guaranteed zone resolution
)

// Slot defines a daily human browsing window (start and end times in HH:MM)
type Slot struct {
	ID        int    `json:"id"`
	Name      string `json:"name"`
	StartHour int    `json:"start_hour"`
	StartMin  int    `json:"start_min"`
	EndHour   int    `json:"end_hour"`
	EndMin    int    `json:"end_min"`
}

// Default 5 human browsing slots across the waking day
var DefaultSlots = []Slot{
	{ID: 1, Name: "Morning Catch-up", StartHour: 8, StartMin: 30, EndHour: 9, EndMin: 30},
	{ID: 2, Name: "Late Morning / Coffee", StartHour: 11, StartMin: 45, EndHour: 12, EndMin: 45},
	{ID: 3, Name: "Afternoon Break", StartHour: 15, StartMin: 15, EndHour: 16, EndMin: 15},
	{ID: 4, Name: "Evening Prime", StartHour: 18, StartMin: 30, EndHour: 19, EndMin: 45},
	{ID: 5, Name: "Night Wind-down", StartHour: 21, StartMin: 45, EndHour: 22, EndMin: 45},
}

type GovernorConfig struct {
	Timezone              string
	MinProfilesPerSession int
	MaxProfilesPerSession int
	MaxPerSession         int // Fallback / backward compatibility
	MinDelay              time.Duration
	MaxDelay              time.Duration
	Slots                 []Slot
}

type GovernorStats struct {
	ActiveSlot   *Slot  `json:"active_slot,omitempty"`
	NextSlotName string `json:"next_slot_name"`
	NextSlotTime string `json:"next_slot_time"`
	SessionCount int    `json:"session_count"`
	SessionLimit int    `json:"session_limit"`
	MinProfiles  int    `json:"min_profiles"`
	MaxProfiles  int    `json:"max_profiles"`
	IsBlackout   bool   `json:"is_blackout"`
	Timezone     string `json:"timezone"`
}

// Governor manages human-paced timing, daily browsing slots, and request limits for Route-X
type Governor struct {
	mu                    sync.Mutex
	loc                   *time.Location
	slots                 []Slot
	minProfilesPerSession int
	maxProfilesPerSession int
	minDelay              time.Duration
	maxDelay              time.Duration

	// Key: "YYYY-MM-DD:slotID", Value: request count
	sessionCounts map[string]int
	// Key: "YYYY-MM-DD:slotID", Value: randomized limit (15 to 25)
	sessionLimits map[string]int
}

func NewGovernor(cfg GovernorConfig) *Governor {
	loc, err := time.LoadLocation(cfg.Timezone)
	if err != nil {
		// Fallback to UTC+05:30 (IST) if loading fails
		loc = time.FixedZone("IST", 5*3600+30*60)
	}

	slots := cfg.Slots
	if len(slots) == 0 {
		slots = DefaultSlots
	}

	minProfiles := cfg.MinProfilesPerSession
	maxProfiles := cfg.MaxProfilesPerSession

	if minProfiles <= 0 && cfg.MaxPerSession > 0 {
		minProfiles = cfg.MaxPerSession
	}
	if maxProfiles <= 0 && cfg.MaxPerSession > 0 {
		maxProfiles = cfg.MaxPerSession
	}

	// Default to 15 to 25 profiles per session
	if minProfiles <= 0 {
		minProfiles = 15
	}
	if maxProfiles <= 0 {
		maxProfiles = 25
	}
	if minProfiles > maxProfiles {
		minProfiles, maxProfiles = maxProfiles, minProfiles
	}

	minDelay := cfg.MinDelay
	if minDelay <= 0 {
		minDelay = 12 * time.Second
	}

	maxDelay := cfg.MaxDelay
	if maxDelay <= minDelay {
		maxDelay = minDelay + 12*time.Second
	}

	return &Governor{
		loc:                   loc,
		slots:                 slots,
		minProfilesPerSession: minProfiles,
		maxProfilesPerSession: maxProfiles,
		minDelay:              minDelay,
		maxDelay:              maxDelay,
		sessionCounts:         make(map[string]int),
		sessionLimits:         make(map[string]int),
	}
}

// Location returns the timezone location used by the governor
func (g *Governor) Location() *time.Location {
	return g.loc
}

// CurrentSlot returns the active browsing slot for the given time, or nil if outside all slots
func (g *Governor) CurrentSlot(t time.Time) *Slot {
	localTime := t.In(g.loc)
	currentMinutes := localTime.Hour()*60 + localTime.Minute()

	for i := range g.slots {
		slot := &g.slots[i]
		startMinutes := slot.StartHour*60 + slot.StartMin
		endMinutes := slot.EndHour*60 + slot.EndMin
		if currentMinutes >= startMinutes && currentMinutes < endMinutes {
			return slot
		}
	}
	return nil
}

// getOrInitSessionLimitLocked assigns a randomized profile limit between min and max profiles for a session
func (g *Governor) getOrInitSessionLimitLocked(key string) int {
	if limit, exists := g.sessionLimits[key]; exists && limit > 0 {
		return limit
	}

	spread := g.maxProfilesPerSession - g.minProfilesPerSession + 1
	rolled := g.minProfilesPerSession
	if spread > 1 {
		n, err := rand.Int(rand.Reader, big.NewInt(int64(spread)))
		if err == nil {
			rolled = g.minProfilesPerSession + int(n.Int64())
		}
	}
	g.sessionLimits[key] = rolled
	return rolled
}

// CanRequest checks whether a request is allowed at this moment
func (g *Governor) CanRequest(t time.Time) (bool, string, time.Time) {
	g.mu.Lock()
	defer g.mu.Unlock()

	slot := g.CurrentSlot(t)
	if slot == nil {
		return false, "outside_slots", g.nextSlotTimeLocked(t)
	}

	localTime := t.In(g.loc)
	key := fmt.Sprintf("%s:%d", localTime.Format("2006-01-02"), slot.ID)
	limit := g.getOrInitSessionLimitLocked(key)
	count := g.sessionCounts[key]

	if count >= limit {
		return false, "slot_quota_reached", g.nextSlotTimeLocked(t)
	}

	return true, "allowed", time.Time{}
}

// RecordRequest records an executed request and returns the count and the randomized session limit
func (g *Governor) RecordRequest(t time.Time) (int, int) {
	g.mu.Lock()
	defer g.mu.Unlock()

	slot := g.CurrentSlot(t)
	if slot == nil {
		return 0, 0
	}

	localTime := t.In(g.loc)
	key := fmt.Sprintf("%s:%d", localTime.Format("2006-01-02"), slot.ID)
	limit := g.getOrInitSessionLimitLocked(key)
	g.sessionCounts[key]++
	return g.sessionCounts[key], limit
}

// GetCurrentSessionCount returns the number of requests executed in the active slot
func (g *Governor) GetCurrentSessionCount(t time.Time) int {
	g.mu.Lock()
	defer g.mu.Unlock()

	slot := g.CurrentSlot(t)
	if slot == nil {
		return 0
	}
	localTime := t.In(g.loc)
	key := fmt.Sprintf("%s:%d", localTime.Format("2006-01-02"), slot.ID)
	return g.sessionCounts[key]
}

// GetCurrentSessionLimit returns the randomized profile limit for the current active slot
func (g *Governor) GetCurrentSessionLimit(t time.Time) int {
	g.mu.Lock()
	defer g.mu.Unlock()

	slot := g.CurrentSlot(t)
	if slot == nil {
		return g.maxProfilesPerSession
	}
	localTime := t.In(g.loc)
	key := fmt.Sprintf("%s:%d", localTime.Format("2006-01-02"), slot.ID)
	return g.getOrInitSessionLimitLocked(key)
}

// PacingDelay returns a random human browsing delay with jitter between minDelay and maxDelay
func (g *Governor) PacingDelay() time.Duration {
	minMs := g.minDelay.Milliseconds()
	maxMs := g.maxDelay.Milliseconds()
	diff := maxMs - minMs
	if diff <= 0 {
		return g.minDelay
	}

	n, err := rand.Int(rand.Reader, big.NewInt(diff))
	if err != nil {
		return g.minDelay
	}

	return time.Duration(minMs+n.Int64()) * time.Millisecond
}

// NextSlotTime calculates the start time of the next browsing slot
func (g *Governor) NextSlotTime(t time.Time) time.Time {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.nextSlotTimeLocked(t)
}

func (g *Governor) nextSlotTimeLocked(t time.Time) time.Time {
	localTime := t.In(g.loc)
	currentMinutes := localTime.Hour()*60 + localTime.Minute()

	// 1. Look for later slots today
	for i := range g.slots {
		slot := &g.slots[i]
		startMinutes := slot.StartHour*60 + slot.StartMin
		if startMinutes > currentMinutes {
			return time.Date(
				localTime.Year(), localTime.Month(), localTime.Day(),
				slot.StartHour, slot.StartMin, 0, 0, g.loc,
			)
		}
	}

	// 2. All slots today have passed -> Tomorrow's first slot
	firstSlot := &g.slots[0]
	tomorrow := localTime.AddDate(0, 0, 1)
	return time.Date(
		tomorrow.Year(), tomorrow.Month(), tomorrow.Day(),
		firstSlot.StartHour, firstSlot.StartMin, 0, 0, g.loc,
	)
}

// GetStats returns telemetry metrics for the governor
func (g *Governor) GetStats(t time.Time) GovernorStats {
	g.mu.Lock()
	defer g.mu.Unlock()

	slot := g.CurrentSlot(t)
	nextTime := g.nextSlotTimeLocked(t)

	var count int
	var limit int
	if slot != nil {
		localTime := t.In(g.loc)
		key := fmt.Sprintf("%s:%d", localTime.Format("2006-01-02"), slot.ID)
		count = g.sessionCounts[key]
		limit = g.getOrInitSessionLimitLocked(key)
	} else {
		limit = g.maxProfilesPerSession
	}

	return GovernorStats{
		ActiveSlot:   slot,
		NextSlotTime: nextTime.Format("15:04 MST"),
		SessionCount: count,
		SessionLimit: limit,
		MinProfiles:  g.minProfilesPerSession,
		MaxProfiles:  g.maxProfilesPerSession,
		IsBlackout:   slot == nil,
		Timezone:     g.loc.String(),
	}
}
