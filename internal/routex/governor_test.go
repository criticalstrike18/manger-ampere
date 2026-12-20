package routex

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestGovernorSlotDetection(t *testing.T) {
	loc, _ := time.LoadLocation("Asia/Kolkata")
	gov := NewGovernor(GovernorConfig{
		Timezone:              "Asia/Kolkata",
		MinProfilesPerSession: 15,
		MaxProfilesPerSession: 25,
		MinDelay:              12 * time.Second,
		MaxDelay:              24 * time.Second,
	})

	testCases := []struct {
		name       string
		hour       int
		minute     int
		expectSlot bool
		slotID     int
	}{
		{"04:00 AM Night Sleep (Blackout)", 4, 0, false, 0},
		{"08:29 AM Just Before Slot 1", 8, 29, false, 0},
		{"08:30 AM Slot 1 Start", 8, 30, true, 1},
		{"09:00 AM Slot 1 Middle", 9, 0, true, 1},
		{"09:30 AM Slot 1 End (Outside)", 9, 30, false, 0},
		{"12:00 PM Slot 2 (Late Morning)", 12, 0, true, 2},
		{"15:30 PM Slot 3 (Afternoon Break)", 15, 30, true, 3},
		{"19:00 PM Slot 4 (Evening Prime)", 19, 0, true, 4},
		{"22:00 PM Slot 5 (Night Wind-down)", 22, 0, true, 5},
		{"23:15 PM Late Night Sleep (Blackout)", 23, 15, false, 0},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			testTime := time.Date(2026, 9, 25, tc.hour, tc.minute, 0, 0, loc)
			slot := gov.CurrentSlot(testTime)

			if tc.expectSlot {
				if slot == nil {
					t.Fatalf("expected slot %d at %02d:%02d, got nil", tc.slotID, tc.hour, tc.minute)
				}
				if slot.ID != tc.slotID {
					t.Fatalf("expected slot ID %d, got %d", tc.slotID, slot.ID)
				}
			} else {
				if slot != nil {
					t.Fatalf("expected no slot at %02d:%02d, got slot %d (%s)", tc.hour, tc.minute, slot.ID, slot.Name)
				}
			}
		})
	}
}

func TestGovernorRandomizedProfileLimit(t *testing.T) {
	loc, _ := time.LoadLocation("Asia/Kolkata")
	minP := 15
	maxP := 25
	gov := NewGovernor(GovernorConfig{
		Timezone:              "Asia/Kolkata",
		MinProfilesPerSession: minP,
		MaxProfilesPerSession: maxP,
	})

	observedLimits := make(map[int]bool)

	// Test across multiple days and slots
	for day := 1; day <= 10; day++ {
		for _, slot := range DefaultSlots {
			slotTime := time.Date(2026, 9, day, slot.StartHour, slot.StartMin+5, 0, 0, loc)
			limit := gov.GetCurrentSessionLimit(slotTime)

			if limit < minP || limit > maxP {
				t.Fatalf("rolled limit %d outside expected range [%d, %d]", limit, minP, maxP)
			}
			observedLimits[limit] = true
		}
	}

	// Over 50 sessions, there should be multiple distinct random limits between 15 and 25
	if len(observedLimits) < 3 {
		t.Fatalf("expected variance in randomized session limits, only observed: %v", observedLimits)
	}
}

func TestGovernorSessionQuotaEnforcement(t *testing.T) {
	loc, _ := time.LoadLocation("Asia/Kolkata")
	gov := NewGovernor(GovernorConfig{
		Timezone:              "Asia/Kolkata",
		MinProfilesPerSession: 15,
		MaxProfilesPerSession: 25,
		MinDelay:              12 * time.Second,
		MaxDelay:              24 * time.Second,
	})

	slotTime := time.Date(2026, 9, 25, 8, 45, 0, 0, loc) // Slot 1
	limit := gov.GetCurrentSessionLimit(slotTime)
	if limit < 15 || limit > 25 {
		t.Fatalf("initial session limit %d outside [15, 25]", limit)
	}

	// Make requests up to the rolled limit
	for i := 1; i <= limit; i++ {
		allowed, reason, _ := gov.CanRequest(slotTime)
		if !allowed {
			t.Fatalf("request %d should have been allowed (limit=%d), got reason: %s", i, limit, reason)
		}
		count, rolledLimit := gov.RecordRequest(slotTime)
		if count != i {
			t.Fatalf("expected recorded count %d, got %d", i, count)
		}
		if rolledLimit != limit {
			t.Fatalf("session limit changed mid-session from %d to %d", limit, rolledLimit)
		}
	}

	// Next request should be blocked by quota
	allowed, reason, nextSlot := gov.CanRequest(slotTime)
	if allowed {
		t.Fatalf("request above quota (%d) should be blocked", limit)
	}
	if reason != "slot_quota_reached" {
		t.Fatalf("expected reason 'slot_quota_reached', got '%s'", reason)
	}
	expectedNextHour := 11
	expectedNextMin := 45
	if nextSlot.Hour() != expectedNextHour || nextSlot.Minute() != expectedNextMin {
		t.Fatalf("expected next slot at %02d:%02d, got %02d:%02d",
			expectedNextHour, expectedNextMin, nextSlot.Hour(), nextSlot.Minute())
	}
}

func TestGovernorNextSlotCalculation(t *testing.T) {
	loc, _ := time.LoadLocation("Asia/Kolkata")
	gov := NewGovernor(GovernorConfig{
		Timezone: "Asia/Kolkata",
	})

	// 1. In early morning (04:00 AM) -> next is Slot 1 today at 08:30 AM
	earlyMorning := time.Date(2026, 9, 25, 4, 0, 0, 0, loc)
	next1 := gov.NextSlotTime(earlyMorning)
	if next1.Day() != 25 || next1.Hour() != 8 || next1.Minute() != 30 {
		t.Fatalf("expected next slot 2026-09-25 08:30, got %s", next1.Format("2006-01-02 15:04"))
	}

	// 2. Between Slot 1 and Slot 2 (10:15 AM) -> next is Slot 2 today at 11:45 AM
	midMorning := time.Date(2026, 9, 25, 10, 15, 0, 0, loc)
	next2 := gov.NextSlotTime(midMorning)
	if next2.Day() != 25 || next2.Hour() != 11 || next2.Minute() != 45 {
		t.Fatalf("expected next slot 2026-09-25 11:45, got %s", next2.Format("2006-01-02 15:04"))
	}

	// 3. Late night after Slot 5 (23:15 PM) -> next is Slot 1 TOMORROW at 08:30 AM
	lateNight := time.Date(2026, 9, 25, 23, 15, 0, 0, loc)
	next3 := gov.NextSlotTime(lateNight)
	if next3.Day() != 26 || next3.Hour() != 8 || next3.Minute() != 30 {
		t.Fatalf("expected next slot 2026-09-26 08:30, got %s", next3.Format("2006-01-02 15:04"))
	}
}

func TestGovernorPacingDelay(t *testing.T) {
	gov := NewGovernor(GovernorConfig{
		MinDelay: 10 * time.Second,
		MaxDelay: 20 * time.Second,
	})

	for i := 0; i < 50; i++ {
		delay := gov.PacingDelay()
		if delay < 10*time.Second || delay > 20*time.Second {
			t.Fatalf("delay %v outside expected range [10s, 20s]", delay)
		}
	}
}

func TestIsNewerTweetIDAndWatermarkClient(t *testing.T) {
	if !isNewerTweetID("2128071428742267086", "") {
		t.Fatalf("expected non-empty ID to be newer than empty")
	}
	if !isNewerTweetID("10000000000000000000", "9999999999999999999") {
		t.Fatalf("expected 20-digit ID to be newer than 19-digit ID")
	}
	if isNewerTweetID("2127000000000000000", "2128000000000000000") {
		t.Fatalf("did not expect older ID to be treated as newer")
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/tweets":
			_ = json.NewEncoder(w).Encode(map[string]interface{}{
				"status":              "success",
				"username":            "karpathy",
				"source_used":         "android",
				"count":               0,
				"current_tweet_count": 10180,
				"tweets":              []interface{}{},
			})
		case "/karpathy":
			_ = json.NewEncoder(w).Encode(map[string]interface{}{
				"code": 200,
				"user": map[string]interface{}{"tweets": 10181},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	c := NewClient(srv.URL)
	c.fxTwitterBase = srv.URL

	resp, err := c.FetchUserTweets(context.Background(), "karpathy", 48, 20, 0)
	if err != nil {
		t.Fatalf("FetchUserTweets failed: %v", err)
	}
	if resp.CurrentTweetCount != 10180 {
		t.Fatalf("expected CurrentTweetCount=10180, got %d", resp.CurrentTweetCount)
	}

	cnt, err := c.FetchFxTwitterLifetimeTweets(context.Background(), "karpathy")
	if err != nil {
		t.Fatalf("FetchFxTwitterLifetimeTweets failed: %v", err)
	}
	if cnt != 10181 {
		t.Fatalf("expected 10181 lifetime tweets, got %d", cnt)
	}
}
