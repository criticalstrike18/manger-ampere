package registry

import (
	"testing"
	"time"

	"manger-ampere/proto/scraperpb"
)

func TestRegistryIPRateLimitingAndCooldown(t *testing.T) {
	reg := New()

	// Register 2 workers with different IPs
	reg.Register("worker-01", "152.67.10.1:45120", nil)
	reg.Register("worker-02", "129.150.20.2:48330", nil)

	// Both workers are initially eligible for twitter_x
	w := reg.FindEligibleWorker("twitter_x", "@sama")
	if w == nil {
		t.Fatalf("Expected eligible worker, got nil")
	}

	// Trigger cooldown for worker-01's IP on twitter_x
	reg.RecordCooldown("152.67.10.1", "twitter_x", 10*time.Minute)

	// Mark worker-02 as busy so worker-01 is the only idle worker
	reg.SetWorkerBusy("worker-02", nil)

	// worker-01 should NOT be eligible for twitter_x due to IP cooldown
	wBlocked := reg.FindEligibleWorker("twitter_x", "@karpathy")
	if wBlocked != nil {
		t.Fatalf("Expected nil worker due to IP cooldown, got %s", wBlocked.NodeID)
	}

	// BUT worker-01 SHOULD still be completely eligible for hacker_news or reddit!
	wEligible := reg.FindEligibleWorker("hacker_news", "top")
	if wEligible == nil || wEligible.NodeID != "worker-01" {
		t.Fatalf("Expected worker-01 to be eligible for hacker_news, got %v", wEligible)
	}

	// Free worker-02
	reg.SetWorkerFree("worker-02")

	// Now worker-02 can take the twitter_x task
	wTwitter := reg.FindEligibleWorker("twitter_x", "@sama")
	if wTwitter == nil || wTwitter.NodeID != "worker-02" {
		t.Fatalf("Expected worker-02 to pick up twitter_x, got %v", wTwitter)
	}
}

func TestRegistryHardBlock(t *testing.T) {
	reg := New()

	reg.Register("worker-01", "152.67.10.1:45120", nil)

	// Trigger permanent hard block on reddit (e.g. repeated 403s / Cloudflare ban)
	reg.RecordHardBlock("152.67.10.1", "reddit")

	w := reg.FindEligibleWorker("reddit", "r/LocalLLaMA")
	if w != nil {
		t.Fatalf("Expected nil due to hard block, got %s", w.NodeID)
	}

	// Should still be eligible for rss
	wRSS := reg.FindEligibleWorker("rss", "https://openai.com/feed.xml")
	if wRSS == nil || wRSS.NodeID != "worker-01" {
		t.Fatalf("Expected worker-01 eligible for rss, got %v", wRSS)
	}
}

func TestDynamicFleetPlatformLimits(t *testing.T) {
	reg := New()

	// Fleet size = 1 (small fleet <= 2)
	reg.Register("micro-01", "10.0.0.1:5000", nil)

	usage := reg.GetWorkerPlatformUsage("micro-01", "twitter_x")
	// 85% of 15 = 13 requests/hour
	if usage.HourlyLimit != 13 {
		t.Fatalf("Expected 13 req/hr for twitter_x with 1 worker (85%% threshold), got %d", usage.HourlyLimit)
	}

	redditUsage := reg.GetWorkerPlatformUsage("micro-01", "reddit")
	// 85% of 60 = 51 requests/hour
	if redditUsage.HourlyLimit != 51 {
		t.Fatalf("Expected 51 req/hr for reddit with 1 worker (85%% threshold), got %d", redditUsage.HourlyLimit)
	}

	// Now scale up fleet to 4 workers (fleet size >= 3)
	reg.Register("micro-02", "10.0.0.2:5000", nil)
	reg.Register("micro-03", "10.0.0.3:5000", nil)
	reg.Register("micro-04", "10.0.0.4:5000", nil)

	usageMulti := reg.GetWorkerPlatformUsage("micro-01", "twitter_x")
	// Multi-worker fleet limit = 12 requests/hour per worker
	if usageMulti.HourlyLimit != 12 {
		t.Fatalf("Expected 12 req/hr for twitter_x with 4 workers, got %d", usageMulti.HourlyLimit)
	}

	redditMulti := reg.GetWorkerPlatformUsage("micro-01", "reddit")
	// Multi-worker fleet limit = 50 requests/hour per worker
	if redditMulti.HourlyLimit != 50 {
		t.Fatalf("Expected 50 req/hr for reddit with 4 workers, got %d", redditMulti.HourlyLimit)
	}
}

func TestRestIntervalAndIneligibleSources(t *testing.T) {
	reg := New()
	reg.Register("micro-01", "10.0.0.1:5000", nil)

	// Assign twitter_x task to worker
	task := &scraperpb.TaskAssignment{
		TaskId:     "task-tw-01",
		SourceCode: "twitter_x",
		Target:     "sama",
	}
	reg.SetWorkerBusy("micro-01", task)
	reg.SetWorkerFree("micro-01")

	// Worker should now be resting from twitter_x
	usage := reg.GetWorkerPlatformUsage("micro-01", "twitter_x")
	if !usage.IsResting {
		t.Fatalf("Expected worker to be marked resting from twitter_x")
	}

	// FindEligibleWorker for twitter_x should return nil because worker is resting
	wTw := reg.FindEligibleWorker("twitter_x", "karpathy")
	if wTw != nil {
		t.Fatalf("Expected nil worker for twitter_x during rest interval, got %s", wTw.NodeID)
	}

	// Ineligible sources should include twitter_x
	ineligible := reg.GetIneligibleSources()
	foundTwitter := false
	for _, src := range ineligible {
		if src == "twitter_x" {
			foundTwitter = true
			break
		}
	}
	if !foundTwitter {
		t.Fatalf("Expected twitter_x to be in ineligible sources list, got %v", ineligible)
	}

	// But worker SHOULD be completely eligible for reddit and rss!
	wReddit := reg.FindEligibleWorker("reddit", "r/LocalLLaMA")
	if wReddit == nil || wReddit.NodeID != "micro-01" {
		t.Fatalf("Expected micro-01 to be eligible for reddit while resting from twitter_x, got %v", wReddit)
	}

	wRSS := reg.FindEligibleWorker("rss", "https://openai.com/feed.xml")
	if wRSS == nil || wRSS.NodeID != "micro-01" {
		t.Fatalf("Expected micro-01 to be eligible for rss while resting from twitter_x, got %v", wRSS)
	}
}

func TestFairFleetLoadBalancing(t *testing.T) {
	reg := New()
	reg.Register("micro-01", "10.0.0.1:5000", nil)
	reg.Register("micro-02", "10.0.0.2:5000", nil)
	reg.Register("micro-03", "10.0.0.3:5000", nil)

	// Simulate micro-01 and micro-02 having scraped twitter_x 10 minutes ago
	tenMinsAgo := time.Now().Add(-10 * time.Minute)
	reg.mu.Lock()
	reg.ipLedger["10.0.0.1"].PlatformRequests["twitter_x"] = []time.Time{tenMinsAgo}
	reg.ipLedger["10.0.0.1"].PlatformLastUsed["twitter_x"] = tenMinsAgo
	reg.ipLedger["10.0.0.2"].PlatformRequests["twitter_x"] = []time.Time{tenMinsAgo}
	reg.ipLedger["10.0.0.2"].PlatformLastUsed["twitter_x"] = tenMinsAgo
	// micro-03 has 0 scrapes
	reg.mu.Unlock()

	// Dispatcher looking for an eligible worker must select micro-03!
	w := reg.FindEligibleWorker("twitter_x", "sama")
	if w == nil || w.NodeID != "micro-03" {
		t.Fatalf("Expected least-used worker micro-03 to be chosen, got %v", w)
	}
}

