package discoverer

import (
	"context"
	"testing"
	"time"

	"manger-ampere/internal/db"
	"manger-ampere/internal/monitor"
	"manger-ampere/proto/scraperpb"
)

func TestDiscovererVerticalSubreddits(t *testing.T) {
	if subs := verticalSubreddits["entertainment"]; subs != "television,movies,boxoffice,anime" {
		t.Fatalf("expected entertainment subreddits, got %s", subs)
	}
	if subs := verticalSubreddits["entertainments"]; subs != "television,movies,boxoffice,anime" {
		t.Fatalf("expected entertainments subreddits alias, got %s", subs)
	}
	if subs := verticalSubreddits["startups"]; subs != "startups,entrepreneur,ycombinator" {
		t.Fatalf("expected startups subreddits, got %s", subs)
	}
}

func TestDiscovererEntertainmentFlow(t *testing.T) {
	memStore := db.NewMemoryStore()
	mon, _ := monitor.New(monitor.Config{NodeID: "test-node"})
	disc := New(memStore, mon)

	articles := []*scraperpb.Article{
		{
			Title: "Grand Theft Auto VI Hollywood Trailer",
		},
		{
			Title: "Grand Theft Auto VI Leak Confirmed",
		},
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	disc.ProcessArticles(ctx, articles, "rss", "entertainment")

	task, err := memStore.LeaseNextTask(ctx, "test-node", nil, 5*time.Second)
	if err != nil {
		t.Fatalf("failed to lease task: %v", err)
	}
	if task == nil {
		t.Fatalf("expected dynamic discovery task to be leased, got nil")
	}
	if task.Vertical != "entertainment" {
		t.Fatalf("expected vertical to be entertainment, got %s", task.Vertical)
	}
}
