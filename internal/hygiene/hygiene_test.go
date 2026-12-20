package hygiene

import (
	"testing"
)

func TestCleanAndEvaluateComment(t *testing.T) {
	tests := []struct {
		name         string
		author       string
		body         string
		expectedKeep bool
		expectedBody string
	}{
		{
			name:         "Pure GIF reaction dropped",
			author:       "pakbu0w",
			body:         "![gif](giphy|3oKIPlLZEbEbacWqOc)",
			expectedKeep: false,
		},
		{
			name:         "Deleted placeholder dropped",
			author:       "paf67vm",
			body:         "[ Removed by Reddit ]",
			expectedKeep: false,
		},
		{
			name:         "AutoModerator bot dropped",
			author:       "AutoModerator",
			body:         "Thanks for reporting an issue. Please consult our subreddit rules before posting.",
			expectedKeep: false,
		},
		{
			name:         "Short low effort comment dropped",
			author:       "payncnm",
			body:         "I second that.",
			expectedKeep: false,
		},
		{
			name:         "Substantive comment with GIF stripped",
			author:       "pafbuio",
			body:         "using this effort , you opened a black hole for tokens , good bye tokens.\n\n![gif](giphy|6G1BhuIWyVEhG)",
			expectedKeep: true,
			expectedBody: "using this effort , you opened a black hole for tokens , good bye tokens.",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cleanBody, keep, _ := CleanAndEvaluateComment(tc.body, tc.author)
			if keep != tc.expectedKeep {
				t.Fatalf("expected keep=%v, got %v (cleanBody: %q)", tc.expectedKeep, keep, cleanBody)
			}
			if tc.expectedKeep && cleanBody != tc.expectedBody {
				t.Errorf("expected cleanBody=%q, got %q", tc.expectedBody, cleanBody)
			}
		})
	}
}

func TestCleanAndEvaluateTweet(t *testing.T) {
	tests := []struct {
		name         string
		text         string
		expectedKeep bool
	}{
		{
			name:         "Short reaction tweet (@pmarca: Absolutely not.)",
			text:         "Absolutely not.",
			expectedKeep: false,
		},
		{
			name:         "Pure media link tweet",
			text:         "https://t.co/pdT8zwlV4A",
			expectedKeep: false,
		},
		{
			name:         "Substantive tweet with link",
			text:         "For more details on our safety benchmarks, read the full Alignment Science paper here: https://t.co/yShNu99MQm",
			expectedKeep: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, keep, _ := CleanAndEvaluateTweet(tc.text)
			if keep != tc.expectedKeep {
				t.Fatalf("expected keep=%v, got %v", tc.expectedKeep, keep)
			}
		})
	}
}

func TestNormalizeURL(t *testing.T) {
	tests := []struct {
		name     string
		input    string
		expected string
	}{
		{
			name:     "Strips UTM parameters",
			input:    "https://variety.com/2026/film/box-office-record/?utm_source=twitter&utm_medium=social&utm_campaign=daily",
			expected: "https://variety.com/2026/film/box-office-record",
		},
		{
			name:     "Strips ref, s, t tracking and fragment",
			input:    "https://x.com/karpathy/status/1838123456789?s=20&t=abcdef#replies",
			expected: "https://x.com/karpathy/status/1838123456789",
		},
		{
			name:     "Preserves non-tracking query parameters",
			input:    "https://news.ycombinator.com/item?id=41600000&utm_source=newsletter",
			expected: "https://news.ycombinator.com/item?id=41600000",
		},
		{
			name:     "Lowercases scheme and domain, trims trailing slash",
			input:    "HTTPS://WWW.Bloomberg.COM/news/articles/2026-09-25/openai-update/",
			expected: "https://www.bloomberg.com/news/articles/2026-09-25/openai-update",
		},
		{
			name:     "Keeps root slash",
			input:    "https://techcrunch.com/",
			expected: "https://techcrunch.com/",
		},
		{
			name:     "Handles empty or plain string gracefully",
			input:    "",
			expected: "",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := NormalizeURL(tc.input)
			if got != tc.expected {
				t.Errorf("NormalizeURL(%q) = %q, expected %q", tc.input, got, tc.expected)
			}
		})
	}
}

func TestCanonicalArticleID(t *testing.T) {
	// 1. Native Reddit ID preserved
	redditID := CanonicalArticleID("reddit", "t3_1abc123", "https://reddit.com/r/LocalLLaMA/comments/1abc123")
	if redditID != "t3_1abc123" {
		t.Errorf("Expected Reddit ID preserved, got %q", redditID)
	}

	// 2. Native Twitter ID preserved
	tweetID := CanonicalArticleID("twitter_x", "1839123456789012345", "https://x.com/sama/status/1839123456789012345")
	if tweetID != "1839123456789012345" {
		t.Errorf("Expected Twitter ID preserved, got %q", tweetID)
	}

	// 3. RSS with URL as ID produces stable hash
	url1 := "https://variety.com/2026/film/box-office-record?utm_source=feed"
	url2 := "https://variety.com/2026/film/box-office-record?ref=homepage"
	norm1 := NormalizeURL(url1)
	norm2 := NormalizeURL(url2)

	id1 := CanonicalArticleID("rss", url1, norm1)
	id2 := CanonicalArticleID("rss", "", norm2)

	if id1 == "" || id2 == "" {
		t.Fatalf("Generated RSS ID should not be empty")
	}
	if id1 != id2 {
		t.Errorf("Expected identical canonical IDs for URLs differing only by tracking params: id1=%s, id2=%s", id1, id2)
	}
}

func TestComputeContentHash(t *testing.T) {
	text1 := "OpenAI today published a comprehensive technical report detailing their new reasoning model architectures and benchmark performance across mathematics, coding, and scientific reasoning tasks."
	text2 := "  OpenAI today published a comprehensive technical report detailing their new reasoning model architectures, and benchmark performance across mathematics, coding, and scientific reasoning tasks!  \n"
	diffText := "Anthropic today announced new features for Claude Sonnet including expanded context window handling and tool usage."

	h1 := ComputeContentHash(text1)
	h2 := ComputeContentHash(text2)
	hDiff := ComputeContentHash(diffText)

	if h1 == "" || h2 == "" || hDiff == "" {
		t.Fatalf("Content hashes should not be empty")
	}
	if h1 != h2 {
		t.Errorf("Expected identical content hash for identical copy with minor punctuation/whitespace diffs: h1=%s, h2=%s", h1, h2)
	}
	if h1 == hDiff {
		t.Errorf("Expected different content hash for different content")
	}
}
