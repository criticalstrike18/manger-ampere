package hygiene

import (
	"crypto/sha256"
	"encoding/hex"
	"net/url"
	"regexp"
	"strings"
	"unicode"
)

var (
	markdownMediaRegex = regexp.MustCompile(`!\[.*?\]\(.*?\)`)
	htmlMediaRegex     = regexp.MustCompile(`(?i)<(?:img|video|audio|picture|source|iframe)[^>]*>.*?(?:</(?:video|audio|picture|iframe)>)?|<img[^>]*>`)
	markdownLinkRegex  = regexp.MustCompile(`\[([^\]]+)\]\([^)]+\)`)
	urlRegex           = regexp.MustCompile(`https?://\S+`)
	extraSpacesRegex   = regexp.MustCompile(`\s+`)
	punctuationRegex   = regexp.MustCompile(`[^\p{L}\p{N}]+`)

	// Tracking query parameters to strip
	trackingParams = map[string]bool{
		"utm_source":   true,
		"utm_medium":   true,
		"utm_campaign": true,
		"utm_term":     true,
		"utm_content":  true,
		"utm_id":       true,
		"utm_name":     true,
		"ref":          true,
		"ref_src":      true,
		"ref_url":      true,
		"fbclid":       true,
		"gclid":        true,
		"msclkid":      true,
		"mc_eid":       true,
		"s":            true, // X/Twitter share tracking
		"t":            true, // X/Twitter timestamp tracking
		"feature":      true, // YouTube feature tracker
		"gi":           true, // Medium tracking tracker
		"mkt_tok":      true, // Marketo tracking
		"_hsenc":       true, // HubSpot tracking
		"_hsmi":        true, // HubSpot tracking
	}
)

// NormalizeURL strips tracking query parameters, fragments, and trailing slashes,
// producing a stable canonical URL.
func NormalizeURL(rawURL string) string {
	trimmed := strings.TrimSpace(rawURL)
	if trimmed == "" {
		return ""
	}

	u, err := url.Parse(trimmed)
	if err != nil || u.Host == "" {
		return trimmed
	}

	// 1. Lowercase scheme and host
	u.Scheme = strings.ToLower(u.Scheme)
	u.Host = strings.ToLower(u.Host)

	// 2. Remove fragments (#section)
	u.Fragment = ""

	// 3. Strip tracking query parameters
	if u.RawQuery != "" {
		q := u.Query()
		modified := false
		for key := range q {
			lowerKey := strings.ToLower(key)
			if trackingParams[lowerKey] || strings.HasPrefix(lowerKey, "utm_") {
				q.Del(key)
				modified = true
			}
		}
		if modified {
			u.RawQuery = q.Encode()
		}
	}

	// 4. Normalize trailing slash on path (keep root / intact)
	if len(u.Path) > 1 && strings.HasSuffix(u.Path, "/") {
		u.Path = strings.TrimSuffix(u.Path, "/")
	}

	return u.String()
}

// CanonicalArticleID derives a stable, deduplicated article ID.
// For Reddit, Twitter, Bluesky, and Hacker News, native platform IDs are preserved.
// For web/RSS/newsletters with empty IDs, URL IDs, or IDs containing query params,
// it generates a deterministic SHA-256 hash from the normalized URL.
func CanonicalArticleID(sourceCode, rawID, normalizedURL string) string {
	trimmedID := strings.TrimSpace(rawID)
	lowerSource := strings.ToLower(strings.TrimSpace(sourceCode))

	// Native platform IDs to preserve
	if lowerSource == "reddit" && strings.HasPrefix(trimmedID, "t3_") {
		return trimmedID
	}
	if lowerSource == "twitter_x" && trimmedID != "" && !strings.Contains(trimmedID, "/") {
		return trimmedID
	}
	if lowerSource == "bluesky" && trimmedID != "" {
		return trimmedID
	}
	if lowerSource == "hacker_news" && trimmedID != "" {
		return trimmedID
	}

	// If rawID is a clean UUID or alphanumeric slug without URL prefixes or query params
	if trimmedID != "" &&
		!strings.HasPrefix(trimmedID, "http://") &&
		!strings.HasPrefix(trimmedID, "https://") &&
		!strings.Contains(trimmedID, "?") &&
		!strings.Contains(trimmedID, "/") {
		return trimmedID
	}

	// If ID is empty or a URL (which may have had tracking parameters), hash normalized URL
	targetForHash := normalizedURL
	if targetForHash == "" {
		targetForHash = trimmedID
	}
	if targetForHash == "" {
		return ""
	}

	h := sha256.Sum256([]byte(targetForHash))
	hashHex := hex.EncodeToString(h[:])

	prefix := "art_"
	if strings.Contains(lowerSource, "rss") || lowerSource == "atom" {
		prefix = "rss_"
	}
	return prefix + hashHex[:20]
}

// ComputeContentHash computes a content fingerprint of substantive text,
// stripping punctuation and extra whitespace to detect verbatim copy-paste syndication.
func ComputeContentHash(content string) string {
	clean := strings.ToLower(strings.TrimSpace(content))
	if clean == "" {
		return ""
	}

	// Strip markdown and HTML tags
	clean = markdownMediaRegex.ReplaceAllString(clean, " ")
	clean = htmlMediaRegex.ReplaceAllString(clean, " ")
	clean = markdownLinkRegex.ReplaceAllString(clean, "$1")
	clean = urlRegex.ReplaceAllString(clean, " ")
	clean = punctuationRegex.ReplaceAllString(clean, "")
	clean = strings.TrimSpace(extraSpacesRegex.ReplaceAllString(clean, " "))

	// Minimum substantive text length: 40 characters
	if len(clean) < 40 {
		return ""
	}

	// Take first 800 substantive characters for fingerprinting
	if len(clean) > 800 {
		clean = clean[:800]
	}

	h := sha256.Sum256([]byte(clean))
	return hex.EncodeToString(h[:16]) // 32 hex chars
}

// CleanAndEvaluateComment evaluates a comment body and author for structural substance and hygiene.
// It strips media tags (gifs, memes, inline images) and checks whether substantive text remains.
// Comments failing length (<35 chars), word count (<6 words), or matching bot/deleted signatures are dropped.
func CleanAndEvaluateComment(body, author string) (cleanBody string, keep bool, reason string) {
	trimmed := strings.TrimSpace(body)
	if trimmed == "" {
		return "", false, "empty_body"
	}

	lower := strings.ToLower(trimmed)

	// 1. Drop deleted / removed placeholders
	if lower == "[deleted]" || lower == "[removed]" || lower == "[ removed by reddit ]" || lower == "[deleted by user]" {
		return "", false, "deleted_or_removed"
	}

	// 2. Drop automated bots & sticky notices
	if strings.EqualFold(author, "AutoModerator") || strings.HasSuffix(strings.ToLower(author), "bot") {
		if strings.EqualFold(author, "AutoModerator") || strings.Contains(lower, "i am a bot") || strings.Contains(lower, "action was performed automatically") {
			return "", false, "automated_bot_signature"
		}
	}
	if strings.Contains(lower, "i am a bot, and this action was performed automatically") ||
		strings.Contains(lower, "action was performed automatically. please contact the moderators") {
		return "", false, "automated_bot_signature"
	}

	// 3. Strip media tags (Giphy embeds, inline reddit emojis, html img/video)
	stripped := markdownMediaRegex.ReplaceAllString(trimmed, " ")
	stripped = htmlMediaRegex.ReplaceAllString(stripped, " ")
	stripped = markdownLinkRegex.ReplaceAllString(stripped, "$1") // preserve link text
	cleanBody = strings.TrimSpace(extraSpacesRegex.ReplaceAllString(stripped, " "))

	if cleanBody == "" {
		return "", false, "media_only_no_text"
	}

	// 4. Calculate residual substantive text (stripping URLs)
	residual := urlRegex.ReplaceAllString(cleanBody, " ")
	residual = strings.TrimSpace(extraSpacesRegex.ReplaceAllString(residual, " "))

	// Count words in residual text
	words := strings.Fields(residual)
	charCount := len(residual)

	// Substantive thresholds for comments: >= 35 characters AND >= 6 words
	if charCount < 35 || len(words) < 6 {
		return cleanBody, false, "insufficient_comment_substance"
	}

	return cleanBody, true, "substantive_comment"
}

// CleanAndEvaluateTweet evaluates a tweet text for substance.
// Strips t.co / media URLs and drops pure image drops, reaction memes, or low-effort tweets.
func CleanAndEvaluateTweet(text string) (cleanText string, keep bool, reason string) {
	trimmed := strings.TrimSpace(text)
	if trimmed == "" {
		return "", false, "empty_tweet"
	}

	stripped := markdownMediaRegex.ReplaceAllString(trimmed, " ")
	stripped = htmlMediaRegex.ReplaceAllString(stripped, " ")
	cleanText = strings.TrimSpace(extraSpacesRegex.ReplaceAllString(stripped, " "))

	lower := strings.ToLower(cleanText)
	if strings.HasPrefix(lower, "test post") || strings.HasPrefix(lower, "testing 123") {
		return "", false, "test_post"
	}

	residual := urlRegex.ReplaceAllString(cleanText, " ")
	residual = strings.TrimSpace(extraSpacesRegex.ReplaceAllString(residual, " "))

	words := strings.Fields(residual)
	charCount := len(residual)

	// Substantive threshold for tweets: >= 35 characters AND >= 6 words
	if charCount < 35 || len(words) < 6 {
		return cleanText, false, "insufficient_tweet_substance"
	}

	return cleanText, true, "substantive_tweet"
}

// CleanAndEvaluateBlueskyPost evaluates a Bluesky post text for substance.
func CleanAndEvaluateBlueskyPost(text string) (cleanText string, keep bool, reason string) {
	trimmed := strings.TrimSpace(text)
	if trimmed == "" {
		return "", false, "empty_bluesky_post"
	}

	lower := strings.ToLower(trimmed)
	if strings.HasPrefix(lower, "hello bluesky") || strings.HasPrefix(lower, "good morning") || strings.HasPrefix(lower, "test post") {
		return "", false, "fluff_or_greeting"
	}

	stripped := markdownMediaRegex.ReplaceAllString(trimmed, " ")
	stripped = htmlMediaRegex.ReplaceAllString(stripped, " ")
	cleanText = strings.TrimSpace(extraSpacesRegex.ReplaceAllString(stripped, " "))

	residual := urlRegex.ReplaceAllString(cleanText, " ")
	residual = strings.TrimSpace(extraSpacesRegex.ReplaceAllString(residual, " "))

	words := strings.Fields(residual)
	charCount := len(residual)

	if charCount < 35 || len(words) < 6 {
		return cleanText, false, "insufficient_bluesky_substance"
	}

	return cleanText, true, "substantive_bluesky_post"
}

// CleanAndEvaluateRedditPost evaluates Reddit posts across ANY vertical based purely on structural hygiene.
func CleanAndEvaluateRedditPost(title, selftext, flair string, score, commentsCount int64) (cleanSelftext string, keep bool, reason string) {
	cleanTitle := strings.TrimSpace(title)
	if cleanTitle == "" || len(cleanTitle) < 10 {
		return "", false, "title_too_short"
	}

	lowerTitle := strings.ToLower(cleanTitle)
	if lowerTitle == "[deleted by user]" || lowerTitle == "[removed]" {
		return "", false, "deleted_post"
	}

	if score < 0 {
		return "", false, "net_negative_score"
	}

	strippedContent := markdownMediaRegex.ReplaceAllString(selftext, " ")
	strippedContent = htmlMediaRegex.ReplaceAllString(strippedContent, " ")
	cleanSelftext = strings.TrimSpace(extraSpacesRegex.ReplaceAllString(strippedContent, " "))

	lowerContent := strings.ToLower(cleanSelftext)
	if lowerContent == "[removed]" || lowerContent == "[deleted]" {
		cleanSelftext = ""
	}

	flairLower := strings.ToLower(flair)
	if flairLower == "meme" || flairLower == "shitpost" || flairLower == "humor" || flairLower == "rant" {
		return "", false, "flair_blacklist"
	}

	titleWords := strings.Fields(cleanTitle)
	if len(titleWords) < 3 {
		return "", false, "title_too_few_words"
	}

	return cleanSelftext, true, "substantive_reddit_post"
}

// CountWords counts the number of non-empty whitespace-delimited words
func CountWords(s string) int {
	return len(strings.Fields(s))
}

// HasSufficientLetters checks whether a string contains at least minLetters alphabetic characters
func HasSufficientLetters(s string, minLetters int) bool {
	count := 0
	for _, r := range s {
		if unicode.IsLetter(r) {
			count++
			if count >= minLetters {
				return true
			}
		}
	}
	return false
}
