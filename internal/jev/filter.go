package jev

import (
	"context"
	"fmt"
	"strings"
	"time"

	"manger-ampere/internal/db"
)

var startupArchetypes = map[string]string{
	"fundraise_milestone": "Series A-C institutional equity round or valuation report",
	"startup_pivot":       "Business model pivot, radical restructuring, or product reboot",
	"shutdown_or_failure": "Startup bankruptcy, liquidation, or post-mortem",
	"acquisition":         "Strategic tech M&A, talent acquisition, or consolidation",
	"founder_pushback":    "Founder dispute, cap table fight, or VC term sheet controversy",
}

var defaultArchetypesByVertical = map[string]map[string]string{
	"ai": {
		"frontier_model_launch":   "Frontier model release, weights drop, or landmark paper",
		"inference_efficiency":    "Inference optimization, quantization, or runtime speedup",
		"hardware_silicon":        "GPU cluster milestone, TPU release, or custom silicon",
		"talent_exodus_or_drama":  "Key researcher departure, leadership drama, or safety resignation",
		"regulatory_or_copyright": "Copyright lawsuit, government mandate, or IP investigation",
		"benchmark_overfitting":   "Controversy over saturated or gamed evaluation benchmarks",
	},
	"software": {
		"framework_release":      "Major release of popular runtime, language, or compiler",
		"outage_postmortem":      "Cloud service outage, infrastructure failure postmortem",
		"security_vulnerability": "Critical CVE, supply chain attack, zero-day exploit",
		"developer_experience":   "Tooling upgrade, package manager, or workflow improvement",
		"tech_debt_backlash":     "Complexity fatigue, architecture rewrite, or regression debate",
	},
	"startup":     startupArchetypes,
	"startups":    startupArchetypes,
	"investments": startupArchetypes,
	"entertainment": {
		"box_office_milestone":          "Opening weekend gross, theatrical performance records",
		"streaming_pricing_hike":        "Subscription price increase or tier change",
		"production_standoff_or_strike": "Union strike, filming stoppage, or studio dispute",
		"ip_licensing_war":              "Streaming rights bidding war, franchise renewal",
		"executive_turnover":            "Studio head firing, leadership restructuring",
		"show_cancellation_backlash":    "Fan campaign or public outcry over sudden series cancel",
		"theatrical_window_shortening":  "Early digital VOD release or window collapse",
		"studio_consolidation":          "Major entertainment studio buyout or merger",
	},
}

var fallbackArchetypes = map[string]string{
	"primary_announcement":    "Official release or core milestone",
	"technical_critique":      "Technical audit or benchmark analysis",
	"controversy_or_pushback": "Industry debate, controversy, or pushback",
	"ecosystem_event":         "Ecosystem milestone or conference",
	"outage_or_vulnerability": "Security issue or system downtime",
	"routine_update":          "Minor patch, routine maintenance, or typo fix",
}

// ResolveVerticalFromArchetype determines the canonical vertical based on archetype and content semantics.
// It guarantees that the returned vertical is strictly one of: "ai", "entertainment", "startup", "software"
// (prefixed with "content_" if the input had it).
func ResolveVerticalFromArchetype(rawVertical, archetype, title string) string {
	rawNorm := strings.ToLower(strings.TrimSpace(rawVertical))
	hasContentPrefix := strings.HasPrefix(rawNorm, "content_")
	cleanRaw := strings.TrimPrefix(rawNorm, "content_")

	base := ""

	// 1. JEV Archetype has HIGHEST authority when domain-specific
	switch archetype {
	case "fundraise_milestone", "startup_pivot", "shutdown_or_failure",
		"acquisition", "founder_pushback":
		base = "startup"

	case "framework_release", "outage_postmortem", "security_vulnerability",
		"developer_experience", "tech_debt_backlash", "outage_or_vulnerability":
		base = "software"

	case "box_office_milestone", "streaming_pricing_hike", "production_standoff_or_strike",
		"ip_licensing_war", "executive_turnover", "show_cancellation_backlash",
		"theatrical_window_shortening", "studio_consolidation":
		base = "entertainment"

	case "frontier_model_launch", "inference_efficiency", "hardware_silicon",
		"talent_exodus_or_drama", "regulatory_or_copyright", "benchmark_overfitting":
		base = "ai"

	default:
		// 2. Archetype is generic (primary_announcement, ecosystem_event, technical_critique, routine_update)
		// Disambiguate using headline semantics
		lowerTitle := strings.ToLower(title)
		if IsAITitle(lowerTitle) {
			base = "ai"
		} else if IsStartupTitle(lowerTitle) {
			base = "startup"
		} else if IsEntertainmentTitle(lowerTitle) {
			base = "entertainment"
		} else {
			// 3. Fallback based on rawVertical source indicators
			if strings.Contains(cleanRaw, "software") {
				base = "software"
			} else if strings.Contains(cleanRaw, "startup") || strings.Contains(cleanRaw, "investment") {
				base = "startup"
			} else if strings.Contains(cleanRaw, "entertainment") {
				base = "entertainment"
			} else if strings.Contains(cleanRaw, "ai") {
				base = "ai"
			} else {
				base = "software"
			}
		}
	}

	if hasContentPrefix {
		return "content_" + base
	}
	return base
}

// IsAITitle checks if a headline contains explicit AI / LLM / Agent keywords
func IsAITitle(s string) bool {
	aiKeywords := []string{
		"gpt-4", "gpt-5", "gpt-6", "claude", "gemini", "chatgpt", "openai",
		"anthropic", "llm", "llms", "large language model", "generative ai",
		"genai", "deepseek", "qwen", "mistral", "llama 3", "llama 4",
		"copilot", "ai agent", "ai agents", "qcon ai", "agentic",
	}
	for _, kw := range aiKeywords {
		if strings.Contains(s, kw) {
			return true
		}
	}
	if strings.Contains(s, " ai ") || strings.HasPrefix(s, "ai ") || strings.HasSuffix(s, " ai") || strings.Contains(s, " ai:") {
		return true
	}
	return false
}

// IsStartupTitle checks if a headline contains explicit funding, business, ARR, or venture capital keywords
func IsStartupTitle(s string) bool {
	startupKeywords := []string{
		"fundraise", "series a", "series b", "series c", "seed round",
		"venture capital", "valuation", "annualized revenue", " arr",
		"revenue run rate", "y combinator", "startup", "founder",
		"acquired by", "acquisition", "ipo ", "ipo,", "angel round",
		"$1b", "$500m", "$100m", "$50m", "$10m",
	}
	for _, kw := range startupKeywords {
		if strings.Contains(s, kw) {
			return true
		}
	}
	return false
}

// IsEntertainmentTitle checks if a headline contains entertainment / gaming / streaming / movie terms
func IsEntertainmentTitle(s string) bool {
	entKeywords := []string{
		"box office", "trailer", "grand theft auto", "gta vi", "gta 6",
		"nintendo", "playstation", "xbox", "steam launch", "movie", "film",
		"netflix", "disney", "hbo", "season finale", "premiere", "game informer",
	}
	for _, kw := range entKeywords {
		if strings.Contains(s, kw) {
			return true
		}
	}
	return false
}

// BuildQuestions creates the TypeSafe schema questions map.
// For sources with multi-verticals (e.g. "ai,software" or "ai,startup"), it merges the archetypes
// from all referenced verticals so JEV can choose domain-specific archetypes.
func BuildQuestions(vertical string) map[string]interface{} {
	clean := strings.TrimPrefix(strings.ToLower(strings.TrimSpace(vertical)), "content_")
	parts := strings.Split(clean, ",")

	archetypes := make(map[string]string)
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p == "entertainments" {
			p = "entertainment"
		}
		if archs, ok := defaultArchetypesByVertical[p]; ok {
			for k, v := range archs {
				archetypes[k] = v
			}
		}
	}

	if len(archetypes) == 0 {
		archetypes = fallbackArchetypes
	}

	return map[string]interface{}{
		"signal_role": map[string]interface{}{
			"type":         "choice",
			"instructions": "Classify the primary epistemic function of this content item in the industry discourse stream.",
			"criteria": map[string]string{
				"ground_truth_news":            "Primary factual announcement, breaking development, or raw milestone",
				"expert_insider_analysis":      "Deep technical breakdown, benchmark replication, or structural evaluation",
				"public_practitioner_reaction": "Community discussion thread, user feedback, meme, or commentary",
				"discard_dead_noise":           "Promotional marketing spam, affiliate link, support inquiry, or low-effort chatter",
			},
		},
		"detected_archetype": map[string]interface{}{
			"type":         "choice",
			"instructions": fmt.Sprintf("Select the most precise industry event archetype for this item in vertical '%s'.", vertical),
			"criteria":     archetypes,
		},
		"audience_interest_score": map[string]interface{}{
			"type":         "score",
			"instructions": "Evaluate practitioner / enthusiast interest in this event.",
			"criteria": []string{
				"Niche, routine, or low community interest",
				"Notable practitioner interest and discussion",
				"Flagship industry event, viral milestone, must-read development",
			},
		},
		"story_gravity": map[string]interface{}{
			"type":         "score",
			"instructions": "Evaluate structural, economic, or architectural consequence of this event.",
			"criteria": []string{
				"Cosmetic, incremental, or ephemeral announcement",
				"Significant operational consequence or notable release",
				"Historic architectural shift, major foundation model milestone, or industry crisis",
			},
		},
		"has_claim_vs_reality_tension": map[string]interface{}{
			"type":         "noul",
			"instructions": "Does this item expose active friction, controversy, or pushback between claims and reality?",
		},
	}
}

// BuildStatePrompt formats the article into the compact contextual state prompt
func BuildStatePrompt(art *db.ArticleRecord) string {
	var sb strings.Builder

	vertical := art.Vertical
	if vertical == "" {
		vertical = "general"
	}
	sb.WriteString(fmt.Sprintf("Vertical: content_%s\n", vertical))
	sb.WriteString(fmt.Sprintf("Source Channel: %s\n", art.SourceCode))

	if tier, ok := art.Metadata["tier"]; ok && tier != "" {
		sb.WriteString(fmt.Sprintf("Source Tier: %s\n", tier))
	}

	if art.Author != "" {
		sb.WriteString(fmt.Sprintf("Author: %s\n", art.Author))
	}

	sb.WriteString(fmt.Sprintf("Comments: %d | Score: %d | Retweets: %d\n", art.CommentsCount, art.Score, art.RetweetsCount))

	rawText := art.Title + " " + art.Summary + " " + art.Content
	frictionKeywords := scanFrictionKeywords(rawText)
	if len(frictionKeywords) > 0 {
		sb.WriteString(fmt.Sprintf("Friction Indicators: [%s]\n", strings.Join(frictionKeywords, ", ")))
	}

	sb.WriteString(fmt.Sprintf("Title: %s\n", art.Title))

	body := strings.TrimSpace(art.Summary)
	if body == "" {
		body = strings.TrimSpace(art.Content)
	}

	runes := []rune(body)
	if len(runes) > 1200 {
		body = string(runes[:1200]) + "..."
	}
	if body != "" {
		sb.WriteString(fmt.Sprintf("Content Snippet: %s\n", body))
	}

	return sb.String()
}

func scanFrictionKeywords(text string) []string {
	keywords := []string{
		"backlash", "lawsuit", "antitrust", "resigns", "overfitting",
		"breach", "outage", "fired", "layoffs", "criticized",
		"debunked", "unrealistic", "failure", "hallucination", "drop",
		"cancel", "strike", "dispute", "investigation", "vulnerability",
	}

	lower := strings.ToLower(text)
	var found []string
	for _, kw := range keywords {
		if strings.Contains(lower, kw) {
			found = append(found, kw)
		}
	}
	return found
}

// EvaluateArticle coordinates prompt construction, system one evaluation, and drop gating
func EvaluateArticle(ctx context.Context, client *Client, art *db.ArticleRecord) (*FilterResult, error) {
	statePrompt := BuildStatePrompt(art)
	questions := BuildQuestions(art.Vertical)

	req := &SystemOneRequest{
		Model:     "jev-latest",
		State:     statePrompt,
		Questions: questions,
	}

	resp, err := client.Evaluate(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("systemone evaluation failed for article %s: %w", art.ID, err)
	}

	result := &FilterResult{
		ArticleID:   art.ID,
		EvaluatedAt: time.Now().UTC(),
	}

	if ans, ok := resp.Answers["signal_role"]; ok {
		result.SignalRole = ans.Choice
	}

	if ans, ok := resp.Answers["detected_archetype"]; ok {
		if ans.Choice != "" {
			result.DetectedArchetype = ans.Choice
		}
	}

	if ans, ok := resp.Answers["audience_interest_score"]; ok {
		result.AudienceInterestScore = ans.Score
		result.AudienceInterestPct = (ans.Score / 2.0) * 100.0
	}

	if ans, ok := resp.Answers["story_gravity"]; ok {
		result.StoryGravity = ans.Score
	}

	if ans, ok := resp.Answers["has_claim_vs_reality_tension"]; ok {
		result.HasClaimVsRealityTension = ans.Noul
	}

	// Apply Inverted Pipeline Drop Gates
	ApplyDropGates(art, result)

	return result, nil
}

// ApplyDropGates applies the 3 Drop Gates
func ApplyDropGates(art *db.ArticleRecord, res *FilterResult) {
	// Gate 1: Pure dead noise filter
	if res.SignalRole == "discard_dead_noise" {
		res.PassedPrefilter = false
		res.DropReason = "dead_noise"
		return
	}

	// Gate 2: Absolute insignificance floor
	if res.AudienceInterestPct < 25.0 && res.StoryGravity < 0.20 {
		res.PassedPrefilter = false
		res.DropReason = "low_gravity_low_interest"
		return
	}

	// Gate 3: The Zero-Opinion Drop Rule
	if res.SignalRole == "ground_truth_news" && art.CommentsCount == 0 {
		isOlderThan12h := false
		if art.PublishedAt != nil && !art.PublishedAt.IsZero() {
			if time.Since(*art.PublishedAt) > 12*time.Hour {
				isOlderThan12h = true
			}
		} else if !art.ExtractedAt.IsZero() {
			if time.Since(art.ExtractedAt) > 12*time.Hour {
				isOlderThan12h = true
			}
		}

		if isOlderThan12h && res.StoryGravity < 0.20 && res.HasClaimVsRealityTension < 0.15 {
			res.PassedPrefilter = false
			res.DropReason = "zero_opinion_unreacted_pr"
			return
		}
	}

	res.PassedPrefilter = true
	res.DropReason = ""
}
