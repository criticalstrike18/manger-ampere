package embedding

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"

	"manger-ampere/internal/db"
)

// BuildPayload constructs the enriched input document specified in processing-pipeline.md Phase 5:
//
//	Vertical: {vertical} | Archetype: {detected_archetype}
//	Role: {signal_role} | Gravity: {story_gravity}
//	Title: {title}
//	Friction: {friction_keywords}
//	Context: {content_snippet}
//	Discourse: {top_comments_summary}
func BuildPayload(art *db.QualifiedArticleRecord) string {
	var sb strings.Builder

	// Vertical & Archetype
	vertical := strings.TrimSpace(art.Vertical)
	if vertical == "" {
		vertical = "general"
	}
	archetype := strings.TrimSpace(art.DetectedArchetype)
	if archetype == "" {
		archetype = "unspecified"
	}
	sb.WriteString(fmt.Sprintf("Vertical: %s | Archetype: %s\n", vertical, archetype))

	// Role & Gravity
	role := strings.TrimSpace(art.SignalRole)
	if role == "" {
		role = "general_news"
	}
	sb.WriteString(fmt.Sprintf("Role: %s | Gravity: %.2f\n", role, art.StoryGravity))

	// Title
	sb.WriteString(fmt.Sprintf("Title: %s\n", strings.TrimSpace(art.Title)))

	// Friction keywords
	var frictionParts []string
	if art.HasClaimVsRealityTension > 0.25 {
		frictionParts = append(frictionParts, "[claim_vs_reality_tension]")
	}
	if isFrictionArchetype(archetype) {
		frictionParts = append(frictionParts, fmt.Sprintf("[%s]", archetype))
	}
	for _, tag := range art.Tags {
		t := strings.ToLower(strings.TrimSpace(tag))
		if strings.Contains(t, "drama") || strings.Contains(t, "bug") || strings.Contains(t, "outage") ||
			strings.Contains(t, "lawsuit") || strings.Contains(t, "controversy") || strings.Contains(t, "fail") {
			frictionParts = append(frictionParts, t)
		}
	}
	frictionStr := "none"
	if len(frictionParts) > 0 {
		frictionStr = strings.Join(frictionParts, ", ")
	}
	sb.WriteString(fmt.Sprintf("Friction: %s\n", frictionStr))

	// Context (Summary or Content snippet)
	contextSnippet := strings.TrimSpace(art.Summary)
	if contextSnippet == "" {
		contextSnippet = strings.TrimSpace(art.Content)
	}
	if len(contextSnippet) > 1000 {
		contextSnippet = contextSnippet[:1000] + "..."
	}
	sb.WriteString(fmt.Sprintf("Context: %s\n", contextSnippet))

	// Discourse (Top comments summary)
	discourse := strings.TrimSpace(art.TopCommentsSummary)
	if len(discourse) > 1500 {
		discourse = discourse[:1500] + "..."
	}
	if discourse == "" {
		discourse = "none"
	}
	sb.WriteString(fmt.Sprintf("Discourse: %s", discourse))

	return sb.String()
}

// ComputePayloadHash returns 64-character sha256 hex checksum of payload
func ComputePayloadHash(payload string) string {
	h := sha256.Sum256([]byte(payload))
	return hex.EncodeToString(h[:])
}

func isFrictionArchetype(arch string) bool {
	switch arch {
	case "controversy_or_pushback", "legal_scrutiny_antitrust", "security_breach_vulnerability", "vendor_lockin_revolt", "unintended_consequences":
		return true
	default:
		return false
	}
}
