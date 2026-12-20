package clustering

import (
	"math"
	"regexp"
	"strings"

	"manger-ampere/internal/db"
)

var (
	entityWordRegex = regexp.MustCompile(`\b[A-Z][a-zA-Z0-9_\-\.]{1,25}\b`)
	stopWords       = map[string]bool{
		"the": true, "and": true, "for": true, "with": true, "that": true,
		"this": true, "from": true, "have": true, "will": true, "what": true,
		"when": true, "where": true, "which": true, "who": true, "why": true,
		"how": true, "all": true, "any": true, "both": true, "each": true,
		"few": true, "more": true, "most": true, "other": true, "some": true,
		"such": true, "than": true, "too": true, "very": true, "just": true,
		"now": true, "then": true, "here": true, "there": true, "after": true,
		"before": true, "into": true, "over": true, "about": true, "again": true,
		"further": true, "once": true, "new": true, "first": true, "last": true,
		"today": true, "says": true, "said": true, "breaking": true, "update": true,
	}
)

// CosineSimilarity computes cosine similarity between two float32 embedding vectors
func CosineSimilarity(a, b []float32) float64 {
	if len(a) == 0 || len(b) == 0 || len(a) != len(b) {
		return 0.0
	}

	var dot, normA, normB float64
	for i := 0; i < len(a); i++ {
		va := float64(a[i])
		vb := float64(b[i])
		dot += va * vb
		normA += va * va
		normB += vb * vb
	}

	if normA == 0 || normB == 0 {
		return 0.0
	}

	sim := dot / (math.Sqrt(normA) * math.Sqrt(normB))
	if sim > 1.0 {
		sim = 1.0
	} else if sim < -1.0 {
		sim = -1.0
	}
	return sim
}

// ExtractNamedEntities extracts proper nouns, model names, and key entity tokens from text
func ExtractNamedEntities(text string) []string {
	if text == "" {
		return nil
	}

	matches := entityWordRegex.FindAllString(text, -1)
	if len(matches) == 0 {
		return nil
	}

	seen := make(map[string]bool)
	var entities []string

	for _, m := range matches {
		clean := strings.Trim(m, ".-_")
		if len(clean) < 2 {
			continue
		}
		lower := strings.ToLower(clean)
		if stopWords[lower] {
			continue
		}
		if !seen[lower] {
			seen[lower] = true
			entities = append(entities, lower)
		}
	}

	return entities
}

// EntityOverlapCount counts the number of common named entities between two sets
func EntityOverlapCount(entitiesA, entitiesB []string) int {
	if len(entitiesA) == 0 || len(entitiesB) == 0 {
		return 0
	}

	setA := make(map[string]bool, len(entitiesA))
	for _, e := range entitiesA {
		setA[e] = true
	}

	overlap := 0
	for _, e := range entitiesB {
		if setA[e] {
			overlap++
		}
	}
	return overlap
}

// MatchesAnchor applies the strict non-transitive radial binding rules:
// 1. Cosine Similarity >= CosineThreshold (0.85): direct vector proximity match
// 2. Wire/Sister News: Cosine Similarity >= 0.77 AND >= 2 shared named entities
// 3. Insider/Commentary/Reaction: Cosine Similarity >= 0.74 AND >= 1 shared named entity
func MatchesAnchor(
	anchor, candidate *db.ClusterableArticleRecord,
	cosSim float64,
	entityOverlap int,
	cfg Config,
) (bool, string) {
	// Rule 1: High cosine confidence
	if cosSim >= cfg.CosineThreshold {
		return true, "high_cosine_proximity"
	}

	// Rule 2: Sister/Wire reporting with entity overlap
	if candidate.SignalRole == "ground_truth_news" {
		if cosSim >= cfg.CosineWithEntitiesThreshold && entityOverlap >= 2 {
			return true, "wire_news_entity_overlap"
		}
		return false, "insufficient_similarity"
	}

	// Rule 3: Practitioner reactions or expert insider commentary
	if candidate.SignalRole == "expert_insider_analysis" || candidate.SignalRole == "public_practitioner_reaction" {
		if cosSim >= cfg.CosineReactionThreshold && entityOverlap >= 1 {
			return true, "reaction_entity_affinity"
		}
	}

	return false, "insufficient_similarity"
}
