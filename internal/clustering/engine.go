package clustering

import (
	"context"
	"crypto/sha256"
	"regexp"
	"strings"
	"encoding/hex"
	"fmt"
	"math"
	"sort"
	"time"

	"manger-ampere/internal/db"
	"manger-ampere/internal/jev"
)

// Engine performs seeded radial anchor clustering, role partitioning, and cultural heat scoring
type Engine struct {
	cfg    Config
	linker ArcLinker
}

// NewEngine creates a clustering engine with the specified configuration
func NewEngine(cfg Config) *Engine {
	return &Engine{cfg: cfg}
}

// NewEngineWithLinker creates a clustering engine with configuration and an AI Arc Linker
func NewEngineWithLinker(cfg Config, linker ArcLinker) *Engine {
	return &Engine{cfg: cfg, linker: linker}
}

// SetLinker sets or updates the ArcLinker judge
func (e *Engine) SetLinker(linker ArcLinker) {
	e.linker = linker
}

// ComputeCulturalHeat calculates Phase 7 cultural heat score (0.0 to 100.0)
func ComputeCulturalHeat(maxInterest, avgInterest float64, articleCount, commentCount int) float64 {
	base := (0.7 * maxInterest) + (0.3 * avgInterest)
	if base <= 0.0 {
		base = 5.0
	}

	// Article volume logarithmic multiplier: (1.0 + 0.2 * log2(1 + N_articles))
	articleMult := 1.0 + 0.2*math.Log2(1.0+float64(articleCount))

	// Deliberative comment friction multiplier: (0.5 + 0.15 * log2(2 + N_comments * 0.1))
	commentMult := 0.5 + 0.15*math.Log2(2.0+float64(commentCount)*0.1)

	heat := base * articleMult * commentMult
	if heat > 100.0 {
		heat = 100.0
	} else if heat < 0.0 {
		heat = 0.0
	}
	return math.Round(heat*100) / 100
}

// GenerateClusterID creates a deterministic, date-stamped cluster ID from seed article
func GenerateClusterID(seed *db.ClusterableArticleRecord) string {
	dateStr := seed.ExtractedAt.UTC().Format("20060102")
	h := sha256.New()
	h.Write([]byte(seed.ID))
	h.Write([]byte(seed.Title))
	hashStr := hex.EncodeToString(h.Sum(nil))[:10]
	return fmt.Sprintf("cluster_%s_%s", dateStr, hashStr)
}

// FormClusters executes seeded non-transitive radial clustering across qualified embedded articles (backward compatible)
func (e *Engine) FormClusters(
	articles []*db.ClusterableArticleRecord,
	activeDossiers []*db.StagedDossierRecord,
	historicalLifecycles []*db.StoryLifecycleRecord,
) []*ClusterResult {
	return e.FormClustersWithContext(context.Background(), articles, activeDossiers, historicalLifecycles)
}

// FormClustersWithContext executes seeded non-transitive radial clustering with context support for AI Arc Linker Judge
func (e *Engine) FormClustersWithContext(
	ctx context.Context,
	articles []*db.ClusterableArticleRecord,
	activeDossiers []*db.StagedDossierRecord,
	historicalLifecycles []*db.StoryLifecycleRecord,
) []*ClusterResult {
	if len(articles) == 0 {
		return nil
	}

	// 1. Precompute entities and build article lookup
	articleMap := make(map[string]*db.ClusterableArticleRecord, len(articles))
	entityMap := make(map[string][]string, len(articles))
	for _, a := range articles {
		a.Vertical = jev.ResolveVerticalFromArchetype(a.Vertical, a.DetectedArchetype, a.Title)
		articleMap[a.ID] = a
		entityMap[a.ID] = ExtractNamedEntities(a.Title + " " + a.Content)
	}

	// 2. Track absorbed articles across all clusters
	absorbed := make(map[string]bool)

	// 3. Rehydrate existing active clusters
	var clusters []*ClusterResult
	activeClusterMap := make(map[string]*ClusterResult)

	for _, d := range activeDossiers {
		seedArt := articleMap[d.SeedArticleID]
		cl := &ClusterResult{
			ClusterID:               d.ClusterID,
			SeedArticleID:           d.SeedArticleID,
			CanonicalHeadline:       d.CanonicalHeadline,
			Vertical:                jev.ResolveVerticalFromArchetype(d.Vertical, d.DetectedArchetype, d.CanonicalHeadline),
			DetectedArchetype:       d.DetectedArchetype,
			HeatScore:               d.HeatScore,
			AudienceInterestPct:     d.AudienceInterestPct,
			MaxInterest:             d.MaxInterest,
			AvgInterest:             d.AvgInterest,
			ArticleCount:            d.ArticleCount,
			CommentCount:            d.CommentCount,
			MemberArticleIDs:        append([]string{}, d.MemberArticleIDs...),
			Status:                  d.Status,
			IsLinked:                d.IsLinked,
			ParentClusterID:         d.ParentClusterID,
			ParentCanonicalHeadline: d.ParentCanonicalHeadline,
			ExternalOriginDate:      d.ExternalOriginDate,
			ActiveCardID:            d.ActiveCardID,
			LifecycleHorizon:        d.LifecycleHorizon,
			StageSequence:           d.StageSequence,
			NeedsReSynthesis:        d.NeedsReSynthesis,
			SeedExtractedAt:         d.CreatedAt,
			CreatedAt:               d.CreatedAt,
			UpdatedAt:               d.UpdatedAt,
			SeedArticle:             seedArt,
		}
		if d.ParentClusterID != "" {
			cl.LinkedClusterIDs = []string{d.ParentClusterID}
		}

		if seedArt != nil {
			cl.SeedGravity = seedArt.StoryGravity
			cl.SeedExtractedAt = seedArt.ExtractedAt
		}

		for _, mid := range d.MemberArticleIDs {
			absorbed[mid] = true
		}

		activeClusterMap[d.ClusterID] = cl
		clusters = append(clusters, cl)
	}

	// 4. Identify candidate anchor seeds from unabsorbed articles
	type seedCandidate struct {
		article  *db.ClusterableArticleRecord
		priority float64
	}

	var candidates []seedCandidate
	for _, a := range articles {
		if absorbed[a.ID] {
			continue
		}

		// Invariant Rule 1: Programmatically block reddit_* and bsky_* from ever becoming anchor seeds
		srcLower := strings.ToLower(a.SourceCode)
		urlLower := strings.ToLower(a.URL)
		if strings.HasPrefix(srcLower, "reddit") || strings.Contains(urlLower, "reddit.com") ||
			strings.HasPrefix(srcLower, "bsky") || strings.Contains(urlLower, "bsky.app") {
			continue
		}

		// Invariant Rule 2: Allow twitter_* to be an anchor seed ONLY IF tier is X1 (official channel / domain professional)
		if strings.HasPrefix(srcLower, "twitter") || strings.Contains(urlLower, "twitter.com") || strings.Contains(urlLower, "x.com") {
			tier := strings.ToUpper(strings.TrimSpace(a.Tier))
			if tier != "X1" {
				continue
			}
		}

		// Candidate must be ground truth news or expert insider analysis with gravity or interest
		isAnchorRole := a.SignalRole == "ground_truth_news" || a.SignalRole == "expert_insider_analysis"
		hasSignal := a.StoryGravity >= e.cfg.MinGravity || a.AudienceInterestPct >= e.cfg.MinInterestPct
		if isAnchorRole && hasSignal && len(a.Embedding) > 0 {
			priority := a.StoryGravity * (1.0 + a.HasClaimVsRealityTension) * (a.AudienceInterestPct + 10.0)
			candidates = append(candidates, seedCandidate{
				article:  a,
				priority: priority,
			})
		}
	}

	// Sort candidate seeds by priority descending
	sort.Slice(candidates, func(i, j int) bool {
		return candidates[i].priority > candidates[j].priority
	})

	// 5. Anchor Matching: Expand Active, Link Historical, or Spawn New Cluster
	for _, sc := range candidates {
		seed := sc.article
		if absorbed[seed.ID] {
			continue
		}

		seedEntities := entityMap[seed.ID]

		// A. Check if seed can merge into an existing active cluster (within 48h)
		var matchedActive *ClusterResult
		var maxActiveSim float64

		var materialDisruptionCluster *ClusterResult
		for _, cl := range activeClusterMap {
			if cl.Vertical != seed.Vertical {
				continue
			}
			if cl.SeedArticle == nil || len(cl.SeedArticle.Embedding) == 0 {
				continue
			}

			sim := CosineSimilarity(cl.SeedArticle.Embedding, seed.Embedding)
			overlap := EntityOverlapCount(entityMap[cl.SeedArticle.ID], seedEntities)
			matched, _ := MatchesAnchor(cl.SeedArticle, seed, sim, overlap, e.cfg)

			if !matched {
				continue
			}

			// Material Delta Invariant:
			// If the cluster has already synthesized a candidate card but is not yet PUBLISHED,
			// check if this is a verified Tier-1 trade anchor reporting a material friction disruption
			// (e.g. denies, resigns, reverts, injunction, lawsuit, retracts).
			// If so, absorb and flag needs_re_synthesis before the morning edition pull!
			if cl.Status == "SYNTHESIZED" && cl.Status != "PUBLISHED" {
				isVerifiedTrade := seed.SignalRole == "ground_truth_news" || seed.Tier == "X1"
				if isVerifiedTrade && HasMaterialDisruption(seed.Title, seed.Content) {
					materialDisruptionCluster = cl
					break
				}
				// Routine commentary, duplicate wires, or memes are skipped from altering sealed card
				continue
			}

			// If already permanently PUBLISHED, skip active merging; Linker will handle sequels
			if cl.Status == "PUBLISHED" {
				continue
			}

			// Unsealed active cluster: merge normally
			if cl.ActiveCardID == "" && cl.Status != "SYNTHESIZED" {
				if sim > maxActiveSim {
					matchedActive = cl
					maxActiveSim = sim
				}
			}
		}

		if materialDisruptionCluster != nil {
			materialDisruptionCluster.MemberArticleIDs = append(materialDisruptionCluster.MemberArticleIDs, seed.ID)
			tradeItem := &ClusterMemberItem{
				ArticleID:           seed.ID,
				SourceCode:          seed.SourceCode,
				URL:                 seed.URL,
				Title:               seed.Title,
				Author:              seed.Author,
				Score:               seed.Score,
				CommentsCount:       seed.CommentsCount,
				RetweetsCount:       seed.RetweetsCount,
				ExtractedAt:         seed.ExtractedAt,
				SignalRole:          seed.SignalRole,
				DetectedArchetype:   seed.DetectedArchetype,
				AudienceInterestPct: seed.AudienceInterestPct,
				StoryGravity:        seed.StoryGravity,
				TopCommentsSummary:  seed.TopCommentsSummary,
			}
			materialDisruptionCluster.Partition.TradeAnchors = append(materialDisruptionCluster.Partition.TradeAnchors, tradeItem)
			materialDisruptionCluster.ArticleCount++
			materialDisruptionCluster.NeedsReSynthesis = true
			materialDisruptionCluster.Status = "READY_TO_SYNTHESIZE"
			materialDisruptionCluster.UpdatedAt = time.Now().UTC()
			absorbed[seed.ID] = true
			continue
		}

		if matchedActive != nil {
			// Expand active cluster with this seed article
			matchedActive.MemberArticleIDs = append(matchedActive.MemberArticleIDs, seed.ID)
			matchedActive.IsExpanding = true
			matchedActive.UpdatedAt = time.Now().UTC()
			absorbed[seed.ID] = true
			continue
		}

		// B. Check if seed links to a historical narrative lifecycle arc or sealed active card (> 48h or card already formed)
		var linkedParentID string
		var linkedParentHeadline string
		var linkedParentOrigin time.Time
		var parentStageSequence int

		// First check sealed active clusters (clusters where breaking card has already formed)
		for _, cl := range activeClusterMap {
			if cl.ActiveCardID == "" && cl.Status != "SYNTHESIZED" && cl.Status != "PUBLISHED" {
				continue
			}
			if cl.Vertical != seed.Vertical {
				continue
			}
			clEntities := ExtractNamedEntities(cl.CanonicalHeadline)
			overlap := EntityOverlapCount(clEntities, seedEntities)
			if overlap >= 2 {
				isContinuation := true
				if e.linker != nil {
					decision, err := e.linker.JudgeContinuation(ctx, cl.CanonicalHeadline, seed.Title)
					if err == nil && decision != nil {
						isContinuation = decision.IsContinuation
					}
				}
				if isContinuation {
					linkedParentID = cl.ClusterID
					linkedParentHeadline = cl.CanonicalHeadline
					linkedParentOrigin = cl.CreatedAt
					parentStageSequence = cl.StageSequence
					break
				}
			}
		}

		// If not linked to a sealed active cluster, check historical lifecycles from database
		if linkedParentID == "" {
			for _, hist := range historicalLifecycles {
				histVert := jev.ResolveVerticalFromArchetype(hist.Vertical, "", hist.CanonicalHeadline)
				if histVert != seed.Vertical {
					continue
				}
				histEntities := ExtractNamedEntities(hist.CanonicalHeadline)
				overlap := EntityOverlapCount(histEntities, seedEntities)
				if overlap >= 2 {
					isContinuation := true
					if e.linker != nil {
						decision, err := e.linker.JudgeContinuation(ctx, hist.CanonicalHeadline, seed.Title)
						if err == nil && decision != nil {
							isContinuation = decision.IsContinuation
						}
					}
					if isContinuation {
						linkedParentID = hist.ClusterID
						linkedParentHeadline = hist.CanonicalHeadline
						linkedParentOrigin = hist.FirstSeenAt
						parentStageSequence = 0
						break
					}
				}
			}
		}

		// C. Create new cluster (either linked sequel or brand new story)
		newClusterID := GenerateClusterID(seed)
		cl := &ClusterResult{
			ClusterID:           newClusterID,
			SeedArticleID:       seed.ID,
			CanonicalHeadline:   seed.Title,
			Vertical:            seed.Vertical,
			DetectedArchetype:   seed.DetectedArchetype,
			AudienceInterestPct: seed.AudienceInterestPct,
			MaxInterest:         seed.AudienceInterestPct,
			AvgInterest:         seed.AudienceInterestPct,
			ArticleCount:        1,
			CommentCount:        int(seed.CommentsCount),
			MemberArticleIDs:    []string{seed.ID},
			Status:              "STAGED",
			IsNew:               true,
			SeedExtractedAt:     seed.ExtractedAt,
			SeedGravity:         seed.StoryGravity,
			CreatedAt:           time.Now().UTC(),
			UpdatedAt:           time.Now().UTC(),
			SeedArticle:         seed,
		}

		if linkedParentID != "" {
			cl.IsLinked = true
			cl.ParentClusterID = linkedParentID
			cl.ParentCanonicalHeadline = linkedParentHeadline
			cl.ExternalOriginDate = &linkedParentOrigin
			cl.LinkedClusterIDs = []string{linkedParentID}
			cl.StageSequence = parentStageSequence + 1
			cl.LifecycleHorizon = fmt.Sprintf("update%d", cl.StageSequence)
		} else {
			cl.StageSequence = 0
			cl.LifecycleHorizon = "breaking"
		}

		absorbed[seed.ID] = true
		clusters = append(clusters, cl)
		activeClusterMap[newClusterID] = cl
	}

	// 6. Strict Non-Transitive Radial Absorption
	// For each cluster, absorb remaining unabsorbed articles that bind directly to its seed anchor
	for _, cl := range clusters {
		if cl.SeedArticle == nil || len(cl.SeedArticle.Embedding) == 0 {
			continue
		}
		seed := cl.SeedArticle
		seedEntities := entityMap[seed.ID]

		for _, candidate := range articles {
			if absorbed[candidate.ID] {
				continue
			}
			if candidate.Vertical != cl.Vertical {
				continue
			}
			if len(cl.MemberArticleIDs) >= e.cfg.MaxClusterSize {
				break
			}

			sim := CosineSimilarity(seed.Embedding, candidate.Embedding)
			overlap := EntityOverlapCount(seedEntities, entityMap[candidate.ID])

			matched, _ := MatchesAnchor(seed, candidate, sim, overlap, e.cfg)
			if matched {
				cl.MemberArticleIDs = append(cl.MemberArticleIDs, candidate.ID)
				absorbed[candidate.ID] = true
				cl.UpdatedAt = time.Now().UTC()
			}
		}
	}

	// 7. Partition Members, Calculate Cultural Heat & Evaluate Maturation Gate
	now := time.Now().UTC()
	var qualifiedAt80Count int

	for _, cl := range clusters {
		var (
			totalInterest float64
			maxInterest   float64
			totalComments int
			partition     MemberPartition
			hydratedComms []string
		)

		for _, mid := range cl.MemberArticleIDs {
			art, ok := articleMap[mid]
			if !ok {
				continue
			}

			var sim float64
			if cl.SeedArticle != nil && len(cl.SeedArticle.Embedding) > 0 {
				sim = CosineSimilarity(cl.SeedArticle.Embedding, art.Embedding)
			}

			memberItem := &ClusterMemberItem{
				ArticleID:           art.ID,
				SourceCode:          art.SourceCode,
				URL:                 art.URL,
				Title:               art.Title,
				Author:              art.Author,
				Score:               art.Score,
				CommentsCount:       art.CommentsCount,
				RetweetsCount:       art.RetweetsCount,
				ExtractedAt:         art.ExtractedAt,
				SignalRole:          art.SignalRole,
				DetectedArchetype:   art.DetectedArchetype,
				AudienceInterestPct: art.AudienceInterestPct,
				StoryGravity:        art.StoryGravity,
				CosineSimilarity:    math.Round(sim*1000) / 1000,
				TopCommentsSummary:  art.TopCommentsSummary,
			}

			// Jev Role Partitioning
			switch art.SignalRole {
			case "ground_truth_news":
				partition.TradeAnchors = append(partition.TradeAnchors, memberItem)
			case "expert_insider_analysis":
				partition.ExpertInsiders = append(partition.ExpertInsiders, memberItem)
			default:
				// public_practitioner_reaction or others
				partition.PublicReactions = append(partition.PublicReactions, memberItem)
			}

			if art.TopCommentsSummary != "" {
				hydratedComms = append(hydratedComms, art.TopCommentsSummary)
			}

			totalComments += int(art.CommentsCount)
			totalInterest += art.AudienceInterestPct
			if art.AudienceInterestPct > maxInterest {
				maxInterest = art.AudienceInterestPct
			}
		}

		cl.ArticleCount = len(cl.MemberArticleIDs)
		cl.CommentCount = totalComments
		if cl.ArticleCount > 0 {
			cl.AvgInterest = math.Round((totalInterest/float64(cl.ArticleCount))*100) / 100
		}
		cl.MaxInterest = math.Round(maxInterest*100) / 100
		cl.Partition = partition
		cl.HydratedComments = hydratedComms

		// Phase 7 Cultural Heat Score
		cl.HeatScore = ComputeCulturalHeat(cl.MaxInterest, cl.AvgInterest, cl.ArticleCount, cl.CommentCount)

		// Check preliminary 80% qualification count for fallback valve
		clusterAgeHours := now.Sub(cl.SeedExtractedAt).Hours()
		isFastTrack := cl.SeedGravity >= 0.85
		requiredAgeHours := float64(e.cfg.MaturationHours)
		if isFastTrack {
			requiredAgeHours = float64(e.cfg.FastTrackHours)
		}

		hasPublicInterest := cl.MaxInterest >= 70.0 || cl.AvgInterest >= 70.0
		hasTradeAnchor := len(cl.Partition.TradeAnchors) > 0

		if hasTradeAnchor && hasPublicInterest &&
			clusterAgeHours >= requiredAgeHours && clusterAgeHours <= 50.0 &&
			cl.HeatScore >= e.cfg.DefaultHeatThreshold {
			qualifiedAt80Count++
		}
	}

	// 8. Final Status Assignment with Dynamic Fallback Valve:
	// If matured clusters at 80% are fewer than MinEditionCards (5), fall back to 75% floor
	effectiveThreshold := e.cfg.DefaultHeatThreshold
	if qualifiedAt80Count < e.cfg.MinEditionCards {
		effectiveThreshold = e.cfg.FallbackHeatThreshold
	}

	for _, cl := range clusters {
		// Do not mutate already PUBLISHED, SYNTHESIZED (unless needs re-synthesis), or STALE_DROPPED clusters
		if cl.Status == "PUBLISHED" || cl.Status == "STALE_DROPPED" || (cl.Status == "SYNTHESIZED" && !cl.NeedsReSynthesis) {
			continue
		}

		clusterAgeHours := now.Sub(cl.SeedExtractedAt).Hours()

		// Stale Drop: Clusters older than 50 hours that failed to synthesize are permanently dropped
		if clusterAgeHours > 50.0 {
			cl.Status = "STALE_DROPPED"
			continue
		}

		// Linked Arc Handling: Linked sequel clusters are tracked with StageSequence >= 1 and Horizon = "updateN".
		// They must satisfy full maturation (trade anchors, heat, interest) to produce a sequenced update card.

		// Trade Anchor Invariant: Cannot synthesize without a verified factual trade anchor!
		if len(cl.Partition.TradeAnchors) == 0 {
			cl.Status = "STAGED"
			continue
		}

		isFastTrack := cl.SeedGravity >= 0.85
		requiredAgeHours := float64(e.cfg.MaturationHours)
		if isFastTrack {
			requiredAgeHours = float64(e.cfg.FastTrackHours)
		}

		// Public interest must be above 70 to qualify for synthesis
		hasPublicInterest := cl.MaxInterest >= 70.0 || cl.AvgInterest >= 70.0

		if clusterAgeHours >= requiredAgeHours && cl.HeatScore >= effectiveThreshold && hasPublicInterest {
			cl.Status = "READY_TO_SYNTHESIZE"
		} else {
			cl.Status = "STAGED" // Incubating discourse
		}
	}

	// Sort clusters by HeatScore descending
	sort.Slice(clusters, func(i, j int) bool {
		return clusters[i].HeatScore > clusters[j].HeatScore
	})

	return clusters
}

var materialDisruptionRegex = regexp.MustCompile(`(?i)\b(denies|denied|resigns|resigned|reverts|reverted|injunction|lawsuit|corrects|corrected|retracts|retracted|halt|halts|halted|reversal|overturns|overturned|settles|settled)\b`)

// HasMaterialDisruption returns true if the text contains high-friction pre-publication disruption keywords
func HasMaterialDisruption(title, content string) bool {
	return materialDisruptionRegex.MatchString(title) || materialDisruptionRegex.MatchString(content)
}
