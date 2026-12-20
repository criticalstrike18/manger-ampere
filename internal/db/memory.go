package db

import (
	"context"
	"fmt"
	"math"
	"sort"
	"strings"
	"sync"
	"time"

	"manger-ampere/internal/monitor"

	"github.com/google/uuid"
)

type MemoryStore struct {
	mu          sync.Mutex
	sources     map[int]*Source
	queue       map[uuid.UUID]*QueueTask
	articles    map[string]*ArticleRecord
	comments    map[string]*CommentRecord
	evaluations map[string]*JevArticleEvaluation
	embeddings  map[string]*ArticleEmbeddingRecord
	dossiers    map[string]*StagedDossierRecord
	lifecycles  map[string]*StoryLifecycleRecord
	cards       map[string]*IntelligenceCardRecord
	nextSrcID   int
}

func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		sources:     make(map[int]*Source),
		queue:       make(map[uuid.UUID]*QueueTask),
		articles:    make(map[string]*ArticleRecord),
		comments:    make(map[string]*CommentRecord),
		evaluations: make(map[string]*JevArticleEvaluation),
		embeddings:  make(map[string]*ArticleEmbeddingRecord),
		dossiers:    make(map[string]*StagedDossierRecord),
		lifecycles:  make(map[string]*StoryLifecycleRecord),
		cards:       make(map[string]*IntelligenceCardRecord),
		nextSrcID:   1,
	}
}

func (m *MemoryStore) Close() error {
	return nil
}

func (m *MemoryStore) EnsureSchema(ctx context.Context) error {
	return nil
}

func (m *MemoryStore) ReconcileStartupQueue(ctx context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	for _, task := range m.queue {
		if task.Status == "LEASED" {
			task.Status = "READY"
			task.LeasedToNodeID = ""
			task.LeaseExpiresAt = nil
		}
	}
	return nil
}

func (m *MemoryStore) SyncSources(ctx context.Context, sources []Source) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	for _, s := range sources {
		found := false
		for _, existing := range m.sources {
			if existing.SourceCode == s.SourceCode && existing.Target == s.Target {
				existing.Vertical = s.Vertical
				existing.Name = s.Name
				existing.CheckIntervalSeconds = s.CheckIntervalSeconds
				existing.RateDelayMs = s.RateDelayMs
				existing.Priority = s.Priority
				existing.IsActive = true
				found = true
				break
			}
		}
		if !found {
			cpy := s
			cpy.ID = m.nextSrcID
			cpy.IsActive = true
			m.sources[m.nextSrcID] = &cpy
			m.nextSrcID++
		}
	}
	return nil
}

func (m *MemoryStore) GetActiveSources(ctx context.Context) ([]Source, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	var list []Source
	for _, s := range m.sources {
		if s.IsActive {
			list = append(list, *s)
		}
	}
	return list, nil
}

func (m *MemoryStore) EnqueueDueSources(ctx context.Context) (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	now := time.Now().UTC()
	enqueued := 0

	for _, s := range m.sources {
		if !s.IsActive || s.SourceCode == "twitter_x" {
			continue
		}

		due := false
		if s.LastScrapedAt == nil {
			due = true
		} else {
			diff := now.Sub(*s.LastScrapedAt).Seconds()
			if diff >= float64(s.CheckIntervalSeconds) {
				due = true
			}
		}

		if due {
			alreadyQueued := false
			for _, q := range m.queue {
				if q.SourceID == s.ID && (q.Status == "READY" || q.Status == "LEASED") {
					alreadyQueued = true
					break
				}
			}

			if !alreadyQueued {
				taskID := uuid.New()
				m.queue[taskID] = &QueueTask{
					ID:             taskID,
					SourceID:       s.ID,
					SourceCode:     s.SourceCode,
					Vertical:       s.Vertical,
					Target:         s.Target,
					MaxItems:       15,
					RateDelayMs:    s.RateDelayMs,
					Priority:       s.Priority,
					Status:         "READY",
					CreatedAt:      now,
					LastSeenID:     s.LastSeenID,
					SinceTimestamp: s.SinceTimestamp,
					ETag:           s.ETag,
					LastModified:   s.LastModified,
				}
				enqueued++
			}
		}
	}
	return enqueued, nil
}

func (m *MemoryStore) GetDueTwitterSources(ctx context.Context) ([]Source, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	now := time.Now().UTC()
	var due []Source

	for _, s := range m.sources {
		if !s.IsActive || s.SourceCode != "twitter_x" {
			continue
		}

		isDue := false
		if s.LastScrapedAt == nil {
			isDue = true
		} else {
			diff := now.Sub(*s.LastScrapedAt).Seconds()
			if diff >= float64(s.CheckIntervalSeconds) {
				isDue = true
			}
		}

		if isDue {
			alreadyQueued := false
			for _, q := range m.queue {
				if q.SourceID == s.ID && (q.Status == "READY" || q.Status == "LEASED") {
					alreadyQueued = true
					break
				}
			}
			if !alreadyQueued {
				due = append(due, *s)
			}
		}
	}
	return due, nil
}

func (m *MemoryStore) TouchSource(ctx context.Context, sourceID int, sinceTimestamp int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if s, ok := m.sources[sourceID]; ok {
		now := time.Now().UTC()
		s.LastScrapedAt = &now
		if sinceTimestamp > 0 {
			s.SinceTimestamp = sinceTimestamp
		}
	}
	return nil
}

func (m *MemoryStore) EnqueueSource(ctx context.Context, s Source) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	for _, q := range m.queue {
		if q.SourceID == s.ID && (q.Status == "READY" || q.Status == "LEASED") {
			return nil
		}
	}

	rateDelay := s.RateDelayMs
	if rateDelay <= 0 {
		rateDelay = 1500
	}
	priority := s.Priority
	if priority <= 0 {
		priority = 5
	}

	taskID := uuid.New()
	now := time.Now().UTC()
	m.queue[taskID] = &QueueTask{
		ID:             taskID,
		SourceID:       s.ID,
		SourceCode:     s.SourceCode,
		Vertical:       s.Vertical,
		Target:         s.Target,
		MaxItems:       15,
		RateDelayMs:    rateDelay,
		Priority:       priority,
		Status:         "READY",
		CreatedAt:      now,
		LastSeenID:     s.LastSeenID,
		SinceTimestamp: s.SinceTimestamp,
		ETag:           s.ETag,
		LastModified:   s.LastModified,
	}
	return nil
}

func (m *MemoryStore) EnqueueAdaptiveSources(ctx context.Context, limit int) (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if limit <= 0 {
		limit = 4
	}

	now := time.Now().UTC()
	var candidates []*Source

	for _, s := range m.sources {
		if !s.IsActive || s.SourceCode == "twitter_x" {
			continue
		}

		if s.LastScrapedAt != nil && now.Sub(*s.LastScrapedAt) < 4*time.Minute {
			continue
		}

		alreadyQueued := false
		for _, q := range m.queue {
			if q.SourceID == s.ID && (q.Status == "READY" || q.Status == "LEASED") {
				alreadyQueued = true
				break
			}
		}
		if !alreadyQueued {
			candidates = append(candidates, s)
		}
	}

	sort.Slice(candidates, func(i, j int) bool {
		if candidates[i].Priority != candidates[j].Priority {
			return candidates[i].Priority > candidates[j].Priority
		}
		if candidates[i].LastScrapedAt == nil {
			return true
		}
		if candidates[j].LastScrapedAt == nil {
			return false
		}
		return candidates[i].LastScrapedAt.Before(*candidates[j].LastScrapedAt)
	})

	if len(candidates) > limit {
		candidates = candidates[:limit]
	}

	for _, s := range candidates {
		taskID := uuid.New()
		m.queue[taskID] = &QueueTask{
			ID:             taskID,
			SourceID:       s.ID,
			SourceCode:     s.SourceCode,
			Vertical:       s.Vertical,
			Target:         s.Target,
			MaxItems:       15,
			RateDelayMs:    s.RateDelayMs,
			Priority:       s.Priority,
			Status:         "READY",
			CreatedAt:      now,
			LastSeenID:     s.LastSeenID,
			SinceTimestamp: s.SinceTimestamp,
			ETag:           s.ETag,
			LastModified:   s.LastModified,
		}
	}

	return len(candidates), nil
}

func (m *MemoryStore) EnqueueDynamicTask(ctx context.Context, sourceCode, vertical, target string, priority, maxItems, rateDelayMs int) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	for _, q := range m.queue {
		if q.SourceCode == sourceCode && q.Target == target && (q.Status == "READY" || q.Status == "LEASED") {
			return nil
		}
	}

	if priority <= 0 {
		priority = 5
	}
	if maxItems <= 0 {
		maxItems = 15
	}
	if rateDelayMs <= 0 {
		rateDelayMs = 1500
	}

	taskID := uuid.New()
	m.queue[taskID] = &QueueTask{
		ID:          taskID,
		SourceID:    0,
		SourceCode:  sourceCode,
		Vertical:    vertical,
		Target:      target,
		MaxItems:    maxItems,
		RateDelayMs: rateDelayMs,
		Priority:    priority,
		Status:      "READY",
		CreatedAt:   time.Now().UTC(),
	}
	return nil
}

func (m *MemoryStore) LeaseNextTask(ctx context.Context, nodeID string, ineligibleSources []string, leaseDuration time.Duration) (*QueueTask, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	now := time.Now().UTC()
	var readyTasks []*QueueTask

	ineligMap := make(map[string]bool)
	for _, src := range ineligibleSources {
		ineligMap[src] = true
	}

	for _, q := range m.queue {
		if ineligMap[q.SourceCode] {
			continue
		}

		if q.Status == "READY" {
			if q.CooldownUntil == nil || q.CooldownUntil.Before(now) {
				readyTasks = append(readyTasks, q)
			}
		} else if q.Status == "COOLDOWN" {
			if q.CooldownUntil != nil && q.CooldownUntil.Before(now) {
				readyTasks = append(readyTasks, q)
			}
		}
	}

	if len(readyTasks) == 0 {
		return nil, nil
	}

	sort.Slice(readyTasks, func(i, j int) bool {
		scoreI := dynamicTaskScore(readyTasks[i], now)
		scoreJ := dynamicTaskScore(readyTasks[j], now)
		if scoreI != scoreJ {
			return scoreI > scoreJ
		}
		return readyTasks[i].CreatedAt.Before(readyTasks[j].CreatedAt)
	})

	leasedTask := readyTasks[0]
	leasedTask.Status = "LEASED"
	leasedTask.LeasedToNodeID = nodeID
	exp := now.Add(leaseDuration)
	leasedTask.LeaseExpiresAt = &exp

	cpy := *leasedTask
	return &cpy, nil
}

func (m *MemoryStore) LeaseNextTwitterTask(ctx context.Context, nodeID string, leaseDuration time.Duration) (*QueueTask, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	now := time.Now().UTC()
	var readyTasks []*QueueTask

	for _, q := range m.queue {
		if q.SourceCode != "twitter_x" {
			continue
		}
		if q.Status == "READY" {
			if q.CooldownUntil == nil || q.CooldownUntil.Before(now) {
				readyTasks = append(readyTasks, q)
			}
		} else if q.Status == "COOLDOWN" {
			if q.CooldownUntil != nil && q.CooldownUntil.Before(now) {
				readyTasks = append(readyTasks, q)
			}
		}
	}

	if len(readyTasks) == 0 {
		return nil, nil
	}

	sort.Slice(readyTasks, func(i, j int) bool {
		multI := 0.8
		if strings.Contains(readyTasks[i].Vertical, "ai") {
			multI = 1.5
		} else if strings.Contains(readyTasks[i].Vertical, "software") {
			multI = 1.2
		} else if strings.Contains(readyTasks[i].Vertical, "startup") {
			multI = 1.0
		}
		dwellI := now.Sub(readyTasks[i].CreatedAt).Seconds() / 600.0
		scoreI := float64(readyTasks[i].Priority)*multI + dwellI

		multJ := 0.8
		if strings.Contains(readyTasks[j].Vertical, "ai") {
			multJ = 1.5
		} else if strings.Contains(readyTasks[j].Vertical, "software") {
			multJ = 1.2
		} else if strings.Contains(readyTasks[j].Vertical, "startup") {
			multJ = 1.0
		}
		dwellJ := now.Sub(readyTasks[j].CreatedAt).Seconds() / 600.0
		scoreJ := float64(readyTasks[j].Priority)*multJ + dwellJ

		if scoreI != scoreJ {
			return scoreI > scoreJ
		}
		return readyTasks[i].CreatedAt.Before(readyTasks[j].CreatedAt)
	})

	leasedTask := readyTasks[0]
	leasedTask.Status = "LEASED"
	leasedTask.LeasedToNodeID = nodeID
	exp := now.Add(leaseDuration)
	leasedTask.LeaseExpiresAt = &exp

	cpy := *leasedTask
	return &cpy, nil
}

func dynamicTaskScore(q *QueueTask, now time.Time) float64 {
	dwellMinutes := now.Sub(q.CreatedAt).Minutes()
	dwellBonus := dwellMinutes * 0.1
	if dwellBonus > 5.0 {
		dwellBonus = 5.0
	}
	verticalMult := 1.0
	v := strings.ToLower(q.Vertical)
	switch {
	case strings.Contains(v, "ai"):
		verticalMult = 1.3
	case strings.Contains(v, "software") || strings.Contains(v, "dev"):
		verticalMult = 1.15
	case strings.Contains(v, "crypto") || strings.Contains(v, "web3"):
		verticalMult = 1.1
	default:
		verticalMult = 1.0
	}
	return float64(q.Priority)*verticalMult + dwellBonus
}

func (m *MemoryStore) CompleteTask(ctx context.Context, taskID uuid.UUID, sourceID int, wm SourceWatermark) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	now := time.Now().UTC()
	resolvedSourceID := sourceID

	if task, ok := m.queue[taskID]; ok {
		task.Status = "COMPLETED"
		task.CompletedAt = &now
		task.LeasedToNodeID = ""
		if resolvedSourceID <= 0 {
			resolvedSourceID = task.SourceID
		}
	}

	if resolvedSourceID > 0 {
		if src, ok := m.sources[resolvedSourceID]; ok {
			src.LastScrapedAt = &now
			if wm.LastSeenID != "" {
				src.LastSeenID = wm.LastSeenID
			}
			if wm.SinceTimestamp > 0 {
				src.SinceTimestamp = wm.SinceTimestamp
			}
			if wm.ETag != "" {
				src.ETag = wm.ETag
			}
			if wm.LastModified != "" {
				src.LastModified = wm.LastModified
			}
		}
	}

	return nil
}

func (m *MemoryStore) CooldownTask(ctx context.Context, taskID uuid.UUID, cooldownDuration time.Duration) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	now := time.Now().UTC()
	cd := now.Add(cooldownDuration)
	if task, ok := m.queue[taskID]; ok {
		task.Status = "COOLDOWN"
		task.CooldownUntil = &cd
		task.LeasedToNodeID = ""
		task.LeaseExpiresAt = nil
	}
	return nil
}

func (m *MemoryStore) RequeueUnfinished(ctx context.Context, parentTask *QueueTask, uncompletedURLs []string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if len(uncompletedURLs) == 0 {
		return nil
	}

	now := time.Now().UTC()
	chunkSize := 4
	for i := 0; i < len(uncompletedURLs); i += chunkSize {
		end := i + chunkSize
		if end > len(uncompletedURLs) {
			end = len(uncompletedURLs)
		}
		chunk := uncompletedURLs[i:end]
		joinedTarget := strings.Join(chunk, ",")

		alreadyQueued := false
		for _, q := range m.queue {
			if q.SourceCode == parentTask.SourceCode && q.Target == joinedTarget && (q.Status == "READY" || q.Status == "LEASED") {
				alreadyQueued = true
				break
			}
		}

		if !alreadyQueued {
			newTaskID := uuid.New()
			m.queue[newTaskID] = &QueueTask{
				ID:          newTaskID,
				SourceID:    parentTask.SourceID,
				SourceCode:  parentTask.SourceCode,
				Vertical:    parentTask.Vertical,
				Target:      joinedTarget,
				MaxItems:    len(chunk),
				RateDelayMs: parentTask.RateDelayMs,
				Priority:    parentTask.Priority,
				RetryCount:  parentTask.RetryCount + 1,
				Status:      "READY",
				CreatedAt:   now,
			}
		}
	}

	return nil
}

func (m *MemoryStore) ReapExpiredLeases(ctx context.Context) (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	now := time.Now().UTC()
	reaped := 0

	for _, task := range m.queue {
		if task.Status == "LEASED" && task.LeaseExpiresAt != nil && task.LeaseExpiresAt.Before(now) {
			task.RetryCount++
			if task.RetryCount >= 4 {
				task.Status = "FAILED"
			} else {
				task.Status = "READY"
			}
			task.LeasedToNodeID = ""
			task.LeaseExpiresAt = nil
			reaped++
		}
	}

	return reaped, nil
}

func (m *MemoryStore) PruneCompletedQueue(ctx context.Context, olderThan time.Duration) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	cutoff := time.Now().UTC().Add(-olderThan)
	var toDelete []uuid.UUID

	for id, task := range m.queue {
		if task.Status == "COMPLETED" && task.CompletedAt != nil && task.CompletedAt.Before(cutoff) {
			toDelete = append(toDelete, id)
		}
	}

	for _, id := range toDelete {
		delete(m.queue, id)
	}

	return int64(len(toDelete)), nil
}

func (m *MemoryStore) UpsertArticles(ctx context.Context, articles []*ArticleRecord) (newCount int, updatedCount int, err error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	for _, a := range articles {
		if existing, ok := m.articles[a.ID]; ok {
			existing.Score = a.Score
			existing.CommentsCount = a.CommentsCount
			existing.RetweetsCount = a.RetweetsCount
			if existing.Metadata == nil {
				existing.Metadata = make(map[string]string)
			}
			for k, v := range a.Metadata {
				existing.Metadata[k] = v
			}
			if a.Content != "" {
				existing.Content = a.Content
			}
			if a.Summary != "" {
				existing.Summary = a.Summary
			}
			if a.Title != "" {
				existing.Title = a.Title
			}
			existing.ExtractedAt = a.ExtractedAt
			updatedCount++
		} else {
			cpy := *a
			m.articles[a.ID] = &cpy
			newCount++
		}
	}
	return newCount, updatedCount, nil
}

func (m *MemoryStore) GetAllArticles() []*ArticleRecord {
	m.mu.Lock()
	defer m.mu.Unlock()

	var list []*ArticleRecord
	for _, a := range m.articles {
		cpy := *a
		list = append(list, &cpy)
	}
	return list
}

func (m *MemoryStore) InsertComments(ctx context.Context, comments []*CommentRecord) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	for _, c := range comments {
		if existing, ok := m.comments[c.ID]; ok {
			existing.Score = c.Score
			if c.Body != "" {
				existing.Body = c.Body
			}
			existing.ExtractedAt = c.ExtractedAt
		} else {
			cpy := *c
			m.comments[c.ID] = &cpy
		}
	}
	return nil
}

// GetCommentsForArticles retrieves top comments for given article IDs ranked by score
func (m *MemoryStore) GetCommentsForArticles(ctx context.Context, articleIDs []string, limit int) ([]*CommentRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	idMap := make(map[string]bool, len(articleIDs))
	for _, id := range articleIDs {
		idMap[id] = true
	}

	var list []*CommentRecord
	for _, c := range m.comments {
		if idMap[c.ArticleID] {
			cpy := *c
			list = append(list, &cpy)
		}
	}

	sort.Slice(list, func(i, j int) bool {
		return list[i].Score > list[j].Score
	})

	if limit > 0 && len(list) > limit {
		list = list[:limit]
	}
	return list, nil
}

// UpsertJevEvaluation persists Phase 4 TypeSafe Jev System One evaluation results
func (m *MemoryStore) UpsertJevEvaluation(ctx context.Context, eval *JevArticleEvaluation) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	cpy := *eval
	m.evaluations[eval.ArticleID] = &cpy
	return nil
}

// GetUnevaluatedArticles returns articles that have not yet undergone Jev System One classification
func (m *MemoryStore) GetUnevaluatedArticles(ctx context.Context, limit int) ([]*ArticleRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	var list []*ArticleRecord
	for id, a := range m.articles {
		if _, ok := m.evaluations[id]; !ok {
			cpy := *a
			list = append(list, &cpy)
		}
	}
	sort.Slice(list, func(i, j int) bool {
		return list[i].ExtractedAt.After(list[j].ExtractedAt)
	})
	if limit > 0 && len(list) > limit {
		list = list[:limit]
	}
	return list, nil
}

// SaveArticleEmbedding stores a 3,072d vector into article_embeddings
func (m *MemoryStore) SaveArticleEmbedding(ctx context.Context, emb *ArticleEmbeddingRecord) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	cpy := *emb
	m.embeddings[emb.ArticleID] = &cpy
	if art, ok := m.articles[emb.ArticleID]; ok {
		art.Embedding = emb.Embedding
	}
	return nil
}

// SaveArticleEmbeddingsBatch bulk stores 3,072d vectors into article_embeddings
func (m *MemoryStore) SaveArticleEmbeddingsBatch(ctx context.Context, embs []*ArticleEmbeddingRecord) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	for _, emb := range embs {
		cpy := *emb
		m.embeddings[emb.ArticleID] = &cpy
		if art, ok := m.articles[emb.ArticleID]; ok {
			art.Embedding = emb.Embedding
		}
	}
	return nil
}

// GetUnembeddedQualifiedArticles returns items that passed the Jev pre-filter but lack 3072d embeddings, enriched with top comments
func (m *MemoryStore) GetUnembeddedQualifiedArticles(ctx context.Context, limit int) ([]*QualifiedArticleRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	var list []*QualifiedArticleRecord
	for id, a := range m.articles {
		eval, hasEval := m.evaluations[id]
		if !hasEval || !eval.PassedPrefilter {
			continue
		}
		if _, hasEmb := m.embeddings[id]; !hasEmb {
			var comments []string
			for _, c := range m.comments {
				if c.ArticleID == id && c.Body != "" {
					comments = append(comments, c.Body)
				}
			}
			topComments := strings.Join(comments, " | ")
			if len(topComments) > 1500 {
				topComments = topComments[:1500]
			}

			q := &QualifiedArticleRecord{
				ArticleRecord:            *a,
				SignalRole:               eval.SignalRole,
				DetectedArchetype:        eval.DetectedArchetype,
				StoryGravity:             eval.StoryGravity,
				HasClaimVsRealityTension: eval.HasClaimVsRealityTension,
				TopCommentsSummary:       topComments,
			}
			list = append(list, q)
		}
	}
	sort.Slice(list, func(i, j int) bool {
		return list[i].ExtractedAt.After(list[j].ExtractedAt)
	})
	if limit > 0 && len(list) > limit {
		list = list[:limit]
	}
	return list, nil
}

// SaveStagedDossier upserts a clustered anchor story dossier ready for synthesis harness
func (m *MemoryStore) SaveStagedDossier(ctx context.Context, dossier *StagedDossierRecord) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	cpy := *dossier
	if cpy.ID == uuid.Nil {
		cpy.ID = uuid.New()
	}
	cpy.UpdatedAt = time.Now().UTC()
	if cpy.CreatedAt.IsZero() {
		cpy.CreatedAt = cpy.UpdatedAt
	}
	m.dossiers[dossier.ClusterID] = &cpy
	return nil
}

// GetStagedDossiers retrieves staged dossiers filtered by vertical and status
func (m *MemoryStore) GetStagedDossiers(ctx context.Context, vertical, status string, limit int) ([]*StagedDossierRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	var list []*StagedDossierRecord
	for _, d := range m.dossiers {
		if vertical != "" && d.Vertical != vertical {
			continue
		}
		if status != "" && d.Status != status {
			continue
		}
		cpy := *d
		list = append(list, &cpy)
	}
	sort.Slice(list, func(i, j int) bool {
		return list[i].HeatScore > list[j].HeatScore
	})
	if limit > 0 && len(list) > limit {
		list = list[:limit]
	}
	return list, nil
}

// UpsertStoryLifecycle tracks story narratives for 1-week and 1-month memory retention
func (m *MemoryStore) UpsertStoryLifecycle(ctx context.Context, lifecycle *StoryLifecycleRecord) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if existing, ok := m.lifecycles[lifecycle.ClusterID]; ok {
		if !lifecycle.FirstSeenAt.IsZero() && (existing.FirstSeenAt.IsZero() || lifecycle.FirstSeenAt.Before(existing.FirstSeenAt)) {
			existing.FirstSeenAt = lifecycle.FirstSeenAt
		}
		if lifecycle.PeakHeatScore > existing.PeakHeatScore {
			existing.PeakHeatScore = lifecycle.PeakHeatScore
		}
		existing.LastActivityAt = time.Now().UTC()
		existing.TotalArticlesAbsorbed = lifecycle.TotalArticlesAbsorbed
		existing.TotalCommentsAbsorbed = lifecycle.TotalCommentsAbsorbed
		existing.WeeklySynthesisEligible = lifecycle.WeeklySynthesisEligible
		existing.MonthlySynthesisEligible = lifecycle.MonthlySynthesisEligible
		if lifecycle.StoryID != "" {
			existing.StoryID = lifecycle.StoryID
		}
		if lifecycle.HasBreakingCard {
			existing.HasBreakingCard = true
			existing.BreakingCardID = lifecycle.BreakingCardID
			existing.BreakingSynthesizedAt = lifecycle.BreakingSynthesizedAt
		}
		if lifecycle.HasWeek1Card {
			existing.HasWeek1Card = true
			existing.Week1CardID = lifecycle.Week1CardID
			existing.Week1SynthesizedAt = lifecycle.Week1SynthesizedAt
		}
		if lifecycle.HasMonth1Card {
			existing.HasMonth1Card = true
			existing.Month1CardID = lifecycle.Month1CardID
			existing.Month1SynthesizedAt = lifecycle.Month1SynthesizedAt
		}
		if lifecycle.IsFinalOutcome {
			existing.IsFinalOutcome = true
		}
		if len(lifecycle.LinkedClusterIDs) > 0 {
			for _, id := range lifecycle.LinkedClusterIDs {
				found := false
				for _, eid := range existing.LinkedClusterIDs {
					if eid == id {
						found = true
						break
					}
				}
				if !found {
					existing.LinkedClusterIDs = append(existing.LinkedClusterIDs, id)
				}
			}
		}
		existing.UpdatedAt = time.Now().UTC()
	} else {
		cpy := *lifecycle
		if cpy.ID == uuid.Nil {
			cpy.ID = uuid.New()
		}
		cpy.CreatedAt = time.Now().UTC()
		cpy.UpdatedAt = cpy.CreatedAt
		m.lifecycles[lifecycle.ClusterID] = &cpy
	}
	return nil
}

// GetActiveClusters retrieves staged dossiers updated within windowHours that are not PUBLISHED or DROPPED
func (m *MemoryStore) GetActiveClusters(ctx context.Context, windowHours int) ([]*StagedDossierRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	cutoff := time.Now().UTC().Add(-time.Duration(windowHours) * time.Hour)
	var list []*StagedDossierRecord
	for _, d := range m.dossiers {
		if d.UpdatedAt.After(cutoff) && d.Status != "PUBLISHED" && d.Status != "STALE_DROPPED" {
			cpy := *d
			list = append(list, &cpy)
		}
	}
	sort.Slice(list, func(i, j int) bool {
		return list[i].HeatScore > list[j].HeatScore
	})
	return list, nil
}

// GetHistoricalLifecycles retrieves historical narratives from story_lifecycle_tracking
func (m *MemoryStore) GetHistoricalLifecycles(ctx context.Context, windowDays int) ([]*StoryLifecycleRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	cutoff := time.Now().UTC().Add(-time.Duration(windowDays*24) * time.Hour)
	var list []*StoryLifecycleRecord
	for _, l := range m.lifecycles {
		if l.FirstSeenAt.After(cutoff) {
			cpy := *l
			list = append(list, &cpy)
		}
	}
	sort.Slice(list, func(i, j int) bool {
		return list[i].LastActivityAt.After(list[j].LastActivityAt)
	})
	return list, nil
}

// LinkClusters appends a child cluster to parent's linked_cluster_ids
func (m *MemoryStore) LinkClusters(ctx context.Context, parentClusterID, childClusterID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if parent, ok := m.lifecycles[parentClusterID]; ok {
		exists := false
		for _, id := range parent.LinkedClusterIDs {
			if id == childClusterID {
				exists = true
				break
			}
		}
		if !exists {
			parent.LinkedClusterIDs = append(parent.LinkedClusterIDs, childClusterID)
		}
		parent.LastActivityAt = time.Now().UTC()
		parent.UpdatedAt = parent.LastActivityAt
	}
	return nil
}

// GetIntelligenceStats queries current clustering, incubation, and staging metrics
func (m *MemoryStore) GetIntelligenceStats(ctx context.Context) (monitor.IntelligenceStats, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	var stats monitor.IntelligenceStats
	stats.TotalStagedDossiers = len(m.dossiers)
	for _, d := range m.dossiers {
		if d.Status == "STAGED" {
			stats.IncubatingClusters++
		} else if d.Status == "READY_TO_SYNTHESIZE" {
			stats.ReadyToSynthesizeCount++
		}
		if len(d.CompressedContext) > 0 {
			stats.CompressedDossiersCount++
		}
	}
	stats.StoryLifecyclesCount = len(m.lifecycles)
	return stats, nil
}

// GetClusterableArticles queries high-signal, embedded articles within the active window
func (m *MemoryStore) GetClusterableArticles(ctx context.Context, windowHours int) ([]*ClusterableArticleRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	cutoff := time.Now().UTC().Add(-time.Duration(windowHours) * time.Hour)
	var list []*ClusterableArticleRecord
	for _, a := range m.articles {
		if a.ExtractedAt.Before(cutoff) {
			continue
		}
		eval, ok := m.evaluations[a.ID]
		if !ok || !eval.PassedPrefilter {
			continue
		}
		emb, ok := m.embeddings[a.ID]
		if !ok || len(emb.Embedding) == 0 {
			continue
		}
		var tier string
		if a.Metadata != nil {
			tier = a.Metadata["tier"]
		}
		list = append(list, &ClusterableArticleRecord{
			ID:                       a.ID,
			SourceCode: a.SourceCode,
			Vertical:                 a.Vertical,
			URL: a.URL,
			Author:                   a.Author,
			Title:                    a.Title,
			Content:                  a.Content,
			Score:                    a.Score,
			CommentsCount:            a.CommentsCount,
			RetweetsCount:            a.RetweetsCount,
			ExtractedAt:              a.ExtractedAt,
			SignalRole:               eval.SignalRole,
			DetectedArchetype:        eval.DetectedArchetype,
			AudienceInterestScore:    eval.AudienceInterestScore,
			AudienceInterestPct:      eval.AudienceInterestPct,
			StoryGravity:             eval.StoryGravity,
			HasClaimVsRealityTension: eval.HasClaimVsRealityTension,
			Tier:                     tier,
			Embedding:                emb.Embedding,
		})
	}
	return list, nil
}

func (m *MemoryStore) GetStats(ctx context.Context) (monitor.DatabaseStats, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	var vectorCount int64
	for _, a := range m.articles {
		if len(a.Embedding) > 0 {
			vectorCount++
		}
	}
	for id := range m.embeddings {
		if _, ok := m.articles[id]; !ok {
			vectorCount++
		}
	}

	return monitor.DatabaseStats{
		ActiveConnections:   1,
		MaxConnections:      10,
		RawDataRows:         int64(len(m.articles)),
		VectorRows:          vectorCount,
		UnvectorizedBacklog: int64(len(m.articles)) - vectorCount,
	}, nil
}

func (m *MemoryStore) GetQueueCounts(ctx context.Context) (pending, inProgress, failed int, err error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	for _, q := range m.queue {
		switch q.Status {
		case "READY":
			pending++
		case "LEASED":
			inProgress++
		case "FAILED":
			failed++
		}
	}
	return pending, inProgress, failed, nil
}

// GetDetailedQueueCounts returns segregated pending counts (regular vs discoverability)
func (m *MemoryStore) GetDetailedQueueCounts(ctx context.Context) (regularPending, discoveryPending, inProgress, failed int, err error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	for _, q := range m.queue {
		switch q.Status {
		case "READY":
			if q.SourceID > 0 {
				regularPending++
			} else {
				discoveryPending++
			}
		case "LEASED":
			inProgress++
		case "FAILED":
			failed++
		}
	}
	return regularPending, discoveryPending, inProgress, failed, nil
}

func (m *MemoryStore) GetTopQueueItems(ctx context.Context, limit int) ([]monitor.LiveQueueItem, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if limit <= 0 {
		limit = 10
	}

	var ready []*QueueTask
	for _, q := range m.queue {
		if q.Status == "READY" {
			ready = append(ready, q)
		}
	}

	now := time.Now().UTC()
	sort.Slice(ready, func(i, j int) bool {
		scoreI := dynamicTaskScore(ready[i], now)
		scoreJ := dynamicTaskScore(ready[j], now)
		if scoreI != scoreJ {
			return scoreI > scoreJ
		}
		return ready[i].CreatedAt.Before(ready[j].CreatedAt)
	})

	if len(ready) > limit {
		ready = ready[:limit]
	}

	var items []monitor.LiveQueueItem
	for _, q := range ready {
		dwell := now.Sub(q.CreatedAt).Seconds()
		items = append(items, monitor.LiveQueueItem{
			ID:         q.ID.String(),
			SourceCode: q.SourceCode,
			Target:     q.Target,
			Vertical:   q.Vertical,
			Priority:   q.Priority,
			IsRegular:  q.SourceID > 0,
			DwellSec:   math.Round(dwell*10) / 10,
			CreatedAt:  q.CreatedAt,
		})
	}
	return items, nil
}

func (m *MemoryStore) GetColdCatalogStats(ctx context.Context) (articlesByPlatform map[string]int64, tableSizes map[string]float64, twAccounts []monitor.TwitterAccountStats, err error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	articlesByPlatform = make(map[string]int64)
	tableSizes = map[string]float64{
		"articles":     float64(len(m.articles)) * 0.002,
		"scrape_queue": float64(len(m.queue)) * 0.001,
	}
	twAccounts = make([]monitor.TwitterAccountStats, 0)

	for _, a := range m.articles {
		articlesByPlatform[a.SourceCode]++
	}

	return articlesByPlatform, tableSizes, twAccounts, nil
}

func (m *MemoryStore) ResolveVertical(ctx context.Context, taskID uuid.UUID, sourceCode, target string) string {
	m.mu.Lock()
	defer m.mu.Unlock()

	if q, ok := m.queue[taskID]; ok && q.Vertical != "" {
		return q.Vertical
	}
	for _, s := range m.sources {
		if s.SourceCode == sourceCode && (s.Target == target || strings.Contains(s.Target, target) || strings.Contains(target, s.Target)) {
			return s.Vertical
		}
	}
	return "tech"
}


// GetDossiersPendingCompression finds dossiers in READY_TO_SYNTHESIZE where compressed_context IS NULL
func (m *MemoryStore) GetDossiersPendingCompression(ctx context.Context, limit int) ([]*StagedDossierRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if limit <= 0 {
		limit = 10
	}
	var list []*StagedDossierRecord
	for _, d := range m.dossiers {
		if d.Status == "READY_TO_SYNTHESIZE" && len(d.CompressedContext) == 0 {
			cpy := *d
			list = append(list, &cpy)
		}
	}
	sort.Slice(list, func(i, j int) bool {
		return list[i].HeatScore > list[j].HeatScore
	})
	if len(list) > limit {
		list = list[:limit]
	}
	return list, nil
}

// SaveCompressedContext persists structured compressed debate points and sets compressed_at
func (m *MemoryStore) SaveCompressedContext(ctx context.Context, clusterID string, compressedContext []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if d, ok := m.dossiers[clusterID]; ok {
		d.CompressedContext = compressedContext
		now := time.Now().UTC()
		d.CompressedAt = &now
		d.UpdatedAt = now
	}
	return nil
}

// GetDossiersPendingSynthesis finds dossiers ready for Dual-Mode Card synthesis.
// Qualified if: (READY_TO_SYNTHESIZE with compressed_context present) OR (SYNTHESIZED with NeedsReSynthesis = true).
func (m *MemoryStore) GetDossiersPendingSynthesis(ctx context.Context, limit int) ([]*StagedDossierRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if limit <= 0 {
		limit = 10
	}
	var list []*StagedDossierRecord
	for _, d := range m.dossiers {
		if (d.Status == "READY_TO_SYNTHESIZE" && len(d.CompressedContext) > 0) || (d.Status == "SYNTHESIZED" && d.NeedsReSynthesis) {
			cpy := *d
			list = append(list, &cpy)
		}
	}
	sort.Slice(list, func(i, j int) bool {
		return list[i].HeatScore > list[j].HeatScore
	})
	if len(list) > limit {
		list = list[:limit]
	}
	return list, nil
}


// GetArticlesByIDs fetches multiple article records by their primary IDs
func (m *MemoryStore) GetArticlesByIDs(ctx context.Context, ids []string) ([]*ArticleRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	var list []*ArticleRecord
	for _, id := range ids {
		if a, ok := m.articles[id]; ok {
			cpy := *a
			list = append(list, &cpy)
		}
	}
	return list, nil
}

// SaveIntelligenceCard stores a finalized Dual-Mode Intelligence Card and transitions dossier and lifecycle status
func (m *MemoryStore) SaveIntelligenceCard(ctx context.Context, card *IntelligenceCardRecord) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	cpy := *card
	if cpy.ID == uuid.Nil {
		cpy.ID = uuid.New()
	}
	cpy.UpdatedAt = time.Now().UTC()
	if cpy.CreatedAt.IsZero() {
		cpy.CreatedAt = cpy.UpdatedAt
	}
	if cpy.SynthesizedAt.IsZero() {
		cpy.SynthesizedAt = cpy.UpdatedAt
	}
	m.cards[card.CardID] = &cpy

	// Update staged dossier
	if d, ok := m.dossiers[card.ClusterID]; ok {
		d.Status = "SYNTHESIZED"
		d.ActiveCardID = card.CardID
		d.LifecycleHorizon = card.LifecycleHorizon
		d.StageSequence = card.StageSequence
		d.NeedsReSynthesis = false
		d.UpdatedAt = time.Now().UTC()
	}

	// Update story lifecycle trace-back state
	if l, ok := m.lifecycles[card.ClusterID]; ok {
		l.StoryID = card.StoryID
		l.IsFinalOutcome = card.IsFinalOutcome
		now := time.Now().UTC()
		l.LastSynthesizedAt = &now
		l.UpdatedAt = now
		switch card.LifecycleHorizon {
		case "signal", "breaking":
			l.HasBreakingCard = true
			l.BreakingCardID = card.CardID
			l.BreakingSynthesizedAt = &now
		case "ripple", "update1":
			l.HasWeek1Card = true
			l.Week1CardID = card.CardID
			l.Week1SynthesizedAt = &now
		case "impact", "update2":
			l.HasMonth1Card = true
			l.Month1CardID = card.CardID
			l.Month1SynthesizedAt = &now
		}
	}

	return nil
}

// GetIntelligenceCard retrieves a card by its unique card_id
func (m *MemoryStore) GetIntelligenceCard(ctx context.Context, cardID string) (*IntelligenceCardRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if card, ok := m.cards[cardID]; ok {
		cpy := *card
		return &cpy, nil
	}
	return nil, fmt.Errorf("card %s not found", cardID)
}

// GetCardsByStoryID fetches all narrative progression cards for a story (breaking, update1, update2)
func (m *MemoryStore) GetCardsByStoryID(ctx context.Context, storyID string) ([]*IntelligenceCardRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	var list []*IntelligenceCardRecord
	for _, c := range m.cards {
		if c.StoryID == storyID {
			cpy := *c
			list = append(list, &cpy)
		}
	}
	sort.Slice(list, func(i, j int) bool {
		return list[i].StageSequence < list[j].StageSequence
	})
	return list, nil
}

// GetUnpublishedCards returns cards ready to be dispatched to Cloudflare D1
func (m *MemoryStore) GetUnpublishedCards(ctx context.Context, limit int) ([]*IntelligenceCardRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	var list []*IntelligenceCardRecord
	for _, c := range m.cards {
		if c.Status == "SYNTHESIZED" {
			cpy := *c
			list = append(list, &cpy)
		}
	}
	sort.Slice(list, func(i, j int) bool {
		if list[i].Rank != list[j].Rank {
			return list[i].Rank < list[j].Rank
		}
		return list[i].CulturalHeatScore > list[j].CulturalHeatScore
	})
	if limit > 0 && len(list) > limit {
		list = list[:limit]
	}
	return list, nil
}

// MarkCardsPublished marks cards as published and attaches the run_id
func (m *MemoryStore) MarkCardsPublished(ctx context.Context, cardIDs []string, runID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	now := time.Now().UTC()
	for _, id := range cardIDs {
		if c, ok := m.cards[id]; ok {
			c.Status = "PUBLISHED"
			c.RunID = runID
			c.PublishedAt = &now
		c.UpdatedAt = now
		}
		for _, d := range m.dossiers {
			if d.ActiveCardID == id {
				d.Status = "PUBLISHED"
				d.UpdatedAt = now
			}
		}
	}
	return nil
}

// ExpireStaleUnpublishedCards marks cards where status = 'SYNTHESIZED', lifecycle_horizon = 'breaking',
// and synthesized_at < NOW() - maxAge as 'EXPIRED_STALE'.
func (m *MemoryStore) ExpireStaleUnpublishedCards(ctx context.Context, maxAge time.Duration) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if maxAge <= 0 {
		maxAge = 24 * time.Hour
	}
	cutoff := time.Now().UTC().Add(-maxAge)
	var count int64
	now := time.Now().UTC()
	for _, c := range m.cards {
		if c.Status == "SYNTHESIZED" && (c.LifecycleHorizon == "breaking" || c.LifecycleHorizon == "signal") && c.SynthesizedAt.Before(cutoff) {
			c.Status = "EXPIRED_STALE"
			c.UpdatedAt = now
			if d, ok := m.dossiers[c.ClusterID]; ok {
				d.Status = "EXPIRED_STALE"
				d.UpdatedAt = now
			}
			count++
		}
	}
	return count, nil
}

// GetEligibleRetrospectiveLifecycles queries historical stories eligible for week 1 or month 1 updates
func (m *MemoryStore) GetEligibleRetrospectiveLifecycles(ctx context.Context, horizon string) ([]*StoryLifecycleRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	now := time.Now().UTC()
	var list []*StoryLifecycleRecord
	for _, l := range m.lifecycles {
		if l.IsFinalOutcome {
			continue
		}
		age := now.Sub(l.FirstSeenAt)
		switch horizon {
		case "ripple", "update1":
			if l.HasBreakingCard && !l.HasWeek1Card && l.WeeklySynthesisEligible && age >= 7*24*time.Hour && age <= 30*24*time.Hour {
				cpy := *l
				list = append(list, &cpy)
			}
		case "impact", "update2":
			if !l.HasMonth1Card && l.MonthlySynthesisEligible && age >= 30*24*time.Hour {
				cpy := *l
				list = append(list, &cpy)
			}
		}
	}
	sort.Slice(list, func(i, j int) bool {
		return list[i].PeakHeatScore > list[j].PeakHeatScore
	})
	if len(list) > 10 {
		list = list[:10]
	}
	return list, nil
}

// GetClusterTelemetry returns memory cluster telemetry for testing
func (m *MemoryStore) GetClusterTelemetry(ctx context.Context) (*monitor.ClusterTelemetry, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return &monitor.ClusterTelemetry{
		ByVertical:            make(map[string]int),
		ReadyByVertical:       make(map[string]int),
		SynthesizedByVertical: make(map[string]int),
		ActiveClusters:        make([]monitor.ClusterSummaryItem, 0),
		ReadyToSynthesize:     make([]monitor.ClusterSummaryItem, 0),
		LastClusteringAt:      time.Now().UTC(),
	}, nil
}
