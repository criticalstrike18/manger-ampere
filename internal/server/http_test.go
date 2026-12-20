package server

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"manger-ampere/internal/db"
)

type dummyUpdater struct{}

func (d *dummyUpdater) TriggerFleetUpdate(url string) {}
func (d *dummyUpdater) IsUpdatePending() bool         { return false }

func TestHTTP_CardsPreviewAndPublish(t *testing.T) {
	ctx := context.Background()
	store := db.NewMemoryStore()
	authToken := "test-secret-token"

	// 1. Populate store with 1 fresh card, 1 stale card (>24h), and 1 already published card
	now := time.Now().UTC()

	freshCard := &db.IntelligenceCardRecord{
		CardID:            "card_fresh_ai_1",
		StoryID:           "story_ai_1",
		ClusterID:         "clust_ai_1",
		LifecycleHorizon:  "breaking",
		StageSequence:     0,
		CanonicalHeadline: "Frontier AI Reasoning Model Released",
		PolishedHeadline:  "Open-Source Reasoning Model Matches Proprietary Frontier Benchmarks",
		Vertical:          "content_ai",
		Status:            "SYNTHESIZED",
		CulturalHeatScore: 94.0,
		SynthesizedAt:     now.Add(-2 * time.Hour),
	}
	freshDossier := &db.StagedDossierRecord{
		ClusterID:    "clust_ai_1",
		ActiveCardID: "card_fresh_ai_1",
		Status:       "SYNTHESIZED",
	}

	staleCard := &db.IntelligenceCardRecord{
		CardID:            "card_stale_wire_2",
		StoryID:           "story_wire_2",
		ClusterID:         "clust_wire_2",
		LifecycleHorizon:  "breaking",
		StageSequence:     0,
		CanonicalHeadline: "Old Tuesday Announcement",
		PolishedHeadline:  "Old Tuesday Announcement Stale Wire",
		Vertical:          "content_ai",
		Status:            "SYNTHESIZED",
		CulturalHeatScore: 82.0,
		SynthesizedAt:     now.Add(-28 * time.Hour), // Older than 24h
	}
	staleDossier := &db.StagedDossierRecord{
		ClusterID:    "clust_wire_2",
		ActiveCardID: "card_stale_wire_2",
		Status:       "SYNTHESIZED",
	}

	publishedCard := &db.IntelligenceCardRecord{
		CardID:            "card_already_published_3",
		StoryID:           "story_prev_3",
		ClusterID:         "clust_prev_3",
		LifecycleHorizon:  "breaking",
		StageSequence:     0,
		CanonicalHeadline: "Yesterday Story",
		PolishedHeadline:  "Yesterday Story Already Served",
		Vertical:          "content_software",
		Status:            "PUBLISHED",
		CulturalHeatScore: 89.0,
		SynthesizedAt:     now.Add(-10 * time.Hour),
	}

	_ = store.SaveIntelligenceCard(ctx, freshCard)
	_ = store.SaveStagedDossier(ctx, freshDossier)
	_ = store.SaveIntelligenceCard(ctx, staleCard)
	_ = store.SaveStagedDossier(ctx, staleDossier)
	_ = store.SaveIntelligenceCard(ctx, publishedCard)

	httpServer := NewHTTPServer(0, t.TempDir(), authToken, nil, &dummyUpdater{}, store)

	// 2. Test GET /api/v1/cards/preview without token (Unauthorized)
	reqUnauth := httptest.NewRequest(http.MethodGet, "/api/v1/cards/preview", nil)
	recUnauth := httptest.NewRecorder()
	httpServer.handleCardsPreview(recUnauth, reqUnauth)
	if recUnauth.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 Unauthorized, got %d", recUnauth.Code)
	}

	// 3. Test GET /api/v1/cards/preview with valid token
	reqPreview := httptest.NewRequest(http.MethodGet, "/api/v1/cards/preview", nil)
	reqPreview.Header.Set("Authorization", "Bearer "+authToken)
	recPreview := httptest.NewRecorder()
	httpServer.handleCardsPreview(recPreview, reqPreview)
	if recPreview.Code != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d", recPreview.Code)
	}

	var previewResp struct {
		Success bool                       `json:"success"`
		Count   int                        `json:"count"`
		Cards   []*db.IntelligenceCardRecord `json:"cards"`
	}
	if err := json.Unmarshal(recPreview.Body.Bytes(), &previewResp); err != nil {
		t.Fatalf("failed to decode preview response: %v", err)
	}

	// Stale card must be expired, published card excluded -> Only freshCard returned
	if previewResp.Count != 1 {
		t.Fatalf("expected exactly 1 preview card, got %d", previewResp.Count)
	}
	if previewResp.Cards[0].CardID != "card_fresh_ai_1" {
		t.Errorf("expected card_fresh_ai_1, got %s", previewResp.Cards[0].CardID)
	}

	// Verify preview was strictly read-only (freshCard still SYNTHESIZED in DB)
	inDB, _ := store.GetIntelligenceCard(ctx, "card_fresh_ai_1")
	if inDB.Status != "SYNTHESIZED" {
		t.Errorf("expected preview to be read-only (SYNTHESIZED), got %s", inDB.Status)
	}

	// 4. Test POST /api/v1/cards/publish
	pubPayload := map[string]interface{}{
		"run_id":   "edition_morning_drop_001",
		"card_ids": []string{"card_fresh_ai_1"},
	}
	pubBytes, _ := json.Marshal(pubPayload)
	reqPub := httptest.NewRequest(http.MethodPost, "/api/v1/cards/publish", bytes.NewReader(pubBytes))
	reqPub.Header.Set("Authorization", "Bearer "+authToken)
	recPub := httptest.NewRecorder()
	httpServer.handleCardsPublish(recPub, reqPub)
	if recPub.Code != http.StatusOK {
		t.Fatalf("expected 200 OK on publish, got %d", recPub.Code)
	}

	var pubResp struct {
		Success        bool                       `json:"success"`
		RunID          string                     `json:"run_id"`
		PublishedCount int                        `json:"published_count"`
		Cards          []*db.IntelligenceCardRecord `json:"cards"`
	}
	if err := json.Unmarshal(recPub.Body.Bytes(), &pubResp); err != nil {
		t.Fatalf("failed to decode publish response: %v", err)
	}

	if pubResp.PublishedCount != 1 {
		t.Fatalf("expected 1 published card, got %d", pubResp.PublishedCount)
	}
	if pubResp.Cards[0].Status != "PUBLISHED" {
		t.Errorf("expected card status to be PUBLISHED, got %s", pubResp.Cards[0].Status)
	}
	if pubResp.Cards[0].RunID != "edition_morning_drop_001" {
		t.Errorf("expected run_id edition_morning_drop_001, got %s", pubResp.Cards[0].RunID)
	}

	// 5. Subsequent preview must now return 0 cards (since card is published)
	reqPreviewAfter := httptest.NewRequest(http.MethodGet, "/api/v1/cards/preview", nil)
	reqPreviewAfter.Header.Set("Authorization", "Bearer "+authToken)
	recPreviewAfter := httptest.NewRecorder()
	httpServer.handleCardsPreview(recPreviewAfter, reqPreviewAfter)

	var previewAfterResp struct {
		Count int `json:"count"`
	}
	_ = json.Unmarshal(recPreviewAfter.Body.Bytes(), &previewAfterResp)
	if previewAfterResp.Count != 0 {
		t.Errorf("expected 0 unpublished cards after publication, got %d", previewAfterResp.Count)
	}
}
