package synthesis

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"manger-ampere/internal/compressor"
	"manger-ampere/internal/db"
)

type mockSynthesizer struct{}

func (m *mockSynthesizer) SynthesizeTradeAnchors(ctx context.Context, headline, vertical string, articles []MemberArticleSummary) (*TradeAnchorResult, error) {
	return &TradeAnchorResult{
		CardTitle: "OpenAI Restructures Compute Allocations",
		TradeAnchorPoints: []TradeAnchorFact{
			{
				Category: "FINANCIAL",
				Tag:      "CAPEX_EXPANSION",
				Point:    "OpenAI commits $10 billion toward dedicated custom silicon infrastructure.",
			},
			{
				Category: "OPERATIONAL",
				Tag:      "THROUGHPUT_BENCHMARK",
				Point:    "Cluster throughput improves by 3.4x on synthetic reasoning workloads.",
			},
		},
	}, nil
}

func (m *mockSynthesizer) SynthesizeExpertInsider(ctx context.Context, headline, vertical string, tradeFacts []TradeAnchorFact, articles []MemberArticleSummary) (*ExpertInsiderResult, error) {
	return &ExpertInsiderResult{
		ExpertInsiderPoints: []string{
			"Sam Altman pivots away from external foundry dependencies to safeguard long-term training margins.",
			"Echoes Google's early TPU deployment strategy in 2015 to break merchant silicon leverage.",
		},
	}, nil
}

func (m *mockSynthesizer) SynthesizeMasterCard(ctx context.Context, headline, vertical, archetype string, heat, interest float64, debatePoints []compressor.DebatePoint, tradeFacts []TradeAnchorFact, expertPoints []string) (*MasterEditorialOutput, error) {
	return &MasterEditorialOutput{
		Vertical:       vertical,
		Archetype:      archetype,
		ConsensusDelta: "cautious_optimism",
		Mode1QuickRead: db.Mode1Payload{
			Headline: "OpenAI Secures Custom Silicon Infrastructure to Slash Long-Term Compute Margins",
			KeyTakeaways: []string{
				"OpenAI commits $10 billion in dedicated silicon infrastructure.",
				"Throughput benchmark rises 3.4x on reasoning workloads.",
				"Deployment breaks reliance on external merchant silicon providers.",
			},
		},
		Mode2Deep: db.Mode2Payload{
			Headline: "OpenAI Secures Custom Silicon Infrastructure to Slash Long-Term Compute Margins",
			KeyTakeaways: []string{
				"OpenAI commits $10 billion in dedicated silicon infrastructure.",
				"Throughput benchmark rises 3.4x on reasoning workloads.",
				"Deployment breaks reliance on external merchant silicon providers.",
			},
			PerspectiveTriad: db.PerspectiveTriadPayload{
				TradeAnchor: []string{
					"OpenAI commits $10 billion toward dedicated custom silicon infrastructure.",
					"Cluster throughput improves by 3.4x on synthetic reasoning workloads.",
				},
				ExpertInsider: []string{
					"Altman pivots away from merchant silicon to protect long-term model training unit economics.",
					"Deployment strategy mirrors Google's TPU ramp in 2015 against Nvidia.",
				},
				PublicPractitioner: []string{
					"Practitioners welcome lower inference token pricing despite migration latency concerns.",
				},
			},
			StrategicContext: "The custom silicon initiative is OpenAI's most aggressive bet to safeguard API profitability against soaring merchant hardware premiums.",
			DownstreamImpact: "Anticipate tiered API discounts for reasoning models by Q3, alongside increased pressure on rival hyperscalers to offer custom accelerator options.",
		},
	}, nil
}


func TestSynthesisService_StaleCardExpiration(t *testing.T) {
	ctx := context.Background()
	store := db.NewMemoryStore()
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))

	// Setup a card synthesized 26 hours ago
	staleCard := &db.IntelligenceCardRecord{
		CardID:           "card_breaking_stale_001",
		ClusterID:        "cluster_stale_001",
		LifecycleHorizon: "breaking",
		Status:           "SYNTHESIZED",
		SynthesizedAt:    time.Now().UTC().Add(-26 * time.Hour),
	}
	staleDossier := &db.StagedDossierRecord{
		ClusterID:    "cluster_stale_001",
		ActiveCardID: "card_breaking_stale_001",
		Status:       "SYNTHESIZED",
	}
	_ = store.SaveIntelligenceCard(ctx, staleCard)
	_ = store.SaveStagedDossier(ctx, staleDossier)

	cfg := Config{
		IntervalSec:         60,
		BatchSize:           10,
		CardExpirationHours: 24,
	}
	service := NewService(store, &mockSynthesizer{}, cfg, nil, logger)

	if err := service.RunCycle(ctx); err != nil {
		t.Fatalf("RunCycle failed: %v", err)
	}

	fetched, err := store.GetIntelligenceCard(ctx, "card_breaking_stale_001")
	if err != nil {
		t.Fatalf("expected card to exist: %v", err)
	}
	if fetched.Status != "EXPIRED_STALE" {
		t.Errorf("expected card to be transitioned to EXPIRED_STALE, got %s", fetched.Status)
	}
}

func TestSynthesisService_EndToEnd(t *testing.T) {
	ctx := context.Background()
	store := db.NewMemoryStore()
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))

	// Setup mature dossier with compressed debate points
	debateBytes, _ := json.Marshal([]compressor.DebatePoint{
		{
			Aspect:        "Inference pricing",
			Sentiment:     "PRAISE",
			Detail:        "Developers anticipate cheaper token costs once custom chips are deployed.",
			VerbatimQuote: "If this brings token costs down 50%, our unit economics finally work.",
		},
	})

	partitionBytes, _ := json.Marshal(MemberPartitionPayload{
		TradeAnchors: []MemberArticleSummary{
			{
				ArticleID:  "art_openai_trade",
				SourceCode: "theinformation",
				URL:        "https://theinformation.com/articles/openai-silicon",
				Title:      "OpenAI Inks Major Foundry Deal for Custom AI Silicon",
				Author:     "Jon Swartz",
			},
		},
	})

	dossier := &db.StagedDossierRecord{
		ClusterID:           "clust_openai_silicon",
		CanonicalHeadline:   "OpenAI Developing In-House AI Accelerators",
		Vertical:            "content_ai",
		DetectedArchetype:   "TECHNICAL_DEBATE",
		HeatScore:           92.5,
		AudienceInterestPct: 88.0,
		ArticleCount:        5,
		CommentCount:        120,
		CompressedContext:   debateBytes,
		MemberRecords:       partitionBytes,
		Status:              "READY_TO_SYNTHESIZE",
		LifecycleHorizon:    "breaking",
		StageSequence:       0,
	}

	if err := store.SaveStagedDossier(ctx, dossier); err != nil {
		t.Fatalf("failed to save staged dossier: %v", err)
	}

	cfg := Config{
		IntervalSec:         60,
		BatchSize:           10,
		CardExpirationHours: 24,
	}
	mockSynth := &mockSynthesizer{}
	service := NewService(store, mockSynth, cfg, nil, logger)

	// Run synthesis cycle
	if err := service.RunCycle(ctx); err != nil {
		t.Fatalf("RunCycle failed: %v", err)
	}

	// 1. Verify intelligence card formed
	cardID := "card_breaking_clust_openai_silicon"
	card, err := store.GetIntelligenceCard(ctx, cardID)
	if err != nil {
		t.Fatalf("expected intelligence card to exist: %v", err)
	}

	if card.Status != "SYNTHESIZED" {
		t.Errorf("expected card status SYNTHESIZED, got %s", card.Status)
	}
	if card.PolishedHeadline != "OpenAI Secures Custom Silicon Infrastructure to Slash Long-Term Compute Margins" {
		t.Errorf("unexpected polished headline: %s", card.PolishedHeadline)
	}
	if card.ConsensusDelta != "cautious_optimism" {
		t.Errorf("unexpected consensus delta: %s", card.ConsensusDelta)
	}

	var m1 db.Mode1Payload
	if err := json.Unmarshal(card.Mode1QuickRead, &m1); err != nil {
		t.Fatalf("failed to unmarshal mode 1 payload: %v", err)
	}
	if len(m1.KeyTakeaways) != 3 {
		t.Errorf("expected 3 takeaways, got %d", len(m1.KeyTakeaways))
	}

	var m2 db.Mode2Payload
	if err := json.Unmarshal(card.Mode2DeepDossier, &m2); err != nil {
		t.Fatalf("failed to unmarshal mode 2 payload: %v", err)
	}
	if len(m2.PerspectiveTriad.TradeAnchor) != 2 || len(m2.PerspectiveTriad.ExpertInsider) != 2 {
		t.Errorf("unexpected triad points count: trade=%d, expert=%d", len(m2.PerspectiveTriad.TradeAnchor), len(m2.PerspectiveTriad.ExpertInsider))
	}

	// 2. Verify staged dossier transitioned
	dossiers, _ := store.GetStagedDossiers(ctx, "content_ai", "SYNTHESIZED", 10)
	if len(dossiers) == 0 {
		t.Fatalf("expected staged dossier to transition to SYNTHESIZED")
	}
	if dossiers[0].ActiveCardID != cardID {
		t.Errorf("expected active card ID to match, got %s", dossiers[0].ActiveCardID)
	}
	if dossiers[0].NeedsReSynthesis {
		t.Errorf("expected NeedsReSynthesis to be false after synthesis")
	}
}

func TestClientDynamicModelFallback(t *testing.T) {
	var triedModels []string

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/models" {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]interface{}{
				"object": "list",
				"data": []map[string]string{
					{"id": "gemini-embedding-2"},
					{"id": "claude-opus-4-6-thinking"},
					{"id": "gemini-4-hydrogen-medium"},
					{"id": "gemini-4-hydrogen-high"},
				},
			})
			return
		}
		if r.URL.Path == "/v1/chat/completions" {
			var req chatCompletionRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			triedModels = append(triedModels, req.Model)

			if req.Model == "gemini-4-hydrogen-high" {
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(chatCompletionResponse{
					Choices: []struct {
						Message struct {
							Content string `json:"content"`
						} `json:"message"`
						FinishReason string `json:"finish_reason"`
					}{
						{
							Message: struct {
								Content string `json:"content"`
							}{
								Content: `{"card_title":"Dynamic Fallback Title","trade_anchor_points":[{"category":"TECHNICAL","tag":"ARCHITECTURE","point":"Verified fallback succeeded."}]}`,
							},
							FinishReason: "stop",
						},
					},
				})
				return
			}
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`{"error":{"message":"model restricted"}}`))
			return
		}
		http.NotFound(w, r)
	}))
	defer server.Close()

	cfg := DefaultConfig()
	cfg.BaseURL = server.URL
	cfg.Token = "test-token"
	client := NewClient(cfg)

	res, err := client.SynthesizeTradeAnchors(context.Background(), "Test Story", "content_ai", []MemberArticleSummary{
		{Title: "Source 1", SourceCode: "hn", Content: "Details"},
	})
	if err != nil {
		t.Fatalf("expected dynamic fallback synthesis to succeed, got %v", err)
	}
	if res.CardTitle != "Dynamic Fallback Title" {
		t.Fatalf("unexpected card title %q", res.CardTitle)
	}
	if len(triedModels) != 3 || triedModels[0] != "gemini-4-hydrogen-medium" || triedModels[1] != "gemini-4-hydrogen-low" || triedModels[2] != "gemini-4-hydrogen-high" {
		t.Fatalf("unexpected model fallback sequence: %v", triedModels)
	}
}
