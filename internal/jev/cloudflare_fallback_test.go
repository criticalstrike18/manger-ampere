package jev

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestSystemOneResponseUnmarshal_CloudflareWrapped(t *testing.T) {
	rawJSON := `{
		"result": {
			"model": "clef",
			"answers": {
				"signal_role": {
					"type": "choice",
					"choice": "ground_truth_news"
				},
				"story_gravity": {
					"type": "score",
					"score": 0.85
				}
			},
			"usage": {
				"input_tokens": 120,
				"output_tokens": 25,
				"neurons": 1.2
			}
		},
		"success": true
	}`

	var resp SystemOneResponse
	if err := json.Unmarshal([]byte(rawJSON), &resp); err != nil {
		t.Fatalf("failed to unmarshal cloudflare response: %v", err)
	}

	if resp.Model != "clef" {
		t.Errorf("expected model 'clef', got %s", resp.Model)
	}
	if resp.Answers["signal_role"].Choice != "ground_truth_news" {
		t.Errorf("expected ground_truth_news, got %s", resp.Answers["signal_role"].Choice)
	}
	if resp.Answers["story_gravity"].Score != 0.85 {
		t.Errorf("expected score 0.85, got %f", resp.Answers["story_gravity"].Score)
	}
	if resp.Usage.Neurons != 1.2 {
		t.Errorf("expected neurons 1.2, got %f", resp.Usage.Neurons)
	}
}

func TestClientEvaluate_CloudflareFallback(t *testing.T) {
	// Primary server fails with 500
	primaryServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, `{"error": "daemon failed to initialize"}`, http.StatusInternalServerError)
	}))
	defer primaryServer.Close()

	// Direct Cloudflare endpoint succeeds
	cfServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer test-cf-token" {
			http.Error(w, "Unauthorized", http.StatusUnauthorized)
			return
		}
		resp := `{
			"result": {
				"model": "clef",
				"answers": {
					"signal_role": {
						"type": "choice",
						"choice": "ground_truth_news"
					},
					"audience_interest_score": {
						"type": "score",
						"score": 1.7
					}
				},
				"usage": {"input_tokens": 80, "output_tokens": 15}
			},
			"success": true
		}`
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(resp))
	}))
	defer cfServer.Close()

	client := NewClientWithConfig(ClientConfig{
		BaseURL:             primaryServer.URL,
		Token:               "primary-token",
		Timeout:             5 * time.Second,
		FallbackEnabled:     true,
		CloudflareClefURL:   cfServer.URL,
		CloudflareToken:     "test-cf-token",
		CloudflareAccountID: "test-acc",
		CloudflareModel:     "clef",
	})

	res, err := client.Evaluate(context.Background(), &SystemOneRequest{
		Model: "jev-latest",
		State: "Test story about cloudflare fallback",
		Questions: map[string]interface{}{
			"signal_role": map[string]interface{}{"type": "choice"},
		},
	})
	if err != nil {
		t.Fatalf("expected fallback to succeed, got error: %v", err)
	}
	if res.Model != "clef" {
		t.Errorf("expected model 'clef', got %s", res.Model)
	}
	if res.Answers["signal_role"].Choice != "ground_truth_news" {
		t.Errorf("expected choice 'ground_truth_news', got %s", res.Answers["signal_role"].Choice)
	}
}
