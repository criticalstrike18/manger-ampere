package airouter

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestExecuteWithFallbackUsesDynamicModels(t *testing.T) {
	var attempted []string

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/models" {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]interface{}{
				"object": "list",
				"data": []map[string]string{
					{"id": "gemini-embedding-2"},
					{"id": "claude-sonnet-4-6"},
					{"id": "gemini-4-hydrogen-medium"},
					{"id": "gemini-5-next-low"},
					{"id": "gemini-5-next-medium"},
				},
			})
			return
		}
		http.NotFound(w, r)
	}))
	defer server.Close()

	res, usedModel, err := ExecuteWithFallback[string](
		context.Background(),
		server.Client(),
		server.URL,
		"test-token",
		"gemini-4-hydrogen-medium",
		"gemini-4-hydrogen-low",
		func(model string) (string, error) {
			attempted = append(attempted, model)
			if strings.HasPrefix(model, "gemini-4-hydrogen-") {
				return "", fmt.Errorf("model %s retired", model)
			}
			if model == "gemini-5-next-medium" {
				return "ok:" + model, nil
			}
			return "", fmt.Errorf("unexpected model %s", model)
		},
	)
	if err != nil {
		t.Fatalf("ExecuteWithFallback failed: %v", err)
	}
	if res != "ok:gemini-5-next-medium" || usedModel != "gemini-5-next-medium" {
		t.Fatalf("unexpected result (%q, %q)", res, usedModel)
	}
	if len(attempted) != 3 || attempted[0] != "gemini-4-hydrogen-medium" || attempted[1] != "gemini-4-hydrogen-low" || attempted[2] != "gemini-5-next-medium" {
		t.Fatalf("unexpected attempt order: %v", attempted)
	}
}

func TestDiscoverAvailableChatModelsFiltersAndRanks(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]interface{}{
			"data": []map[string]string{
				{"id": "gemini-embedding-2"},
				{"id": "jev-latest"},
				{"id": "claude-opus-4-6-thinking"},
				{"id": "gemini-3.8-flash-high"},
				{"id": "gemini-2.5-flash"},
				{"id": "gemini-4-hydrogen-high"},
				{"id": "gemini-4-hydrogen-medium"},
				{"id": "gemini-4-hydrogen-low"},
			},
		})
	}))
	defer server.Close()

	got, err := DiscoverAvailableChatModels(context.Background(), server.Client(), server.URL, "", "gemini-4-hydrogen-high")
	if err != nil {
		t.Fatalf("DiscoverAvailableChatModels failed: %v", err)
	}
	want := []string{"gemini-4-hydrogen-medium", "gemini-4-hydrogen-low", "gemini-2.5-flash"}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("got %v, want %v", got, want)
	}
}
