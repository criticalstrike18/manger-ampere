package airouter

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"sort"
	"strings"
	"time"
)

type modelsListResponse struct {
	Data []struct {
		ID string `json:"id"`
	} `json:"data"`
}

const maxDynamicFallbackModels = 3

// ExecuteWithFallback runs fn against primary, then fallback, and if both fail,
// queries GET /v1/models on the AI Router and tries available chat models that
// have not been attempted yet. It returns the result and the winning model ID.
func ExecuteWithFallback[T any](
	ctx context.Context,
	client *http.Client,
	baseURL, token string,
	primary, fallback string,
	fn func(model string) (T, error),
) (T, string, error) {
	var zero T
	var tried []string
	seen := make(map[string]bool)

	tryModel := func(m string) (T, bool, error) {
		m = strings.TrimSpace(m)
		if m == "" {
			return zero, false, nil
		}
		key := strings.ToLower(m)
		if seen[key] {
			return zero, false, nil
		}
		seen[key] = true
		tried = append(tried, m)
		res, err := fn(m)
		if err != nil {
			return zero, true, err
		}
		return res, true, nil
	}

	var lastErr error
	if res, attempted, err := tryModel(primary); attempted {
		if err == nil {
			return res, strings.TrimSpace(primary), nil
		}
		lastErr = err
		log.Printf("[WARN] Primary model %s failed: %v", primary, err)
	}

	if res, attempted, err := tryModel(fallback); attempted {
		if err == nil {
			log.Printf("[INFO] Succeeded with configured fallback model %s", fallback)
			return res, strings.TrimSpace(fallback), nil
		}
		lastErr = err
		log.Printf("[WARN] Fallback model %s failed: %v", fallback, err)
	}

	if ctx.Err() != nil {
		return zero, "", fmt.Errorf("context cancelled before dynamic model fallback: %w", ctx.Err())
	}

	discovered, discErr := DiscoverAvailableChatModels(ctx, client, baseURL, token, tried...)
	if discErr != nil {
		log.Printf("[WARN] Failed to discover fallback models from %s/v1/models: %v", strings.TrimRight(baseURL, "/"), discErr)
	} else {
		attempts := 0
		for _, candidate := range discovered {
			if ctx.Err() != nil || attempts >= maxDynamicFallbackModels {
				break
			}
			attempts++
			log.Printf("[INFO] Attempting dynamic available fallback model %s...", candidate)
			res, attempted, err := tryModel(candidate)
			if attempted {
				if err == nil {
					log.Printf("[INFO] Succeeded with dynamic fallback model %s", candidate)
					return res, candidate, nil
				}
				lastErr = err
				log.Printf("[WARN] Dynamic fallback model %s failed: %v", candidate, err)
			}
		}
	}

	if lastErr == nil {
		lastErr = fmt.Errorf("no candidate models available")
	}
	return zero, "", fmt.Errorf("all model tiers failed (tried %s): %w", strings.Join(tried, ", "), lastErr)
}

// DiscoverAvailableChatModels queries /v1/models and returns ranked candidate
// chat models, excluding non-chat, retired, or already-tried model IDs.
func DiscoverAvailableChatModels(
	ctx context.Context,
	client *http.Client,
	baseURL, token string,
	exclude ...string,
) ([]string, error) {
	trimmedBase := strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if trimmedBase == "" {
		return nil, fmt.Errorf("empty baseURL")
	}
	if client == nil {
		client = &http.Client{Timeout: 5 * time.Second}
	}

	probeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(probeCtx, http.MethodGet, trimmedBase+"/v1/models", nil)
	if err != nil {
		return nil, err
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}

	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 512*1024))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("status %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}

	var list modelsListResponse
	if err := json.Unmarshal(body, &list); err != nil {
		return nil, fmt.Errorf("decode /v1/models: %w", err)
	}

	excluded := make(map[string]bool, len(exclude))
	for _, m := range exclude {
		if t := strings.ToLower(strings.TrimSpace(m)); t != "" {
			excluded[t] = true
		}
	}

	seen := make(map[string]bool, len(list.Data))
	var candidates []string
	for _, entry := range list.Data {
		id := strings.TrimSpace(entry.ID)
		lower := strings.ToLower(id)
		if id == "" || excluded[lower] || seen[lower] || !isCandidateChatModel(lower) {
			continue
		}
		seen[lower] = true
		candidates = append(candidates, id)
	}

	sort.SliceStable(candidates, func(i, j int) bool {
		return chatModelPriority(candidates[i]) > chatModelPriority(candidates[j])
	})

	return candidates, nil
}

func isCandidateChatModel(lower string) bool {
	for _, skip := range []string{
		"claude",
		"3.8",
		"3.7",
		"3.6",
		"3.1",
		"gpt-oss",
		"embedding",
		"reranker",
		"jev-",
		"clef",
	} {
		if strings.Contains(lower, skip) {
			return false
		}
	}
	return true
}

func chatModelPriority(id string) int {
	lower := strings.ToLower(strings.TrimSpace(id))
	score := 0
	if strings.Contains(lower, "hydrogen") {
		score += 100
	} else if strings.Contains(lower, "gemini") {
		score += 50
	}
	switch {
	case strings.HasSuffix(lower, "-medium"):
		score += 40
	case strings.HasSuffix(lower, "-low"):
		score += 30
	case strings.HasSuffix(lower, "-high"):
		score += 20
	case strings.HasSuffix(lower, "-xhigh"):
		score += 10
	}
	// Prefer AGY effort-tiered chat models ahead of direct proxy 2.5 aliases.
	if lower == "gemini-2.5-flash" {
		score -= 25
	}
	return score
}
