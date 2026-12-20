package clustering

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// ArcLinkDecision represents the AI Judge's evaluation of narrative continuation
type ArcLinkDecision struct {
	IsContinuation  bool    `json:"is_continuation"`
	Confidence      float64 `json:"confidence"`
	Relationship    string  `json:"relationship"`
	Reason          string  `json:"reason"`
	FootnoteContext string  `json:"footnote_context"`
}

// ArcLinker defines the contract for validating narrative continuations
type ArcLinker interface {
	JudgeContinuation(ctx context.Context, historicalHeadline, candidateHeadline string) (*ArcLinkDecision, error)
}

// KeyRotator manages a pool of direct API keys with thread-safe round-robin rotation (for dev/local fallback)
type KeyRotator struct {
	keys    []string
	counter uint32
	mu      sync.RWMutex
}

// NewKeyRotator initializes a new key rotator
func NewKeyRotator(keys []string) *KeyRotator {
	cleanKeys := make([]string, 0, len(keys))
	seen := make(map[string]bool)
	for _, k := range keys {
		trimmed := strings.TrimSpace(k)
		if trimmed != "" && !seen[trimmed] {
			cleanKeys = append(cleanKeys, trimmed)
			seen[trimmed] = true
		}
	}
	return &KeyRotator{
		keys: cleanKeys,
	}
}

// NextKey returns the next API key in round-robin sequence
func (r *KeyRotator) NextKey() string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if len(r.keys) == 0 {
		return ""
	}
	idx := atomic.AddUint32(&r.counter, 1) - 1
	return r.keys[idx%uint32(len(r.keys))]
}

// KeyCount returns the total number of keys in the pool
func (r *KeyRotator) KeyCount() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.keys)
}

// Keys returns a copy of the keys list
func (r *KeyRotator) Keys() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]string, len(r.keys))
	copy(out, r.keys)
	return out
}

// LoadGeminiAPIKeys discovers API keys from environment variables or local key files (for dev/local testing)
func LoadGeminiAPIKeys() []string {
	var keys []string

	if envKeys := os.Getenv("GEMINI_API_KEYS"); envKeys != "" {
		for _, k := range strings.Split(envKeys, ",") {
			trimmed := strings.TrimSpace(k)
			if trimmed != "" {
				keys = append(keys, trimmed)
			}
		}
	}

	if envKey := os.Getenv("GEMINI_API_KEY"); envKey != "" {
		keys = append(keys, strings.TrimSpace(envKey))
	}

	candidatePaths := []string{
		os.Getenv("API_KEYS_FILE"),
		filepath.Join("..", "..", "Api_keys.txt"),
		filepath.Join("..", "Api_keys.txt"),
		"Api_keys.txt",
	}

	for _, path := range candidatePaths {
		if strings.TrimSpace(path) == "" {
			continue
		}
		data, err := os.ReadFile(path)
		if err == nil {
			content := string(data)
			re := regexp.MustCompile(`(?i)(?:Key[1-9]|Google|Gemini)[^=\r\n]*=\s*([^\r\n]+)`)
			matches := re.FindAllStringSubmatch(content, -1)
			for _, m := range matches {
				if len(m) > 1 {
					val := strings.TrimSpace(m[1])
					if (strings.HasPrefix(val, "AIza") || strings.HasPrefix(val, "AQ.")) && len(val) > 20 {
						keys = append(keys, val)
					}
				}
			}
			if len(keys) > 0 {
				break
			}
		}
	}

	dedup := make([]string, 0, len(keys))
	seen := make(map[string]bool)
	for _, k := range keys {
		if !seen[k] {
			dedup = append(dedup, k)
			seen[k] = true
		}
	}
	return dedup
}

const arcJudgePromptTemplate = `You are an expert news intelligence editor.

Determine if Candidate Story B is a direct narrative continuation, sequel, or immediate developing update to Historical Story A.
- Story B must report directly on the same developing real-world event, same legal conflict, same product saga, or immediate aftermath of Story A.
- Mere broad topic overlap (e.g. both about AI, both mentioning 'North America', or both about music) is NOT a continuation.

Historical Story A: "%s"
Candidate Story B: "%s"

Respond ONLY with valid JSON in this exact structure:
{
  "is_continuation": true or false,
  "confidence": 0.0 to 1.0,
  "relationship": "DIRECT_SEQUEL" or "SAME_EVENT_DEVELOPMENT" or "UNRELATED_THEMATIC_SIMILARITY" or "COINCIDENTAL_WORD_OVERLAP",
  "reason": "1-sentence explanation",
  "footnote_context": "1-sentence description of original arc for synthesis footnote, or empty string"
}`

// GeminiArcLinker implements ArcLinker via AIRouter Gateway (production) or direct Google API (fallback/local)
type GeminiArcLinker struct {
	token         string      // AIRouter bearer token (production)
	rotator       *KeyRotator // Direct key pool (dev/offline fallback)
	primaryModel  string      // Default: "gemini-3.5-flash-lite"
	fallbackModel string      // Default: "gemini-3.1-flash-lite"
	baseURL       string      // e.g. "https://your-ai-gateway.example"
	client        *http.Client
	logger        *slog.Logger
}

// NewAIRouterArcLinker creates an ArcLinker that proxies calls through the central AIRouter Gateway
func NewAIRouterArcLinker(baseURL, token, primaryModel, fallbackModel string, logger *slog.Logger) *GeminiArcLinker {
	if logger == nil {
		logger = slog.Default()
	}
	baseURL = strings.TrimSpace(baseURL)
	token = strings.TrimSpace(token)
	if primaryModel == "" {
		primaryModel = "gemini-3.5-flash-lite"
	}
	if fallbackModel == "" {
		fallbackModel = "gemini-3.1-flash-lite"
	}
	return &GeminiArcLinker{
		token:         token,
		primaryModel:  primaryModel,
		fallbackModel: fallbackModel,
		baseURL:       strings.TrimRight(baseURL, "/"),
		client: &http.Client{
			Timeout: 25 * time.Second,
		},
		logger: logger,
	}
}

// NewGeminiArcLinker creates an ArcLinker that calls Google Gemini directly with a pool of keys
func NewGeminiArcLinker(keys []string, primaryModel, fallbackModel string, logger *slog.Logger) *GeminiArcLinker {
	if logger == nil {
		logger = slog.Default()
	}
	if primaryModel == "" {
		primaryModel = "gemini-3.5-flash-lite"
	}
	if fallbackModel == "" {
		fallbackModel = "gemini-3.1-flash-lite"
	}
	return &GeminiArcLinker{
		rotator:       NewKeyRotator(keys),
		primaryModel:  primaryModel,
		fallbackModel: fallbackModel,
		baseURL:       "https://generativelanguage.googleapis.com/v1beta",
		client: &http.Client{
			Timeout: 20 * time.Second,
		},
		logger: logger,
	}
}

// SetBaseURL overrides the base URL (useful for integration testing against mock servers)
func (l *GeminiArcLinker) SetBaseURL(url string) {
	l.baseURL = strings.TrimRight(url, "/")
}

// JudgeContinuation evaluates whether candidateHeadline is a narrative continuation of historicalHeadline
func (l *GeminiArcLinker) JudgeContinuation(ctx context.Context, historicalHeadline, candidateHeadline string) (*ArcLinkDecision, error) {
	prompt := fmt.Sprintf(arcJudgePromptTemplate, historicalHeadline, candidateHeadline)

	// 1. Attempt with primary model (gemini-3.5-flash-lite)
	decision, err := l.executeModelRequest(ctx, l.primaryModel, prompt)
	if err == nil && decision != nil {
		return decision, nil
	}

	l.logger.Warn("Primary ArcLinker model failed, falling back to backup model",
		"primary_model", l.primaryModel,
		"fallback_model", l.fallbackModel,
		"error", err,
	)

	// 2. Attempt with fallback model (gemini-3.1-flash-lite)
	decision, fbErr := l.executeModelRequest(ctx, l.fallbackModel, prompt)
	if fbErr == nil && decision != nil {
		l.logger.Info("ArcLinker successfully resolved via fallback model",
			"model", l.fallbackModel,
			"is_continuation", decision.IsContinuation,
		)
		return decision, nil
	}

	return nil, fmt.Errorf("all ArcLinker models failed: primary err: %v, fallback err: %w", err, fbErr)
}

func (l *GeminiArcLinker) executeModelRequest(ctx context.Context, model, prompt string) (*ArcLinkDecision, error) {
	// Mode A: AIRouter Gateway Proxy (token configured)
	if l.token != "" {
		return l.callAIRouter(ctx, model, prompt)
	}

	// Mode B: Direct key pool (rotator configured)
	if l.rotator != nil && l.rotator.KeyCount() > 0 {
		return l.callDirectKeys(ctx, model, prompt)
	}

	return nil, fmt.Errorf("neither AIRouter token nor direct API keys configured for ArcLinker")
}

func (l *GeminiArcLinker) callAIRouter(ctx context.Context, model, prompt string) (*ArcLinkDecision, error) {
	reqData := buildGeminiPayload(prompt)
	bodyBytes, err := json.Marshal(reqData)
	if err != nil {
		return nil, fmt.Errorf("marshal request failed: %w", err)
	}

	url := fmt.Sprintf("%s/v1beta/models/%s:generateContent", l.baseURL, model)
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(bodyBytes))
	if err != nil {
		return nil, fmt.Errorf("create http request failed: %w", err)
	}

	httpReq.Header.Set("Authorization", "Bearer "+l.token)
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("User-Agent", "Evinous-Ampere/1.0")

	resp, err := l.client.Do(httpReq)
	if err != nil {
		return nil, fmt.Errorf("AIRouter request failed: %w", err)
	}
	defer resp.Body.Close()

	respBytes, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("read response body failed: %w", err)
	}

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("AIRouter error (HTTP %d): %s", resp.StatusCode, string(respBytes))
	}

	return parseGeminiResponse(respBytes)
}

func (l *GeminiArcLinker) callDirectKeys(ctx context.Context, model, prompt string) (*ArcLinkDecision, error) {
	reqData := buildGeminiPayload(prompt)
	bodyBytes, err := json.Marshal(reqData)
	if err != nil {
		return nil, fmt.Errorf("marshal request failed: %w", err)
	}

	keyCount := l.rotator.KeyCount()
	var lastErr error

	for attempt := 0; attempt < keyCount; attempt++ {
		key := l.rotator.NextKey()
		if key == "" {
			break
		}

		url := fmt.Sprintf("%s/models/%s:generateContent?key=%s", l.baseURL, model, key)
		httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(bodyBytes))
		if err != nil {
			lastErr = err
			continue
		}
		httpReq.Header.Set("Content-Type", "application/json")

		resp, err := l.client.Do(httpReq)
		if err != nil {
			lastErr = err
			continue
		}

		respBytes, readErr := io.ReadAll(resp.Body)
		resp.Body.Close()
		if readErr != nil {
			lastErr = readErr
			continue
		}

		if resp.StatusCode == http.StatusTooManyRequests {
			lastErr = fmt.Errorf("quota exceeded (HTTP 429)")
			continue
		}

		if resp.StatusCode != http.StatusOK {
			lastErr = fmt.Errorf("API error (HTTP %d): %s", resp.StatusCode, string(respBytes))
			continue
		}

		decision, parseErr := parseGeminiResponse(respBytes)
		if parseErr != nil {
			lastErr = parseErr
			continue
		}

		return decision, nil
	}

	return nil, lastErr
}

// geminiReqBody formats Google Generative Language API payload
type geminiReqBody struct {
	Contents []struct {
		Parts []struct {
			Text string `json:"text"`
		} `json:"parts"`
	} `json:"contents"`
	GenerationConfig struct {
		Temperature     float64 `json:"temperature"`
		ResponseMIMEType string  `json:"responseMimeType,omitempty"`
	} `json:"generationConfig"`
}

type geminiRespBody struct {
	Candidates []struct {
		Content struct {
			Parts []struct {
				Text string `json:"text"`
			} `json:"parts"`
		} `json:"content"`
		FinishReason string `json:"finishReason"`
	} `json:"candidates"`
	Error *struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
		Status  string `json:"status"`
	} `json:"error"`
}

func buildGeminiPayload(prompt string) geminiReqBody {
	reqData := geminiReqBody{}
	reqData.Contents = append(reqData.Contents, struct {
		Parts []struct {
			Text string `json:"text"`
		} `json:"parts"`
	}{
		Parts: []struct {
			Text string `json:"text"`
		}{
			{Text: prompt},
		},
	})
	reqData.GenerationConfig.Temperature = 0.0
	reqData.GenerationConfig.ResponseMIMEType = "application/json"
	return reqData
}

func parseGeminiResponse(respBytes []byte) (*ArcLinkDecision, error) {
	var parsed geminiRespBody
	if err := json.Unmarshal(respBytes, &parsed); err != nil {
		return nil, fmt.Errorf("unmarshal gemini response failed: %w", err)
	}

	if parsed.Error != nil {
		return nil, fmt.Errorf("gemini api returned error: %s (code %d)", parsed.Error.Message, parsed.Error.Code)
	}

	if len(parsed.Candidates) == 0 || len(parsed.Candidates[0].Content.Parts) == 0 {
		return nil, fmt.Errorf("empty candidates in gemini response")
	}

	rawText := parsed.Candidates[0].Content.Parts[0].Text
	decision, err := parseDecisionJSON(rawText)
	if err != nil {
		return nil, fmt.Errorf("failed to parse judge decision json: %w (raw: %s)", err, rawText)
	}

	return decision, nil
}

func parseDecisionJSON(rawText string) (*ArcLinkDecision, error) {
	trimmed := strings.TrimSpace(rawText)

	if strings.HasPrefix(trimmed, "```") {
		lines := strings.Split(trimmed, "\n")
		if len(lines) >= 2 {
			end := len(lines)
			if strings.HasPrefix(strings.TrimSpace(lines[len(lines)-1]), "```") {
				end = len(lines) - 1
			}
			trimmed = strings.TrimSpace(strings.Join(lines[1:end], "\n"))
		}
	}

	startIdx := strings.Index(trimmed, "{")
	endIdx := strings.LastIndex(trimmed, "}")
	if startIdx != -1 && endIdx > startIdx {
		trimmed = trimmed[startIdx : endIdx+1]
	}

	var d ArcLinkDecision
	if err := json.Unmarshal([]byte(trimmed), &d); err != nil {
		return nil, err
	}
	return &d, nil
}
