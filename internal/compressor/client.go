package compressor

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"time"

	"manger-ampere/internal/airouter"
	"manger-ampere/internal/db"
)

// Client interacts with AI Router for LLM-based candidate compression
type Client struct {
	baseURL       string
	token         string
	model         string
	fallbackModel string
	httpClient    *http.Client
}

// NewClient initializes an AI Router client for context compression with fallback support
func NewClient(baseURL, token, model, fallbackModel string) *Client {
	if model == "" {
		model = "gemini-4-hydrogen-medium"
	}
	if fallbackModel == "" {
		fallbackModel = "gemini-4-hydrogen-low"
	}

	transport := &http.Transport{
		DialContext: (&net.Dialer{
			Timeout:   5 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		MaxIdleConns:        10,
		MaxIdleConnsPerHost: 10,
		IdleConnTimeout:     90 * time.Second,
	}

	return &Client{
		baseURL:       strings.TrimRight(baseURL, "/"),
		token:         token,
		model:         model,
		fallbackModel: fallbackModel,
		httpClient: &http.Client{
			Transport: transport,
			Timeout:   40 * time.Second,
		},
	}
}

// Model returns the configured primary model
func (c *Client) Model() string {
	return c.model
}

// FallbackModel returns the configured fallback model
func (c *Client) FallbackModel() string {
	return c.fallbackModel
}

type chatMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

type chatCompletionRequest struct {
	Model          string                 `json:"model"`
	Temperature    float64                `json:"temperature"`
	Messages       []chatMessage          `json:"messages"`
	ResponseFormat map[string]interface{} `json:"response_format,omitempty"`
}

type chatCompletionResponse struct {
	Choices []struct {
		Message struct {
			Content string `json:"content"`
		} `json:"message"`
		FinishReason string `json:"finish_reason"`
	} `json:"choices"`
	Error *struct {
		Message string `json:"message"`
		Code    string `json:"code"`
	} `json:"error,omitempty"`
}

type debatePointsWrapper struct {
	DebatePoints []DebatePoint `json:"debate_points"`
}

// CompressComments passes raw community comments to the LLM to extract 12-20 structured debate points.
// It tries the primary model, fallback model, and then discovers live available models via /v1/models.
func (c *Client) CompressComments(ctx context.Context, headline, vertical, archetype string, comments []*db.CommentRecord) ([]DebatePoint, error) {
	if len(comments) == 0 {
		return nil, nil
	}

	// 1. Build candidate comments text
	var sb strings.Builder
	for i, cm := range comments {
		cleanBody := strings.TrimSpace(cm.Body)
		if len(cleanBody) > 600 {
			cleanBody = cleanBody[:600] + "..."
		}
		author := cm.Author
		if author == "" {
			author = "anonymous"
		}
		sb.WriteString(fmt.Sprintf("[%d] (Score: %d | Author: %s): %s\n\n", i+1, cm.Score, author, cleanBody))
	}

	systemPrompt := `You are an expert technical intelligence filter extracting high-signal practitioner debate points from developer and community discussions.

TASK:
Extract 12 to 20 substantive, distinct debate points from the comments reflecting lived practitioner experiences, benchmark findings, technical criticisms, and real-world friction.

RULES:
1. Ground every finding in reality: hardware benchmarks, latency, API breaking changes, pricing/token costs, migration friction, and production outages.
2. Every point MUST include a direct, verbatim quote from the comments.
3. Categorize each point into one of four sentiments:
   - "PRAISE": Specific element praised, supported by verbatim quotes.
   - "PUSHBACK": Technical friction, design flaws, bug reports, pricing/ToS backlash.
   - "BENCHMARK": Real-world numbers, speedups, parameter counts, costs, or empirical measurements.
   - "CONTRARIAN": Nuanced minority take or senior practitioner counter-perspective.
4. Barred buzzwords: ecosystem, paradigm, calculus, landscape, visceral, synergies. Use sharp, plain engineering English.
5. Filter out low-effort noise ("slop", "lol", "+1", memes, puns).

Respond ONLY with valid JSON matching this schema:
{
  "debate_points": [
    {
      "aspect": "Specific topic or feature discussed (3-6 words)",
      "sentiment": "PRAISE | PUSHBACK | BENCHMARK | CONTRARIAN",
      "detail": "Core technical reasoning and practitioner context (15-25 words)",
      "verbatim_quote": "Direct quote from comment",
      "author": "Author handle if available",
      "relevance_score": 0.95
    }
  ]
}`

	userPrompt := fmt.Sprintf("STORY HEADLINE: %s\nPRIMARY VERTICAL: %s\nDETECTED ARCHETYPE: %s\n\nCANDIDATE DISCUSSIONS & COMMENTS:\n%s",
		headline, vertical, archetype, sb.String())

	points, _, err := airouter.ExecuteWithFallback(
		ctx,
		c.httpClient,
		c.baseURL,
		c.token,
		c.model,
		c.fallbackModel,
		func(model string) ([]DebatePoint, error) {
			return c.executeChatCompletion(ctx, model, systemPrompt, userPrompt)
		},
	)
	return points, err
}

func (c *Client) executeChatCompletion(ctx context.Context, model, systemPrompt, userPrompt string) ([]DebatePoint, error) {
	reqBody := chatCompletionRequest{
		Model:       model,
		Temperature: 0.1,
		Messages: []chatMessage{
			{Role: "system", Content: systemPrompt},
			{Role: "user", Content: userPrompt},
		},
		ResponseFormat: map[string]interface{}{
			"type": "json_object",
		},
	}

	reqBytes, err := json.Marshal(reqBody)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal compression request: %w", err)
	}

	url := fmt.Sprintf("%s/v1/chat/completions", c.baseURL)

	var lastErr error
	backoffs := []time.Duration{0, 1 * time.Second, 2 * time.Second}

	for _, delay := range backoffs {
		if delay > 0 {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(delay):
			}
		}

		httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(reqBytes))
		if err != nil {
			return nil, fmt.Errorf("failed to construct http request: %w", err)
		}

		httpReq.Header.Set("Content-Type", "application/json")
		if c.token != "" {
			httpReq.Header.Set("Authorization", fmt.Sprintf("Bearer %s", c.token))
		}
		httpReq.Header.Set("User-Agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36")

		resp, err := c.httpClient.Do(httpReq)
		if err != nil {
			lastErr = err
			continue
		}

		respBody, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil {
			lastErr = fmt.Errorf("failed to read response body: %w", err)
			continue
		}

		if resp.StatusCode != http.StatusOK {
			lastErr = fmt.Errorf("upstream returned http %d: %s", resp.StatusCode, string(respBody))
			// If upstream model failed to initialize or 500, break early to allow immediate fallback
			if strings.Contains(string(respBody), "failed to initialize") || strings.Contains(string(respBody), "not found") {
				return nil, lastErr
			}
			if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500 {
				continue
			}
			return nil, lastErr
		}

		var chatResp chatCompletionResponse
		if err := json.Unmarshal(respBody, &chatResp); err != nil {
			return nil, fmt.Errorf("failed to decode chat completion response: %w", err)
		}

		if len(chatResp.Choices) == 0 {
			return nil, fmt.Errorf("upstream returned no choices")
		}

		rawContent := chatResp.Choices[0].Message.Content
		points, err := parseDebatePointsJSON(rawContent)
		if err != nil {
			return nil, fmt.Errorf("failed to parse debate points json: %w (raw: %s)", err, rawContent)
		}

		return points, nil
	}

	return nil, fmt.Errorf("compression failed after retries: %w", lastErr)
}

// parseDebatePointsJSON cleans and decodes the model's JSON output
func parseDebatePointsJSON(content string) ([]DebatePoint, error) {
	trimmed := strings.TrimSpace(content)
	if strings.HasPrefix(trimmed, "```json") {
		trimmed = strings.TrimPrefix(trimmed, "```json")
		trimmed = strings.TrimSuffix(trimmed, "```")
		trimmed = strings.TrimSpace(trimmed)
	} else if strings.HasPrefix(trimmed, "```") {
		trimmed = strings.TrimPrefix(trimmed, "```")
		trimmed = strings.TrimSuffix(trimmed, "```")
		trimmed = strings.TrimSpace(trimmed)
	}

	var wrapper debatePointsWrapper
	if err := json.Unmarshal([]byte(trimmed), &wrapper); err != nil {
		// Attempt parsing as direct array
		var directList []DebatePoint
		if err2 := json.Unmarshal([]byte(trimmed), &directList); err2 == nil {
			return sanitizeDebatePoints(directList), nil
		}
		return nil, err
	}

	return sanitizeDebatePoints(wrapper.DebatePoints), nil
}

func sanitizeDebatePoints(points []DebatePoint) []DebatePoint {
	var valid []DebatePoint
	for _, p := range points {
		p.Aspect = strings.TrimSpace(p.Aspect)
		p.Detail = strings.TrimSpace(p.Detail)
		p.VerbatimQuote = strings.TrimSpace(p.VerbatimQuote)
		p.Author = strings.TrimSpace(p.Author)

		if p.Aspect == "" || (p.Detail == "" && p.VerbatimQuote == "") {
			continue
		}

		sentiment := strings.ToUpper(strings.TrimSpace(p.Sentiment))
		switch sentiment {
		case SentimentPraise, SentimentPushback, SentimentBenchmark, SentimentContrarian:
			p.Sentiment = sentiment
		default:
			p.Sentiment = SentimentPushback
		}

		if p.RelevanceScore <= 0.0 || p.RelevanceScore > 1.0 {
			p.RelevanceScore = 0.85
		}

		valid = append(valid, p)
	}
	return valid
}
