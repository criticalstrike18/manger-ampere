package synthesis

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
	"manger-ampere/internal/compressor"
)

// Client handles multi-model API calls to the AIRouter Gateway proxy
type Client struct {
	baseURL                string
	token                  string
	tradeModel             string
	tradeFallbackModel     string
	expertModel            string
	expertFallbackModel    string
	synthesisModel         string
	synthesisFallbackModel string
	httpClient             *http.Client
}

// NewClient initializes a synthesis client with specified model configs
func NewClient(cfg Config) *Client {
	baseURL := cfg.BaseURL
	tradeModel := cfg.TradeModel
	if tradeModel == "" {
		tradeModel = "gemini-4-hydrogen-medium"
	}
	tradeFallback := cfg.TradeFallbackModel
	if tradeFallback == "" {
		tradeFallback = "gemini-4-hydrogen-low"
	}
	expertModel := cfg.ExpertModel
	if expertModel == "" {
		expertModel = "gemini-4-hydrogen-medium"
	}
	expertFallback := cfg.ExpertFallbackModel
	if expertFallback == "" {
		expertFallback = "gemini-4-hydrogen-low"
	}
	synthModel := cfg.SynthesisModel
	if synthModel == "" {
		synthModel = "gemini-4-hydrogen-medium"
	}
	synthFallback := cfg.SynthesisFallbackModel
	if synthFallback == "" {
		synthFallback = "gemini-4-hydrogen-low"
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
		baseURL:                strings.TrimRight(baseURL, "/"),
		token:                  cfg.Token,
		tradeModel:             tradeModel,
		tradeFallbackModel:     tradeFallback,
		expertModel:            expertModel,
		expertFallbackModel:    expertFallback,
		synthesisModel:         synthModel,
		synthesisFallbackModel: synthFallback,
		httpClient: &http.Client{
			Transport: transport,
			Timeout:   180 * time.Second,
		},
	}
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

// SynthesizeTradeAnchors runs Step 3: Trade Anchors & Operational Facts
func (c *Client) SynthesizeTradeAnchors(ctx context.Context, headline, vertical string, articles []MemberArticleSummary) (*TradeAnchorResult, error) {
	var sb strings.Builder
	for i, art := range articles {
		sb.WriteString(fmt.Sprintf("[%d] Source: %s | Title: %s\nContent: %s\n\n", i+1, art.SourceCode, art.Title, art.Content))
	}

	systemPrompt := `You are an expert news intelligence fact extractor assembling the Metric + Operational Action Ledger.

TASK:
Extract 3 to 6 high-density operational facts from the provided verified trade reports.

CATEGORIES:
- FINANCIAL: Grosses, funding rounds, valuations, compute costs, revenue splits, pricing tiers.
- CONTRACT_POLICY: Terms of service, licensing changes, carriage deals, open-source license shifts.
- TIMELINE: Deprecation deadlines, release dates, regulatory compliance windows.
- OPERATIONAL: Runtimes, parameter counts, context windows, benchmark scores, architectural specs.

RULES:
1. Strictly 10 to 20 words per point.
2. Every point must be a declarative factual statement.
3. No editorializing or speculative opinions.

Respond ONLY with valid JSON in this exact structure:
{
  "card_title": "Crisp authoritative headline (max 8-10 words)",
  "trade_anchor_points": [
    {
      "category": "FINANCIAL | CONTRACT_POLICY | TIMELINE | OPERATIONAL",
      "tag": "UPPERCASE SHORT LABEL",
      "point": "Concise declarative factual statement (10-20 words)."
    }
  ]
}`

	userPrompt := fmt.Sprintf("STORY HEADLINE: %s\nVERTICAL: %s\n\nVERIFIED TRADE COVERAGE:\n%s", headline, vertical, sb.String())

	raw, err := c.executeWithFallback(ctx, c.tradeModel, c.tradeFallbackModel, 0.1, systemPrompt, userPrompt)
	if err != nil {
		return nil, err
	}

	raw = cleanJSON(raw)
	var res TradeAnchorResult
	if err := json.Unmarshal(raw, &res); err != nil {
		return nil, fmt.Errorf("failed to parse trade anchor JSON: %w (raw: %s)", err, string(raw))
	}
	return &res, nil
}

// SynthesizeExpertInsider runs Step 4: Cultural Expert & Strategic Insider Analysis
func (c *Client) SynthesizeExpertInsider(ctx context.Context, headline, vertical string, tradeFacts []TradeAnchorFact, articles []MemberArticleSummary) (*ExpertInsiderResult, error) {
	var factsSb strings.Builder
	for _, f := range tradeFacts {
		factsSb.WriteString(fmt.Sprintf("- [%s / %s]: %s\n", f.Category, f.Tag, f.Point))
	}

	var artSb strings.Builder
	for i, art := range articles {
		artSb.WriteString(fmt.Sprintf("[%d] Source: %s | Author: %s\nContent: %s\n\n", i+1, art.SourceCode, art.Author, art.Content))
	}

	systemPrompt := `You are an elite industry insider providing strategic deductions and historical context.

DIRECTIVES (The Story-Anchored Mandate):
1. Must explicitly name specific companies, models, architectures, founders, or executives. No vague generalizations.
2. Plain, sharp English. Barred buzzwords: landscape, paradigm, calculus, ecosystem, visceral, infrastructural.
3. Must include 2 to 4 insider strategic deductions (15-25 words each).
4. Must include exactly one dedicated historical precedent comparison point (15-25 words) directly naming prior historical events or industry precedents.

Respond ONLY with valid JSON in this exact structure:
{
  "expert_insider_points": [
    "Story-anchored insider deduction directly naming players (15-25 words).",
    "Historical precedent comparison point directly naming prior events (15-25 words)."
  ]
}`

	userPrompt := fmt.Sprintf("STORY HEADLINE: %s\nVERTICAL: %s\n\nESTABLISHED TRADE FACTS:\n%s\n\nEXPERT DISCUSSIONS & ANALYSES:\n%s",
		headline, vertical, factsSb.String(), artSb.String())

	raw, err := c.executeWithFallback(ctx, c.expertModel, c.expertFallbackModel, 0.3, systemPrompt, userPrompt)
	if err != nil {
		return nil, err
	}

	raw = cleanJSON(raw)
	var res ExpertInsiderResult
	if err := json.Unmarshal(raw, &res); err != nil {
		return nil, fmt.Errorf("failed to parse expert insider JSON: %w (raw: %s)", err, string(raw))
	}
	return &res, nil
}

// SynthesizeMasterCard runs Step 5: Master Editorial Synthesis & Card Assembly
func (c *Client) SynthesizeMasterCard(ctx context.Context, headline, vertical, archetype string, heat, interest float64, debatePoints []compressor.DebatePoint, tradeFacts []TradeAnchorFact, expertPoints []string) (*MasterEditorialOutput, error) {
	var factsSb strings.Builder
	for _, f := range tradeFacts {
		factsSb.WriteString(fmt.Sprintf("- [%s]: %s\n", f.Tag, f.Point))
	}

	var expertSb strings.Builder
	for _, ep := range expertPoints {
		expertSb.WriteString(fmt.Sprintf("- %s\n", ep))
	}

	var publicSb strings.Builder
	for _, dp := range debatePoints {
		publicSb.WriteString(fmt.Sprintf("- [%s]: %s (Quote: %q)\n", dp.Sentiment, dp.Detail, dp.VerbatimQuote))
	}

	systemPrompt := `You are the Master Editorial Synthesizer creating a finalized Dual-Mode Intelligence Card.

TASK:
Assemble the Perspective Triad (Trade Anchor + Expert Insider + Public Practitioner) with zero cross-pillar redundancy.
Then synthesize Mode 1 Quick Read and Mode 2 Deep Analytical Dossier.

SPECIFICATIONS:
1. Mode 1 Quick Read:
   - headline: Active voice headline under 12 words. No clickbait or dangling clauses.
   - key_takeaways: 3 to 4 crisp takeaways under 20 words each.
2. Mode 2 Deep Analytical Dossier:
   - headline: Matching Mode 1 headline.
   - key_takeaways: Matching Mode 1 key takeaways.
   - perspective_triad:
     * trade_anchor: 2 to 3 points under 25 words each (verified trade facts).
     * expert_insider: 2 to 3 points under 25 words each (strategic deductions naming players).
     * public_practitioner: 2 to 3 points under 25 words each (lived audience benchmarks, quotes, or sentiment).
   - strategic_context: 2 to 3 macro industry context sentences explaining why this matters.
   - downstream_impact: 2 to 3 forward-looking predictive sentences forecasting consequences and metrics to track.
3. consensus_delta: One of: "unified_consensus", "divided_backlash", "cautious_optimism", "skeptical_wait_and_see".
4. Cleanliness: No raw RSS entities (&amp;), no marketing hype, plain engineering English.

Respond ONLY with valid JSON in this exact structure:
{
  "vertical": "` + vertical + `",
  "archetype": "` + archetype + `",
  "consensus_delta": "divided_backlash",
  "mode_1_quick_read": {
    "headline": "Active voice headline under 12 words",
    "key_takeaways": [
      "Crisp takeaway bullet under 20 words.",
      "Crisp takeaway bullet under 20 words.",
      "Crisp takeaway bullet under 20 words."
    ]
  },
  "mode_2_deep_analytical_dossier": {
    "headline": "Active voice headline under 12 words",
    "key_takeaways": [
      "Crisp takeaway bullet under 20 words.",
      "Crisp takeaway bullet under 20 words.",
      "Crisp takeaway bullet under 20 words."
    ],
    "perspective_triad": {
      "trade_anchor": [
        "Verified trade fact point under 25 words."
      ],
      "expert_insider": [
        "Insider strategic deduction naming players under 25 words."
      ],
      "public_practitioner": [
        "Lived audience reaction point with quote under 25 words."
      ]
    },
    "strategic_context": "2 to 3 sentences explaining macro industry significance.",
    "downstream_impact": "2 to 3 sentences forecasting downstream consequences and metrics to track."
  }
}`

	userPrompt := fmt.Sprintf("HEADLINE: %s\nVERTICAL: %s\nARCHETYPE: %s\nHEAT: %.1f | INTEREST: %.1f\n\nPILLAR 1 - TRADE FACTS:\n%s\n\nPILLAR 2 - EXPERT INSIDER POINTS:\n%s\n\nPILLAR 3 - PRACTITIONER COMMUNITY DEBATE POINTS:\n%s",
		headline, vertical, archetype, heat, interest, factsSb.String(), expertSb.String(), publicSb.String())

	raw, err := c.executeWithFallback(ctx, c.synthesisModel, c.synthesisFallbackModel, 0.2, systemPrompt, userPrompt)
	if err != nil {
		return nil, err
	}

	raw = cleanJSON(raw)
	var res MasterEditorialOutput
	if err := json.Unmarshal(raw, &res); err != nil {
		return nil, fmt.Errorf("failed to parse master editorial JSON: %w (raw: %s)", err, string(raw))
	}
	return &res, nil
}

func (c *Client) executeWithFallback(ctx context.Context, model, fallbackModel string, temp float64, systemPrompt, userPrompt string) ([]byte, error) {
	raw, _, err := airouter.ExecuteWithFallback(
		ctx,
		c.httpClient,
		c.baseURL,
		c.token,
		model,
		fallbackModel,
		func(m string) ([]byte, error) {
			return c.callAIRouter(ctx, m, temp, systemPrompt, userPrompt)
		},
	)
	return raw, err
}

func (c *Client) callAIRouter(ctx context.Context, model string, temp float64, systemPrompt, userPrompt string) ([]byte, error) {
	reqBody := chatCompletionRequest{
		Model:       model,
		Temperature: temp,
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
		return nil, fmt.Errorf("marshal request: %w", err)
	}

	url := fmt.Sprintf("%s/v1/chat/completions", c.baseURL)
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(reqBytes))
	if err != nil {
		return nil, fmt.Errorf("create request: %w", err)
	}

	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("User-Agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) EvinousManager/1.0")
	if c.token != "" {
		httpReq.Header.Set("Authorization", "Bearer "+c.token)
	}

	resp, err := c.httpClient.Do(httpReq)
	if err != nil {
		return nil, fmt.Errorf("http request: %w", err)
	}
	defer resp.Body.Close()

	bodyBytes, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("read response body: %w", err)
	}

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("status %d: %s", resp.StatusCode, string(bodyBytes))
	}

	var chatResp chatCompletionResponse
	if err := json.Unmarshal(bodyBytes, &chatResp); err != nil {
		return nil, fmt.Errorf("unmarshal chat response: %w", err)
	}

	if chatResp.Error != nil && chatResp.Error.Message != "" {
		return nil, fmt.Errorf("model error (%s): %s", chatResp.Error.Code, chatResp.Error.Message)
	}

	if len(chatResp.Choices) == 0 {
		return nil, fmt.Errorf("empty choices in model response")
	}

	content := strings.TrimSpace(chatResp.Choices[0].Message.Content)
	return cleanJSON([]byte(content)), nil
}

func cleanJSON(b []byte) []byte {
	s := strings.TrimSpace(string(b))
	if idx := strings.Index(s, "```json"); idx != -1 {
		s = s[idx+7:]
	} else if idx := strings.Index(s, "```"); idx != -1 {
		s = s[idx+3:]
	}
	if idx := strings.LastIndex(s, "```"); idx != -1 {
		s = s[:idx]
	}
	return []byte(strings.TrimSpace(s))
}
