package jev

import (
	"encoding/json"
	"fmt"
	"time"
)

// SystemOneRequest is the payload sent to POST /v1/systemone or Cloudflare Clef
type SystemOneRequest struct {
	Model     string                 `json:"model"`
	State     string                 `json:"state"`
	Questions map[string]interface{} `json:"questions"`
}

// SystemOneResponse is the structure returned by TypeSafe System One or Cloudflare Clef
type SystemOneResponse struct {
	Model   string                `json:"model"`
	Answers map[string]AnswerItem `json:"answers"`
	Usage   Usage                 `json:"usage"`
}

// AnswerItem represents a single typed answer from TypeSafe or Cloudflare Clef
type AnswerItem struct {
	Type          string             `json:"type"`
	Choice        string             `json:"choice,omitempty"`
	Score         float64            `json:"score,omitempty"`
	Noul          float64            `json:"noul,omitempty"`
	Confidence    float64            `json:"confidence,omitempty"`
	Probabilities map[string]float64 `json:"probabilities,omitempty"`
}

// Usage represents token or neuron consumption
type Usage struct {
	InputTokens  int     `json:"input_tokens"`
	OutputTokens int     `json:"output_tokens"`
	Neurons      float64 `json:"neurons,omitempty"`
}

// FilterResult holds the extracted classifications and drop decision
type FilterResult struct {
	ArticleID                string
	SignalRole               string
	DetectedArchetype        string
	AudienceInterestScore    float64
	AudienceInterestPct      float64
	StoryGravity             float64
	HasClaimVsRealityTension float64
	PassedPrefilter          bool
	DropReason               string
	EvaluatedAt              time.Time
}

// UnmarshalJSON custom unmarshaler for SystemOneResponse supporting both Jev and Cloudflare formats
func (r *SystemOneResponse) UnmarshalJSON(data []byte) error {
	type rawResponse struct {
		Model   string                `json:"model"`
		Answers map[string]AnswerItem `json:"answers"`
		Usage   Usage                 `json:"usage"`
	}

	var raw rawResponse
	if err := json.Unmarshal(data, &raw); err == nil && raw.Answers != nil && len(raw.Answers) > 0 {
		r.Model = raw.Model
		r.Answers = raw.Answers
		r.Usage = raw.Usage
		return nil
	}

	// Try Cloudflare Workers AI wrapped format: {"result": {"model": "...", "answers": {...}}}
	type cfResponse struct {
		Success bool `json:"success"`
		Result  struct {
			Model   string                `json:"model"`
			Answers map[string]AnswerItem `json:"answers"`
			Usage   Usage                 `json:"usage"`
		} `json:"result"`
	}
	var cf cfResponse
	if err := json.Unmarshal(data, &cf); err == nil && cf.Result.Answers != nil && len(cf.Result.Answers) > 0 {
		r.Model = cf.Result.Model
		if r.Model == "" {
			r.Model = "clef"
		}
		r.Answers = cf.Result.Answers
		r.Usage = cf.Result.Usage
		return nil
	}

	return fmt.Errorf("failed to decode SystemOne response: no answers found in payload: %s", string(data))
}
