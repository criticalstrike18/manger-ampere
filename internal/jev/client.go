package jev

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"strings"
	"time"
)

// ClientConfig holds configuration for the Jev client and its fallbacks
type ClientConfig struct {
	BaseURL             string
	Token               string
	Timeout             time.Duration
	FallbackEnabled     bool
	CloudflareClefURL   string
	CloudflareToken     string
	CloudflareAccountID string
	CloudflareModel     string
}

// Client coordinates HTTP communication with the AIRouter Jev System One Gateway
// and falls back to Cloudflare Workers AI Clef if primary Jev is unavailable.
type Client struct {
	baseURL             string
	token               string
	fallbackEnabled     bool
	cloudflareClefURL   string
	cloudflareToken     string
	cloudflareAccountID string
	cloudflareModel     string
	httpClient          *http.Client
}

const defaultCloudflareModel = "clef"

// NewClient initializes a Jev System One API client with default Cloudflare Clef fallback
func NewClient(baseURL, token string, timeout time.Duration) *Client {
	return NewClientWithConfig(ClientConfig{
		BaseURL:         baseURL,
		Token:           token,
		Timeout:         timeout,
		FallbackEnabled: true,
	})
}

// NewClientWithConfig initializes a Jev client with full fallback configuration
func NewClientWithConfig(cfg ClientConfig) *Client {
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = 20 * time.Second
	}
	cleanURL := strings.TrimRight(strings.TrimSpace(cfg.BaseURL), "/")

	accID := strings.TrimSpace(cfg.CloudflareAccountID)
	cfToken := strings.TrimSpace(cfg.CloudflareToken)
	cfModel := strings.TrimSpace(cfg.CloudflareModel)
	if cfModel == "" {
		cfModel = defaultCloudflareModel
	}
	cfURL := strings.TrimSpace(cfg.CloudflareClefURL)
	if cfURL == "" && accID != "" {
		cfURL = fmt.Sprintf("https://api.cloudflare.com/client/v4/accounts/%s/ai/run/@cf/cloudflare/%s", accID, cfModel)
	}

	return &Client{
		baseURL:             cleanURL,
		token:               strings.TrimSpace(cfg.Token),
		fallbackEnabled:     cfg.FallbackEnabled,
		cloudflareClefURL:   cfURL,
		cloudflareToken:     cfToken,
		cloudflareAccountID: accID,
		cloudflareModel:     cfModel,
		httpClient: &http.Client{
			Timeout: timeout,
		},
	}
}

// Evaluate sends a SystemOneRequest to primary Jev gateway, falling back to Cloudflare Clef if primary fails
func (c *Client) Evaluate(ctx context.Context, req *SystemOneRequest) (*SystemOneResponse, error) {
	// 1. Try Primary AIRouter Jev
	resp, primaryErr := c.evaluateAIRouterPrimary(ctx, req)
	if primaryErr == nil {
		return resp, nil
	}

	if !c.fallbackEnabled {
		return nil, fmt.Errorf("primary jev evaluation failed: %w", primaryErr)
	}

	log.Printf("[WARN] Primary Jev evaluation failed (%v). Attempting Cloudflare Clef fallback...", primaryErr)

	// 2. Try Fallback Tier 1: AIRouter's Cloudflare route (/v1/cloudflare/systemone)
	cfAirouterResp, cfAirouterErr := c.evaluateAIRouterClef(ctx, req)
	if cfAirouterErr == nil {
		log.Printf("[INFO] Succeeded with AIRouter Cloudflare Clef fallback")
		return cfAirouterResp, nil
	}
	log.Printf("[WARN] AIRouter Cloudflare Clef fallback failed (%v). Attempting direct Cloudflare Clef endpoint...", cfAirouterErr)

	// 3. Try Fallback Tier 2: Direct Cloudflare Workers AI endpoint (@cf/cloudflare/clef)
	cfDirectResp, cfDirectErr := c.evaluateDirectClef(ctx, req)
	if cfDirectErr == nil {
		log.Printf("[INFO] Succeeded with direct Cloudflare Clef fallback")
		return cfDirectResp, nil
	}

	return nil, fmt.Errorf("all Jev evaluation tiers failed (primary: %v, airouter clef: %v, direct clef: %w)",
		primaryErr, cfAirouterErr, cfDirectErr)
}

func (c *Client) evaluateAIRouterPrimary(ctx context.Context, req *SystemOneRequest) (*SystemOneResponse, error) {
	if c.baseURL == "" || c.token == "" {
		return nil, fmt.Errorf("AIROUTER_URL and AIROUTER_TOKEN are not configured")
	}
	cloneReq := *req
	if cloneReq.Model == "" {
		cloneReq.Model = "jev-latest"
	}
	url := fmt.Sprintf("%s/v1/systemone", c.baseURL)
	return c.doPost(ctx, url, c.token, &cloneReq)
}

func (c *Client) evaluateAIRouterClef(ctx context.Context, req *SystemOneRequest) (*SystemOneResponse, error) {
	if c.baseURL == "" || c.token == "" {
		return nil, fmt.Errorf("AIROUTER_URL and AIROUTER_TOKEN are not configured")
	}
	cloneReq := *req
	cloneReq.Model = c.cloudflareModel // "clef"
	url := fmt.Sprintf("%s/v1/cloudflare/systemone", c.baseURL)
	return c.doPost(ctx, url, c.token, &cloneReq)
}

func (c *Client) evaluateDirectClef(ctx context.Context, req *SystemOneRequest) (*SystemOneResponse, error) {
	if c.cloudflareClefURL == "" || c.cloudflareToken == "" {
		return nil, fmt.Errorf("direct cloudflare clef credentials are not configured")
	}
	cloneReq := *req
	cloneReq.Model = c.cloudflareModel // "clef"
	return c.doPost(ctx, c.cloudflareClefURL, c.cloudflareToken, &cloneReq)
}

func (c *Client) doPost(ctx context.Context, targetURL, authToken string, req *SystemOneRequest) (*SystemOneResponse, error) {
	reqBody, err := json.Marshal(req)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal systemone request: %w", err)
	}

	var lastErr error
	backoffs := []time.Duration{0, 300 * time.Millisecond, 800 * time.Millisecond}

	for _, delay := range backoffs {
		if delay > 0 {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(delay):
			}
		}

		httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, targetURL, bytes.NewReader(reqBody))
		if err != nil {
			return nil, fmt.Errorf("failed to construct http request: %w", err)
		}

		httpReq.Header.Set("Content-Type", "application/json")
		if authToken != "" {
			httpReq.Header.Set("Authorization", fmt.Sprintf("Bearer %s", authToken))
		}
		// Windows browser user-agent to prevent Cloudflare WAF 403 blocks per blueprint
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

		if resp.StatusCode == http.StatusOK {
			var sysResp SystemOneResponse
			if err := json.Unmarshal(respBody, &sysResp); err != nil {
				return nil, fmt.Errorf("failed to decode response: %w (body: %s)", err, string(respBody))
			}
			return &sysResp, nil
		}

		if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500 {
			lastErr = fmt.Errorf("upstream returned http %d: %s", resp.StatusCode, string(respBody))
			continue
		}

		return nil, fmt.Errorf("upstream error (status %d): %s", resp.StatusCode, string(respBody))
	}

	return nil, fmt.Errorf("request to %s failed after retries: %w", targetURL, lastErr)
}
