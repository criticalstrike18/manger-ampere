package routex

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"time"
)

type RouteXTweet struct {
	ID              string    `json:"id"`
	AuthorHandle    string    `json:"author_handle"`
	AuthorName      string    `json:"author_name"`
	AuthorAvatar    string    `json:"author_avatar,omitempty"`
	Text            string    `json:"text"`
	URL             string    `json:"url"`
	PublishedAt     time.Time `json:"published_at"`
	PublishedAtUnix int64     `json:"published_at_unix"`
	Likes           int64     `json:"likes"`
	Retweets        int64     `json:"retweets"`
	Replies         int64     `json:"replies"`
	Quotes          int64     `json:"quotes"`
	Views           int64     `json:"views,omitempty"`
	Score           int64     `json:"score"`
	EngagementScore int64     `json:"engagement_score"`
	IsThread        bool      `json:"is_thread"`
	IsPinned        bool      `json:"is_pinned"`
	Source          string    `json:"source"`
	Media           []string  `json:"media,omitempty"`
}

type TimelineResponse struct {
	Status            string        `json:"status"`
	Username          string        `json:"username"`
	SourceUsed        string        `json:"source_used"`
	Count             int           `json:"count"`
	HoursCutoff       int           `json:"hours_cutoff"`
	PinnedFiltered    bool          `json:"pinned_filtered"`
	GeneratedAt       time.Time     `json:"generated_at"`
	Tweets            []RouteXTweet `json:"tweets"`
	CurrentTweetCount int64         `json:"current_tweet_count,omitempty"`
	FailoverActive    bool          `json:"failover_active,omitempty"`
	Notice            string        `json:"notice,omitempty"`
}

// Client interacts with the Route-X Twitter scraping service
type Client struct {
	baseURL         string
	fxTwitterBase   string
	httpClient      *http.Client
}

func NewClient(baseURL string) *Client {
	return &Client{
		baseURL:       baseURL,
		fxTwitterBase: "https://api.fxtwitter.com",
		httpClient: &http.Client{
			Timeout: 65 * time.Second,
		},
	}
}

// FetchFxTwitterLifetimeTweets fetches the lifetime tweet count from FxTwitter as a watermark fallback.
func (c *Client) FetchFxTwitterLifetimeTweets(ctx context.Context, username string) (int64, error) {
	reqCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	reqURL := fmt.Sprintf("%s/%s", c.fxTwitterBase, url.PathEscape(username))
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, reqURL, nil)
	if err != nil {
		return 0, err
	}
	req.Header.Set("User-Agent", "Evinous-Manager-RouteX/1.0")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("fxtwitter returned HTTP %d", resp.StatusCode)
	}

	var data struct {
		Code int `json:"code"`
		User struct {
			Tweets int64 `json:"tweets"`
		} `json:"user"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&data); err != nil {
		return 0, err
	}
	return data.User.Tweets, nil
}

// FetchUserTweets requests recent tweets for a user from Route-X
func (c *Client) FetchUserTweets(ctx context.Context, username string, hours, limit int, tweetsCount int64) (*TimelineResponse, error) {
	reqURL := fmt.Sprintf("%s/api/tweets?username=%s&hours=%d&limit=%d",
		c.baseURL,
		url.QueryEscape(username),
		hours,
		limit,
	)
	if tweetsCount > 0 {
		reqURL += fmt.Sprintf("&tweets_count=%d", tweetsCount)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, reqURL, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", "Evinous-Manager-RouteX/1.0")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("routex returned HTTP status %d: %s", resp.StatusCode, string(body))
	}

	var timeline TimelineResponse
	if err := json.NewDecoder(resp.Body).Decode(&timeline); err != nil {
		return nil, fmt.Errorf("failed to decode routex response: %w", err)
	}

	return &timeline, nil
}
