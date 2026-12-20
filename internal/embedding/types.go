package embedding

// Request payload for OpenAI-compatible /v1/embeddings
type EmbeddingRequest struct {
	Model      string   `json:"model"`
	Input      []string `json:"input"`
	Dimensions int      `json:"dimensions,omitempty"`
}

// EmbeddingDataItem matches OpenAI embedding output item
type EmbeddingDataItem struct {
	Object    string    `json:"object"`
	Index     int       `json:"index"`
	Embedding []float32 `json:"embedding"`
}

// EmbeddingResponse matches OpenAI embedding response
type EmbeddingResponse struct {
	Object string              `json:"object"`
	Data   []EmbeddingDataItem `json:"data"`
	Model  string              `json:"model"`
	Usage  EmbeddingUsage      `json:"usage"`
	Error  *EmbeddingAPIError  `json:"error,omitempty"`
}

type EmbeddingUsage struct {
	PromptTokens int `json:"prompt_tokens"`
	TotalTokens  int `json:"total_tokens"`
}

type EmbeddingAPIError struct {
	Message string `json:"message"`
	Type    string `json:"type"`
	Code    string `json:"code"`
}

// Config parameters for the Embedding Service
type Config struct {
	BaseURL     string
	Token       string
	Model       string
	Dimensions  int
	BatchSize   int
	IntervalSec int
}
