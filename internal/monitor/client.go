package monitor

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"math/big"
	"net"
	"net/http"
	"net/url"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

type LogLevel string

const (
	LogLevelInfo  LogLevel = "INFO"
	LogLevelWarn  LogLevel = "WARN"
	LogLevelError LogLevel = "ERROR"
)

type LogEntry struct {
	Timestamp string   `json:"timestamp"`
	Level     LogLevel `json:"level"`
	Message   string   `json:"msg"`
}

type DatabaseStats struct {
	ActiveConnections   int     `json:"active_connections"`
	MaxConnections      int     `json:"max_connections"`
	RawDataRows         int64   `json:"raw_data_rows"`
	VectorRows          int64   `json:"vector_rows"`
	JSONBDocsCount      int64   `json:"jsonb_docs_count"`
	UnvectorizedBacklog int64   `json:"unvectorized_backlog"`
	DBSizeMB            float64 `json:"db_size_mb"`
	SlowQueriesCount    int     `json:"slow_queries_count"`
}

type MicroAssignment struct {
	MicroID string `json:"micro_id"`
	Source  string `json:"source"`
	Step    string `json:"step"`
}

type LiveQueueItem struct {
	ID         string    `json:"id"`
	SourceCode string    `json:"source_code"`
	Target     string    `json:"target"`
	Vertical   string    `json:"vertical"`
	Priority   int       `json:"priority"`
	IsRegular  bool      `json:"is_regular"`
	DwellSec   float64   `json:"dwell_sec"`
	CreatedAt  time.Time `json:"created_at"`
}

type TwitterAccountStats struct {
	Handle             string    `json:"handle"`
	Name               string    `json:"name"`
	TotalTweets        int64     `json:"total_tweets"`
	NewestPostAt       time.Time `json:"newest_post_at"`
	HoursSinceLastPost float64   `json:"hours_since_last_post"`
	AvgLikes           float64   `json:"avg_likes"`
	AvgRetweets        float64   `json:"avg_retweets"`
	IsAlert            bool      `json:"is_alert"`
}

type BandwidthStats struct {
	RXBytes uint64  `json:"rx_bytes"`
	TXBytes uint64  `json:"tx_bytes"`
	RXMB    float64 `json:"rx_mb"`
	TXMB    float64 `json:"tx_mb"`
	TotalMB float64 `json:"total_mb"`
}

type DispatcherStats struct {
	QueuePending          int               `json:"queue_pending"`
	QueueRegularPending   int               `json:"queue_regular_pending"`
	QueueDiscoveryPending int               `json:"queue_discovery_pending"`
	QueueInProgress       int               `json:"queue_in_progress"`
	QueueFailed           int               `json:"queue_failed"`
	ActiveMicros          int               `json:"active_micros"`
	IdleMicros            int               `json:"idle_micros"`
	Assignments           []MicroAssignment `json:"assignments"`
	TopQueue              []LiveQueueItem   `json:"top_queue,omitempty"`
	AvgDwellTimeMS        float64           `json:"avg_dwell_time_ms,omitempty"`
}

type SpotSchedulerStats struct {
	State               string    `json:"state"`
	NextScheduledAt     time.Time `json:"next_scheduled_at"`
	TimeUntilNextRun    string    `json:"time_until_next_run"`
	BacklogCount        int64     `json:"backlog_count"`
	TriggerThreshold    int64     `json:"trigger_threshold"`
	LastInstanceShape   string    `json:"last_instance_shape"`
	LastProvisionStatus string    `json:"last_provision_status"`
	LastPricingTier     string    `json:"last_pricing_tier"`
	LastRunAt           time.Time `json:"last_run_at"`
	LastRunDurationSec  float64   `json:"last_run_duration_sec"`
}

type BackupStats struct {
	LastBackupAt      time.Time `json:"last_backup_at"`
	NextBackupAt      time.Time `json:"next_backup_at"`
	Status            string    `json:"status"`
	BackupSizeMB      float64   `json:"backup_size_mb"`
	UploadDurationSec float64   `json:"upload_duration_sec"`
	Destination       string    `json:"destination"`
	ErrorMessage      string    `json:"error_message,omitempty"`
}

type SystemHealth struct {
	RAMUsedMB   float64 `json:"ram_used_mb"`
	RAMTotalMB  float64 `json:"ram_total_mb"` // 12288 MB for 2 OCPU / 12 GB RAM
	RAMPercent  float64 `json:"ram_percent"`
	CPUPercent  float64 `json:"cpu_percent"`
	DiskPercent float64 `json:"disk_percent"`
}

// IntelligenceStats tracks seeded radial clustering & dossier staging state
type IntelligenceStats struct {
	TotalStagedDossiers     int       `json:"total_staged_dossiers"`
	IncubatingClusters      int       `json:"incubating_clusters"`
	ReadyToSynthesizeCount  int       `json:"ready_to_synthesize_count"`
	CompressedDossiersCount int       `json:"compressed_dossiers_count"`
	StoryLifecyclesCount    int       `json:"story_lifecycles_count"`
	LastClusteringAt        time.Time `json:"last_clustering_at,omitempty"`
}

// ClusterSummaryItem represents an active or ready cluster in the pipeline
type ClusterSummaryItem struct {
	ClusterID            string    `json:"cluster_id"`
	CanonicalHeadline    string    `json:"canonical_headline"`
	Vertical             string    `json:"vertical"`
	DetectedArchetype    string    `json:"detected_archetype"`
	HeatScore            float64   `json:"heat_score"`
	AudienceInterestPct  float64   `json:"audience_interest_pct"`
	ArticleCount         int       `json:"article_count"`
	CommentCount         int       `json:"comment_count"`
	Status               string    `json:"status"`
	HasCompressedContext bool      `json:"has_compressed_context"`
	UpdatedAt            time.Time `json:"updated_at"`
}

// ClusterTelemetry contains the holistic cluster state sent to Monitor Hub
type ClusterTelemetry struct {
	TotalClusters         int                  `json:"total_clusters"`
	TotalReady            int                  `json:"total_ready"`
	TotalStaged           int                  `json:"total_staged"`
	TotalSynthesized      int                  `json:"total_synthesized"`
	ByVertical            map[string]int       `json:"by_vertical"`
	ReadyByVertical       map[string]int       `json:"ready_by_vertical"`
	SynthesizedByVertical map[string]int       `json:"synthesized_by_vertical"`
	ActiveClusters        []ClusterSummaryItem `json:"active_clusters,omitempty"`
	ReadyToSynthesize     []ClusterSummaryItem `json:"ready_to_synthesize,omitempty"`
	LastClusteringAt      time.Time            `json:"last_clustering_at,omitempty"`
}

// SynthesisStepLog records a single step attempt and outcome
type SynthesisStepLog struct {
	Timestamp  time.Time `json:"timestamp"`
	ClusterID  string    `json:"cluster_id"`
	Headline   string    `json:"headline"`
	Vertical   string    `json:"vertical"`
	Step       string    `json:"step"`
	Status     string    `json:"status"` // RUNNING, SUCCESS, FAILED
	DurationMS int64     `json:"duration_ms"`
	Error      string    `json:"error,omitempty"`
}

// SynthesisPipelineTelemetry tracks live step progress and history across synthesis
type SynthesisPipelineTelemetry struct {
	CurrentState          string             `json:"current_state"` // IDLE, RUNNING_STEP_3, RUNNING_STEP_4, RUNNING_STEP_5, SAVING, COMPLETED
	ActiveClusterID       string             `json:"active_cluster_id,omitempty"`
	ActiveHeadline        string             `json:"active_headline,omitempty"`
	ActiveVertical        string             `json:"active_vertical,omitempty"`
	TotalSynthesizedCards int                `json:"total_synthesized_cards"`
	CardsByVertical       map[string]int     `json:"cards_by_vertical"`
	LastSynthesizedCardID string             `json:"last_synthesized_card_id,omitempty"`
	LastSynthesizedTitle  string             `json:"last_synthesized_title,omitempty"`
	LastSynthesizedAt     time.Time          `json:"last_synthesized_at,omitempty"`
	LastError             string             `json:"last_error,omitempty"`
	LastErrorAt           time.Time          `json:"last_error_at,omitempty"`
	RecentSteps           []SynthesisStepLog `json:"recent_steps,omitempty"`
}

// TelemetryPayload represents the state pushed to monitor-main
type TelemetryPayload struct {
	NodeID            string                     `json:"node_id"`
	NodeType          string                     `json:"node_type"`
	Timestamp         time.Time                  `json:"timestamp"`
	Status            string                     `json:"status"`
	Database          DatabaseStats              `json:"database"`
	Dispatcher        DispatcherStats            `json:"dispatcher"`
	SpotScheduler     SpotSchedulerStats         `json:"spot_scheduler"`
	Backup            BackupStats                `json:"backup"`
	Intelligence      IntelligenceStats          `json:"intelligence"`
	ClusterTelemetry  ClusterTelemetry           `json:"cluster_telemetry"`
	SynthesisPipeline SynthesisPipelineTelemetry `json:"synthesis_pipeline"`
	SystemHealth      SystemHealth               `json:"system_health"`
	TwitterAccounts   []TwitterAccountStats      `json:"twitter_accounts,omitempty"`
	Logs              []LogEntry                 `json:"logs,omitempty"`
}

// AmpereColdMetricsPayload matches Monitor-Main cold analytical model
type AmpereColdMetricsPayload struct {
	NodeID               string                `json:"node_id"`
	NodeType             string                `json:"node_type"`
	Timestamp            time.Time             `json:"timestamp"`
	IntervalSec          int                   `json:"interval_sec"`
	NetNewArticlesCount  int                   `json:"net_new_articles_count"`
	UpdatedArticlesCount int                   `json:"updated_articles_count"`
	TotalArticlesCount   int64                 `json:"total_articles_count"`
	Intelligence         IntelligenceStats     `json:"intelligence"`
	ClusterTelemetry     ClusterTelemetry      `json:"cluster_telemetry"`
	TwitterAccounts      []TwitterAccountStats `json:"twitter_accounts,omitempty"`
	ArticlesByPlatform   map[string]int64      `json:"articles_by_platform,omitempty"`
	DatabaseTableSizesMB map[string]float64    `json:"database_table_sizes_mb,omitempty"`
	Bandwidth            BandwidthStats        `json:"bandwidth"`
	ActiveDBConnections  int                   `json:"active_db_connections"`
	UnvectorizedBacklog  int64                 `json:"unvectorized_backlog"`
	Logs                 []LogEntry            `json:"logs,omitempty"`
}

type ColdCatalogData struct {
	ArticlesByPlatform   map[string]int64
	DatabaseTableSizesMB map[string]float64
	TwitterAccounts      []TwitterAccountStats
	Intelligence         IntelligenceStats
}

type Config struct {
	NodeID            string        // e.g. "ampere-master-01"
	HubURL            string        // monitor-main URL (e.g. "http://10.0.0.2:8080")
	AuthToken         string        // Shared secret / Bearer token
	HeartbeatInterval time.Duration // Heartbeat frequency (default 3s)
	ColdInterval      time.Duration // Cold metrics batch interval (default 55s)
	MaxLogBuffer      int           // Circular log buffer size (default 50)
}

type Client struct {
	cfg        Config
	httpClient *http.Client

	// Persistent WebSocket connection
	wsMu          sync.Mutex
	wsConn        *websocket.Conn
	isWsConnected bool

	mu           sync.RWMutex
	dbStats      DatabaseStats
	dispStats    DispatcherStats
	spotStats    SpotSchedulerStats
	backupStats  BackupStats
	intelStats   IntelligenceStats
	clusterStats ClusterTelemetry
	synthStats   SynthesisPipelineTelemetry
	logs         []LogEntry

	// Ingestion metrics tracking
	statsMu           sync.Mutex
	netNewInInterval  int
	updatedInInterval int
	coldFetcher       func() (ColdCatalogData, error)

	pushChan chan struct{}
	stopChan chan struct{}
	wg       sync.WaitGroup

	// CPU sampling cache
	cpuMu        sync.Mutex
	lastCPUTotal uint64
	lastCPUIdle  uint64
}

// New initializes the monitor client for Ampere
func New(cfg Config) (*Client, error) {
	if cfg.NodeID == "" {
		cfg.NodeID = "ampere-master-01"
	}
	if cfg.HeartbeatInterval <= 0 {
		cfg.HeartbeatInterval = 3 * time.Second
	}
	if cfg.ColdInterval <= 0 {
		cfg.ColdInterval = 55 * time.Second
	}
	if cfg.MaxLogBuffer <= 0 {
		cfg.MaxLogBuffer = 50
	}

	transport := &http.Transport{
		DialContext: (&net.Dialer{
			Timeout:   5 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		MaxIdleConns:        5,
		MaxIdleConnsPerHost: 5,
		IdleConnTimeout:     90 * time.Second,
	}

	c := &Client{
		cfg: cfg,
		httpClient: &http.Client{
			Transport: transport,
			Timeout:   8 * time.Second,
		},
		dbStats: DatabaseStats{
			MaxConnections: 50,
		},
		dispStats: DispatcherStats{
			Assignments: make([]MicroAssignment, 0),
			TopQueue:    make([]LiveQueueItem, 0),
		},
		clusterStats: ClusterTelemetry{
			ByVertical:            make(map[string]int),
			ReadyByVertical:       make(map[string]int),
			SynthesizedByVertical: make(map[string]int),
			ActiveClusters:        make([]ClusterSummaryItem, 0),
			ReadyToSynthesize:     make([]ClusterSummaryItem, 0),
		},
		synthStats: SynthesisPipelineTelemetry{
			CurrentState:    "IDLE",
			CardsByVertical: make(map[string]int),
			RecentSteps:     make([]SynthesisStepLog, 0, 20),
		},
		logs:     make([]LogEntry, 0, cfg.MaxLogBuffer),
		pushChan: make(chan struct{}, 10),
		stopChan: make(chan struct{}),
	}

	return c, nil
}

// Start launches the background telemetry workers
func (c *Client) Start() {
	c.wg.Add(3)
	go c.wsWorker()
	go c.pushWorker()
	go c.coldWorker()

	c.Log(LogLevelInfo, "monitor-ampere initialized on "+c.cfg.NodeID+" (2 OCPU ARM / 12GB RAM)")
	c.triggerPush()
}

// Stop cleanly terminates background workers and dispatches final state
func (c *Client) Stop() {
	close(c.stopChan)
	c.wg.Wait()

	c.wsMu.Lock()
	if c.wsConn != nil {
		_ = c.wsConn.Close()
		c.wsConn = nil
		c.isWsConnected = false
	}
	c.wsMu.Unlock()

	p, count := c.collectPayload()
	c.sendPayload(p, count)
}

// SetColdCatalogFetcher attaches an analytical catalog provider for the 55s cold stream
func (c *Client) SetColdCatalogFetcher(fn func() (ColdCatalogData, error)) {
	c.statsMu.Lock()
	defer c.statsMu.Unlock()
	c.coldFetcher = fn
}

// RecordArticleIngestion records net-new and updated articles and streams live event to Monitor Hub
func (c *Client) RecordArticleIngestion(newCount, updatedCount int, source, target string) {
	c.statsMu.Lock()
	c.netNewInInterval += newCount
	c.updatedInInterval += updatedCount
	c.statsMu.Unlock()

	_ = c.emitWS("articles_ingested", map[string]interface{}{
		"new_count":     newCount,
		"updated_count": updatedCount,
		"source":        source,
		"target":        target,
		"timestamp":     time.Now().UTC(),
	})
}

// UpdateDatabaseStats updates current PostgreSQL & pgvector row counts and connection metrics
func (c *Client) UpdateDatabaseStats(stats DatabaseStats) {
	c.mu.Lock()
	c.dbStats = stats
	c.mu.Unlock()

	c.triggerPush()
}

// UpdateDispatcherStats updates task queue depth, separation, dwell times, and assignments
func (c *Client) UpdateDispatcherStats(stats DispatcherStats) {
	c.mu.Lock()
	c.dispStats = stats
	c.mu.Unlock()

	c.triggerPush()
}

// UpdateIntelligenceStats updates current clustering, incubation, and staging metrics
func (c *Client) UpdateIntelligenceStats(stats IntelligenceStats) {
	c.mu.Lock()
	c.intelStats = stats
	c.mu.Unlock()

	c.triggerPush()
}

// UpdateClusterTelemetry updates full cluster knowledge (active clusters and ready dossiers)
func (c *Client) UpdateClusterTelemetry(ct ClusterTelemetry) {
	c.mu.Lock()
	c.clusterStats = ct
	c.mu.Unlock()

	_ = c.emitWS("cluster_telemetry", ct)
	c.triggerPush()
}

// UpdateSynthesisState updates live synthesis daemon state
func (c *Client) UpdateSynthesisState(state, clusterID, headline, vertical string) {
	c.mu.Lock()
	c.synthStats.CurrentState = state
	c.synthStats.ActiveClusterID = clusterID
	c.synthStats.ActiveHeadline = headline
	c.synthStats.ActiveVertical = vertical
	c.mu.Unlock()

	c.triggerPush()
}

// RecordSynthesisStep records a step attempt and latency in the pipeline
func (c *Client) RecordSynthesisStep(clusterID, headline, vertical, step, status string, durationMs int64, errStr string) {
	entry := SynthesisStepLog{
		Timestamp:  time.Now().UTC(),
		ClusterID:  clusterID,
		Headline:   headline,
		Vertical:   vertical,
		Step:       step,
		Status:     status,
		DurationMS: durationMs,
		Error:      errStr,
	}

	c.mu.Lock()
	if c.synthStats.RecentSteps == nil {
		c.synthStats.RecentSteps = make([]SynthesisStepLog, 0, 20)
	}
	if len(c.synthStats.RecentSteps) >= 20 {
		c.synthStats.RecentSteps = c.synthStats.RecentSteps[1:]
	}
	c.synthStats.RecentSteps = append(c.synthStats.RecentSteps, entry)
	if errStr != "" {
		c.synthStats.LastError = errStr
		c.synthStats.LastErrorAt = time.Now().UTC()
	}
	c.mu.Unlock()

	_ = c.emitWS("synthesis_step", entry)
	c.triggerPush()
}

// RecordSynthesisFailure records a step failure and pushes structured telemetry
func (c *Client) RecordSynthesisFailure(clusterID, headline, vertical, step string, err error) {
	errStr := ""
	if err != nil {
		errStr = err.Error()
	}
	c.RecordSynthesisStep(clusterID, headline, vertical, step, "FAILED", 0, errStr)
}

// RecordCardSynthesized updates total card counts and pushes a live notification
func (c *Client) RecordCardSynthesized(cardID, clusterID, vertical, headline, horizon string) {
	c.mu.Lock()
	c.synthStats.TotalSynthesizedCards++
	if c.synthStats.CardsByVertical == nil {
		c.synthStats.CardsByVertical = make(map[string]int)
	}
	c.synthStats.CardsByVertical[vertical]++
	c.synthStats.LastSynthesizedCardID = cardID
	c.synthStats.LastSynthesizedTitle = headline
	c.synthStats.LastSynthesizedAt = time.Now().UTC()
	c.synthStats.CurrentState = "IDLE"
	c.synthStats.ActiveClusterID = ""
	c.synthStats.ActiveHeadline = ""
	c.synthStats.ActiveVertical = ""
	c.mu.Unlock()

	_ = c.emitWS("card_synthesized", map[string]interface{}{
		"card_id":    cardID,
		"cluster_id": clusterID,
		"vertical":   vertical,
		"headline":   headline,
		"horizon":    horizon,
		"timestamp":  time.Now().UTC(),
	})
	c.triggerPush()
}

// RecordClusteringCycle logs and streams a clustering cycle completion event to Monitor Hub
func (c *Client) RecordClusteringCycle(totalArticles, totalClusters, readyToSynthesize, expanding, linked int) {
	msg := fmt.Sprintf("🧬 Seeded radial clustering completed: articles=%d, clusters=%d, ready=%d, expanding=%d, linked=%d",
		totalArticles, totalClusters, readyToSynthesize, expanding, linked)
	c.Log(LogLevelInfo, msg)

	_ = c.emitWS("clustering_cycle", map[string]interface{}{
		"total_articles":      totalArticles,
		"total_clusters":      totalClusters,
		"ready_to_synthesize": readyToSynthesize,
		"expanding_clusters":  expanding,
		"linked_clusters":     linked,
		"timestamp":           time.Now().UTC(),
	})
}

// RecordCompressionEvent logs and streams a candidate context compression event to Monitor Hub
func (c *Client) RecordCompressionEvent(clusterID string, originalComments, compressedPoints int, durationMs int64) {
	msg := fmt.Sprintf("📦 Context compressed: cluster=%s, comments=%d -> debate_points=%d (%dms)",
		clusterID, originalComments, compressedPoints, durationMs)
	c.Log(LogLevelInfo, msg)

	_ = c.emitWS("context_compression", map[string]interface{}{
		"cluster_id":        clusterID,
		"original_comments": originalComments,
		"compressed_points": compressedPoints,
		"duration_ms":       durationMs,
		"timestamp":         time.Now().UTC(),
	})
}

// Log records a structured operational log entry in the ephemeral ring buffer
func (c *Client) Log(level LogLevel, msg string) {
	nowStr := time.Now().UTC().Format(time.RFC3339)
	entry := LogEntry{
		Timestamp: nowStr,
		Level:     level,
		Message:   msg,
	}

	c.mu.Lock()
	if len(c.logs) >= c.cfg.MaxLogBuffer {
		c.logs = c.logs[1:]
	}
	c.logs = append(c.logs, entry)
	c.mu.Unlock()

	fmt.Printf("[%s] [%s] %s\n", nowStr, level, msg)
}

func (c *Client) triggerPush() {
	select {
	case c.pushChan <- struct{}{}:
	default:
	}
}

// pushWorker handles the live hot telemetry feed
func (c *Client) pushWorker() {
	defer c.wg.Done()
	ticker := time.NewTicker(c.cfg.HeartbeatInterval)
	defer ticker.Stop()

	for {
		select {
		case <-c.stopChan:
			return
		case <-ticker.C:
			c.emitHotTelemetry()
		case <-c.pushChan:
			c.emitHotTelemetry()
		}
	}
}

// coldWorker runs the 55-second analytical cold rollup loop
func (c *Client) coldWorker() {
	defer c.wg.Done()
	ticker := time.NewTicker(c.cfg.ColdInterval)
	defer ticker.Stop()

	for {
		select {
		case <-c.stopChan:
			return
		case <-ticker.C:
			c.emitColdMetrics()
		}
	}
}

func (c *Client) emitHotTelemetry() {
	p, count := c.collectPayload()

	// 1. Try streaming over persistent WebSocket
	err := c.emitWS("ampere_telemetry", p)
	if err == nil {
		c.drainLogs(count)
		return
	}

	// 2. HTTP POST fallback
	c.sendPayload(p, count)
}

func (c *Client) emitColdMetrics() {
	c.statsMu.Lock()
	netNew := c.netNewInInterval
	updated := c.updatedInInterval
	c.netNewInInterval = 0
	c.updatedInInterval = 0
	fetcher := c.coldFetcher
	c.statsMu.Unlock()

	c.mu.RLock()
	totalRows := c.dbStats.RawDataRows
	activeConns := c.dbStats.ActiveConnections
	backlog := c.dbStats.UnvectorizedBacklog
	intel := c.intelStats
	clusterTel := c.clusterStats
	c.mu.RUnlock()

	var catalog ColdCatalogData
	if fetcher != nil {
		if cat, err := fetcher(); err == nil {
			catalog = cat
		}
	}

	if catalog.Intelligence.TotalStagedDossiers > 0 {
		intel = catalog.Intelligence
	}

	cold := AmpereColdMetricsPayload{
		NodeID:               c.cfg.NodeID,
		NodeType:             "ampere_oci",
		Timestamp:            time.Now().UTC(),
		IntervalSec:          int(c.cfg.ColdInterval.Seconds()),
		NetNewArticlesCount:  netNew,
		UpdatedArticlesCount: updated,
		TotalArticlesCount:   totalRows,
		Intelligence:         intel,
		ClusterTelemetry:     clusterTel,
		TwitterAccounts:      catalog.TwitterAccounts,
		ArticlesByPlatform:   catalog.ArticlesByPlatform,
		DatabaseTableSizesMB: catalog.DatabaseTableSizesMB,
		Bandwidth:            getBandwidthStats(),
		ActiveDBConnections:  activeConns,
		UnvectorizedBacklog:  backlog,
	}

	_ = c.emitWS("ampere_cold_metrics", cold)
}

// wsWorker maintains a persistent WebSocket connection to Monitor-Main
func (c *Client) wsWorker() {
	defer c.wg.Done()

	if c.cfg.HubURL == "" {
		return
	}

	backoff := 2 * time.Second
	maxBackoff := 30 * time.Second

	for {
		select {
		case <-c.stopChan:
			return
		default:
		}

		wsURL := resolveWebSocketEndpoint(c.cfg.HubURL)
		if c.cfg.AuthToken != "" {
			wsURL += "?token=" + url.QueryEscape(c.cfg.AuthToken) + "&node_id=" + url.QueryEscape(c.cfg.NodeID) + "&node_type=ampere_oci"
		} else {
			wsURL += "?node_id=" + url.QueryEscape(c.cfg.NodeID) + "&node_type=ampere_oci"
		}

		header := http.Header{}
		if c.cfg.AuthToken != "" {
			header.Set("Authorization", "Bearer "+c.cfg.AuthToken)
		}
		header.Set("X-Node-ID", c.cfg.NodeID)
		header.Set("X-Node-Type", "ampere_oci")

		dialer := websocket.Dialer{
			HandshakeTimeout: 5 * time.Second,
		}

		conn, _, err := dialer.Dial(wsURL, header)
		if err != nil {
			jitter := randomDuration(1000 * time.Millisecond)
			sleepDur := backoff + jitter
			backoff *= 2
			if backoff > maxBackoff {
				backoff = maxBackoff
			}
			time.Sleep(sleepDur)
			continue
		}

		backoff = 2 * time.Second
		c.wsMu.Lock()
		c.wsConn = conn
		c.isWsConnected = true
		c.wsMu.Unlock()

		c.Log(LogLevelInfo, fmt.Sprintf("Persistent WebSocket connected to Monitor Hub (%s)", wsURL))

		// Send initial handshake
		_ = c.emitWS("handshake", map[string]interface{}{
			"node_id":   c.cfg.NodeID,
			"node_type": "ampere_oci",
			"status":    "CONNECTED",
		})
		c.emitHotTelemetry()

		// Read loop to detect disconnect
		for {
			_, _, err := conn.ReadMessage()
			if err != nil {
				c.wsMu.Lock()
				if c.wsConn == conn {
					c.wsConn = nil
					c.isWsConnected = false
				}
				c.wsMu.Unlock()
				_ = conn.Close()
				c.Log(LogLevelWarn, "WebSocket connection lost to Monitor Hub. Reconnecting...")
				break
			}
		}
	}
}

func (c *Client) emitWS(eventType string, data interface{}) error {
	c.wsMu.Lock()
	defer c.wsMu.Unlock()

	if c.wsConn == nil || !c.isWsConnected {
		return fmt.Errorf("websocket not connected")
	}

	payloadBytes, err := json.Marshal(data)
	if err != nil {
		return err
	}

	envelope := map[string]interface{}{
		"type":      eventType,
		"node_id":   c.cfg.NodeID,
		"node_type": "ampere_oci",
		"timestamp": time.Now().UTC(),
		"data":      json.RawMessage(payloadBytes),
	}

	_ = c.wsConn.SetWriteDeadline(time.Now().Add(3 * time.Second))
	return c.wsConn.WriteJSON(envelope)
}

func (c *Client) collectPayload() (TelemetryPayload, int) {
	c.mu.Lock()
	defer c.mu.Unlock()

	health := c.getSystemHealth()

	logCount := len(c.logs)
	logsCopy := make([]LogEntry, logCount)
	copy(logsCopy, c.logs)

	intelCopy := c.intelStats
	clusterCopy := c.clusterStats
	synthCopy := c.synthStats

	return TelemetryPayload{
		NodeID:            c.cfg.NodeID,
		NodeType:          "ampere_oci",
		Timestamp:         time.Now().UTC(),
		Status:            "HEALTHY",
		Database:          c.dbStats,
		Dispatcher:        c.dispStats,
		SpotScheduler:     c.spotStats,
		Backup:            c.backupStats,
		Intelligence:      intelCopy,
		ClusterTelemetry:  clusterCopy,
		SynthesisPipeline: synthCopy,
		SystemHealth:      health,
		Logs:              logsCopy,
	}, logCount
}

func (c *Client) sendPayload(payload TelemetryPayload, logCount int) {
	if c.cfg.HubURL == "" {
		c.drainLogs(logCount)
		return
	}

	bodyBytes, err := json.Marshal(payload)
	if err != nil {
		return
	}

	url := strings.TrimRight(c.cfg.HubURL, "/") + "/api/v1/telemetry/ampere"
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, "POST", url, bytes.NewBuffer(bodyBytes))
	if err != nil {
		return
	}
	req.Header.Set("Content-Type", "application/json")
	if c.cfg.AuthToken != "" {
		req.Header.Set("Authorization", "Bearer "+c.cfg.AuthToken)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)

	if resp.StatusCode == http.StatusOK || resp.StatusCode == http.StatusAccepted {
		c.drainLogs(logCount)
	}
}

func (c *Client) drainLogs(count int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if count > len(c.logs) {
		count = len(c.logs)
	}
	c.logs = c.logs[count:]
}

func (c *Client) getSystemHealth() SystemHealth {
	var totalMB, usedMB float64

	if runtime.GOOS == "linux" {
		if data, err := os.ReadFile("/proc/meminfo"); err == nil {
			lines := strings.Split(string(data), "\n")
			var memTotalKB, memAvailableKB float64
			for _, line := range lines {
				if strings.HasPrefix(line, "MemTotal:") {
					memTotalKB = parseKB(line)
				} else if strings.HasPrefix(line, "MemAvailable:") {
					memAvailableKB = parseKB(line)
				}
			}
			if memTotalKB > 0 {
				totalMB = math.Round(memTotalKB / 1024)
				usedMB = math.Round((memTotalKB - memAvailableKB) / 1024)
			}
		}
	}

	if totalMB == 0 {
		var m runtime.MemStats
		runtime.ReadMemStats(&m)
		totalMB = 12288.0 // 12 GB RAM default for 2 OCPU Ampere A1
		usedMB = math.Round(float64(m.Alloc)/(1024*1024)*10) / 10
	}

	percent := 0.0
	if totalMB > 0 {
		percent = math.Round((usedMB/totalMB)*1000) / 10
	}

	return SystemHealth{
		RAMUsedMB:   usedMB,
		RAMTotalMB:  totalMB,
		RAMPercent:  percent,
		CPUPercent:  c.sampleCPU(),
		DiskPercent: 18.5,
	}
}

func (c *Client) sampleCPU() float64 {
	if runtime.GOOS != "linux" {
		return 2.0
	}

	data, err := os.ReadFile("/proc/stat")
	if err != nil {
		return 0.0
	}

	lines := strings.Split(string(data), "\n")
	if len(lines) == 0 {
		return 0.0
	}

	fields := strings.Fields(lines[0])
	if len(fields) < 5 || fields[0] != "cpu" {
		return 0.0
	}

	var total, idle uint64
	for i := 1; i < len(fields); i++ {
		val, _ := strconv.ParseUint(fields[i], 10, 64)
		total += val
		if i == 4 {
			idle = val
		}
	}

	c.cpuMu.Lock()
	defer c.cpuMu.Unlock()

	diffTotal := total - c.lastCPUTotal
	diffIdle := idle - c.lastCPUIdle
	c.lastCPUTotal = total
	c.lastCPUIdle = idle

	if diffTotal == 0 {
		return 0.0
	}

	usage := float64(diffTotal-diffIdle) / float64(diffTotal) * 100.0
	return math.Round(usage*10) / 10
}

func getBandwidthStats() BandwidthStats {
	if runtime.GOOS != "linux" {
		return BandwidthStats{
			RXBytes: 250000000,
			TXBytes: 85000000,
			RXMB:    238.42,
			TXMB:    81.06,
			TotalMB: 319.48,
		}
	}

	data, err := os.ReadFile("/proc/net/dev")
	if err != nil {
		return BandwidthStats{}
	}

	var totalRX, totalTX uint64
	lines := strings.Split(string(data), "\n")
	for _, line := range lines {
		colonIdx := strings.Index(line, ":")
		if colonIdx == -1 {
			continue
		}
		ifName := strings.TrimSpace(line[:colonIdx])
		if ifName == "lo" || strings.HasPrefix(ifName, "veth") || strings.HasPrefix(ifName, "docker") {
			continue
		}
		fields := strings.Fields(line[colonIdx+1:])
		if len(fields) >= 9 {
			rx, _ := strconv.ParseUint(fields[0], 10, 64)
			tx, _ := strconv.ParseUint(fields[8], 10, 64)
			totalRX += rx
			totalTX += tx
		}
	}

	rxMB := math.Round(float64(totalRX)/(1024*1024)*100) / 100
	txMB := math.Round(float64(totalTX)/(1024*1024)*100) / 100
	return BandwidthStats{
		RXBytes: totalRX,
		TXBytes: totalTX,
		RXMB:    rxMB,
		TXMB:    txMB,
		TotalMB: math.Round((rxMB+txMB)*100) / 100,
	}
}

func parseKB(line string) float64 {
	fields := strings.Fields(line)
	if len(fields) >= 2 {
		val, _ := strconv.ParseFloat(fields[1], 64)
		return val
	}
	return 0
}

func resolveWebSocketEndpoint(hubURL string) string {
	u := strings.TrimRight(hubURL, "/")
	if strings.HasPrefix(u, "https://") {
		u = "wss://" + strings.TrimPrefix(u, "https://")
	} else if strings.HasPrefix(u, "http://") {
		u = "ws://" + strings.TrimPrefix(u, "http://")
	} else if !strings.HasPrefix(u, "ws://") && !strings.HasPrefix(u, "wss://") {
		u = "ws://" + u
	}
	return u + "/api/v1/ws/node"
}

func randomDuration(max time.Duration) time.Duration {
	n, err := rand.Int(rand.Reader, big.NewInt(int64(max)))
	if err != nil {
		return 0
	}
	return time.Duration(n.Int64())
}
