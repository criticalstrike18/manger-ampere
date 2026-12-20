package server

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"manger-ampere/internal/db"
	"manger-ampere/internal/monitor"
)

type FleetUpdater interface {
	TriggerFleetUpdate(downloadURL string)
	IsUpdatePending() bool
}

type HTTPServer struct {
	addr          string
	downloadsDir  string
	authToken     string
	mon           *monitor.Client
	fleetUpdater  FleetUpdater
	store         db.Store
	server        *http.Server
}

func NewHTTPServer(port int, downloadsDir, authToken string, mon *monitor.Client, fleetUpdater FleetUpdater, store db.Store) *HTTPServer {
	_ = os.MkdirAll(downloadsDir, 0755)

	h := &HTTPServer{
		addr:         fmt.Sprintf(":%d", port),
		downloadsDir: downloadsDir,
		authToken:    authToken,
		mon:          mon,
		fleetUpdater: fleetUpdater,
		store:        store,
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/downloads/scraper-micro", h.handleDownload)
	mux.HandleFunc("/downloads/scraper-micro.sha256", h.handleChecksum)
	mux.HandleFunc("/api/v1/fleet/trigger-update", h.handleTriggerUpdate)
	mux.HandleFunc("/api/v1/cards/preview", h.handleCardsPreview)
	mux.HandleFunc("/api/v1/cards/publish", h.handleCardsPublish)
	mux.HandleFunc("/health", h.handleHealth)

	corsHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, PATCH, DELETE, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization, X-Requested-With")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusOK)
			return
		}
		mux.ServeHTTP(w, r)
	})

	h.server = &http.Server{
		Addr:    h.addr,
		Handler: corsHandler,
	}

	return h
}

func (h *HTTPServer) Start() error {
	h.mon.Log(monitor.LogLevelInfo, fmt.Sprintf("HTTP Download & Fleet API listening on %s...", h.addr))
	if err := h.server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		return err
	}
	return nil
}

func (h *HTTPServer) Close() error {
	if h.server != nil {
		return h.server.Close()
	}
	return nil
}

// TriggerFleetUpdate activates OTA rollout for connected workers
func (h *HTTPServer) TriggerFleetUpdate(downloadURL string) {
	if h.fleetUpdater != nil {
		h.fleetUpdater.TriggerFleetUpdate(downloadURL)
	}
}

// IsFleetUpdatePending checks if an OTA update is active
func (h *HTTPServer) IsFleetUpdatePending() bool {
	if h.fleetUpdater != nil {
		return h.fleetUpdater.IsUpdatePending()
	}
	return false
}

func (h *HTTPServer) handleDownload(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
		return
	}

	// Look for scraper-micro or scraper-micro-linux-amd64 in downloads directory
	binaryPath := filepath.Join(h.downloadsDir, "scraper-micro")
	if _, err := os.Stat(binaryPath); os.IsNotExist(err) {
		altPath := filepath.Join(h.downloadsDir, "scraper-micro-linux-amd64")
		if _, err := os.Stat(altPath); err == nil {
			binaryPath = altPath
		} else {
			h.mon.Log(monitor.LogLevelWarn, fmt.Sprintf("Download requested but binary not found in %s", h.downloadsDir))
			http.Error(w, "Worker binary not found on server. Upload scraper-micro to downloads directory first.", http.StatusNotFound)
			return
		}
	}

	f, err := os.Open(binaryPath)
	if err != nil {
		http.Error(w, "Failed opening binary", http.StatusInternalServerError)
		return
	}
	defer f.Close()

	info, _ := f.Stat()

	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Disposition", "attachment; filename=\"scraper-micro\"")
	if info != nil {
		w.Header().Set("Content-Length", fmt.Sprintf("%d", info.Size()))
	}

	h.mon.Log(monitor.LogLevelInfo, fmt.Sprintf("Serving scraper-micro binary download to %s", r.RemoteAddr))
	_, _ = io.Copy(w, f)
}

func (h *HTTPServer) handleChecksum(w http.ResponseWriter, r *http.Request) {
	binaryPath := filepath.Join(h.downloadsDir, "scraper-micro")
	if _, err := os.Stat(binaryPath); os.IsNotExist(err) {
		binaryPath = filepath.Join(h.downloadsDir, "scraper-micro-linux-amd64")
	}

	f, err := os.Open(binaryPath)
	if err != nil {
		http.Error(w, "Binary not found", http.StatusNotFound)
		return
	}
	defer f.Close()

	hasher := sha256.New()
	if _, err := io.Copy(hasher, f); err != nil {
		http.Error(w, "Failed computing checksum", http.StatusInternalServerError)
		return
	}

	sum := hex.EncodeToString(hasher.Sum(nil))
	w.Header().Set("Content-Type", "text/plain")
	_, _ = fmt.Fprintln(w, sum)
}

func (h *HTTPServer) handleTriggerUpdate(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
		return
	}

	if h.authToken == "" {
		http.Error(w, "Server auth token not configured", http.StatusForbidden)
		return
	}
	auth := r.Header.Get("Authorization")
	if strings.TrimPrefix(auth, "Bearer ") != h.authToken {
		http.Error(w, "Unauthorized", http.StatusUnauthorized)
		return
	}

	type triggerReq struct {
		DownloadURL string `json:"download_url"`
	}
	var req triggerReq
	_ = json.NewDecoder(r.Body).Decode(&req)

	downloadURL := strings.TrimSpace(req.DownloadURL)
	if downloadURL == "" {
		host := r.Host
		if strings.HasPrefix(host, "localhost") || strings.HasPrefix(host, "127.0.0.1") {
			publicHost := strings.TrimSpace(os.Getenv("PUBLIC_HOST"))
			if publicHost == "" {
				http.Error(w, "download_url or PUBLIC_HOST is required when invoking from localhost", http.StatusBadRequest)
				return
			}
			host = publicHost
		}
		scheme := "http"
		if r.TLS != nil || r.Header.Get("X-Forwarded-Proto") == "https" || r.Header.Get("CF-Visitor") != "" {
			scheme = "https"
		}
		downloadURL = fmt.Sprintf("%s://%s/downloads/scraper-micro", scheme, host)
	}

	h.TriggerFleetUpdate(downloadURL)

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]interface{}{
		"success":      true,
		"download_url": downloadURL,
		"message":      "Fleet update activated. Idle workers will pull this binary as their next task upon completing in-flight work.",
	})
}

func (h *HTTPServer) handleHealth(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]string{"status": "ok"})
}

func (h *HTTPServer) handleCardsPreview(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
		return
	}

	if h.authToken == "" {
		http.Error(w, "Server auth token not configured", http.StatusForbidden)
		return
	}
	auth := r.Header.Get("Authorization")
	if strings.TrimPrefix(auth, "Bearer ") != h.authToken {
		http.Error(w, "Unauthorized", http.StatusUnauthorized)
		return
	}

	if h.store == nil {
		http.Error(w, "Database store not configured", http.StatusInternalServerError)
		return
	}

	ctx := r.Context()

	// 1. Purge stale cards older than 24h before preview
	_, _ = h.store.ExpireStaleUnpublishedCards(ctx, 24*time.Hour)

	// 2. Parse query parameters (defaults to 100 for daily desk coverage)
	limit := 100
	if lStr := r.URL.Query().Get("limit"); lStr != "" {
		if val, err := strconv.Atoi(lStr); err == nil && val > 0 {
			limit = val
		}
	}
	vertical := strings.TrimSpace(r.URL.Query().Get("vertical"))

	// 3. Fetch unpublished cards in SYNTHESIZED state
	cards, err := h.store.GetUnpublishedCards(ctx, limit)
	if err != nil {
		http.Error(w, fmt.Sprintf("Failed to fetch unpublished cards: %v", err), http.StatusInternalServerError)
		return
	}

	// 4. Optional vertical filtering
	if vertical != "" {
		var filtered []*db.IntelligenceCardRecord
		for _, c := range cards {
			if c.Vertical == vertical {
				filtered = append(filtered, c)
			}
		}
		cards = filtered
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]interface{}{
		"success": true,
		"count":   len(cards),
		"cards":   cards,
	})
}

type publishReq struct {
	RunID    string   `json:"run_id"`
	CardIDs  []string `json:"card_ids,omitempty"`
	Limit    int      `json:"limit,omitempty"`
	Vertical string   `json:"vertical,omitempty"`
}

func (h *HTTPServer) handleCardsPublish(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
		return
	}

	if h.authToken == "" {
		http.Error(w, "Server auth token not configured", http.StatusForbidden)
		return
	}
	auth := r.Header.Get("Authorization")
	if strings.TrimPrefix(auth, "Bearer ") != h.authToken {
		http.Error(w, "Unauthorized", http.StatusUnauthorized)
		return
	}

	if h.store == nil {
		http.Error(w, "Database store not configured", http.StatusInternalServerError)
		return
	}

	var req publishReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "Invalid JSON request body", http.StatusBadRequest)
		return
	}

	runID := strings.TrimSpace(req.RunID)
	if runID == "" {
		runID = fmt.Sprintf("run_%s", time.Now().UTC().Format("20060102_150405"))
	}

	ctx := r.Context()

	// 1. Purge stale cards older than 24h before publishing selection
	_, _ = h.store.ExpireStaleUnpublishedCards(ctx, 24*time.Hour)

	var targetIDs []string
	if len(req.CardIDs) > 0 {
		for _, id := range req.CardIDs {
			id = strings.TrimSpace(id)
			if id != "" {
				targetIDs = append(targetIDs, id)
			}
		}
	} else {
		limit := req.Limit
		if limit <= 0 {
			limit = 10
		}
		cards, err := h.store.GetUnpublishedCards(ctx, limit)
		if err != nil {
			http.Error(w, fmt.Sprintf("Failed to query eligible cards: %v", err), http.StatusInternalServerError)
			return
		}
		for _, c := range cards {
			if req.Vertical == "" || c.Vertical == req.Vertical {
				targetIDs = append(targetIDs, c.CardID)
			}
		}
	}

	if len(targetIDs) == 0 {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]interface{}{
			"success":         true,
			"run_id":          runID,
			"published_count": 0,
			"cards":           []*db.IntelligenceCardRecord{},
			"message":         "No eligible cards found to publish",
		})
		return
	}

	// 2. Mark cards atomically as PUBLISHED with run_id
	if err := h.store.MarkCardsPublished(ctx, targetIDs, runID); err != nil {
		http.Error(w, fmt.Sprintf("Failed to publish cards: %v", err), http.StatusInternalServerError)
		return
	}

	// 3. Retrieve published cards to return
	var publishedCards []*db.IntelligenceCardRecord
	now := time.Now().UTC()
	for _, id := range targetIDs {
		card, err := h.store.GetIntelligenceCard(ctx, id)
		if err == nil && card != nil {
			card.Status = "PUBLISHED"
			card.RunID = runID
			card.PublishedAt = &now
			publishedCards = append(publishedCards, card)
		}
	}

	if h.mon != nil {
		h.mon.Log(monitor.LogLevelInfo, fmt.Sprintf("Published %d Intelligence Cards under run_id %s", len(publishedCards), runID))
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]interface{}{
		"success":         true,
		"run_id":          runID,
		"published_count": len(publishedCards),
		"cards":           publishedCards,
	})
}
