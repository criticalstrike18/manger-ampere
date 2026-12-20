package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
)

type Config struct {
	NodeID                          string
	GRPCPort                        int
	HTTPPort                        int
	AuthToken                       string
	DatabaseURL                     string
	MonitorHubURL                   string
	SourcesJSONPath                 string
	DownloadsDir                    string
	RouteXURL                       string
	RouteXEnabled                   bool
	RouteXMinProfiles               int
	RouteXMaxProfiles               int
	RouteXMinDelaySec               int
	RouteXMaxDelaySec               int
	RouteXTimezone                  string
	AIRouterURL                     string
	AIRouterToken                   string
	JevEnabled                      bool
	JevBatchSize                    int
	JevIntervalSec                  int
	ClefFallbackEnabled             bool
	CloudflareClefURL               string
	CloudflareAPIToken              string
	CloudflareAccountID             string
	CloudflareClefModel             string
	EmbeddingEnabled                bool
	EmbeddingModel                  string
	EmbeddingDimensions             int
	EmbeddingBatchSize              int
	EmbeddingIntervalSec            int
	ClusteringEnabled               bool
	ClusteringIntervalSec           int
	ClusteringMaturationHours       int
	ClusteringHeatThreshold         float64
	ClusteringFallbackHeatThreshold float64
	ClusteringWindowHours           int
	ArcLinkerEnabled                bool
	ArcLinkerModel                  string
	ArcLinkerFallbackModel          string
	ArcLinkerAPIKeys                []string
	CompressionEnabled              bool
	CompressionModel                string
	CompressionFallbackModel        string
	CompressionIntervalSec          int
	CompressionBatchSize            int
	CompressionMinComments          int
	CompressionMaxComments          int
	EnrichmentEnabled               bool
	EnrichmentModel                 string
	EnrichmentFallbackModel         string
	EnrichmentHeatThreshold         float64
	EnrichmentInterestThreshold     float64
	TwitterServiceURL               string
	SynthesisEnabled                bool
	SynthesisTradeModel             string
	SynthesisTradeFallbackModel     string
	SynthesisExpertModel            string
	SynthesisExpertFallbackModel    string
	SynthesisModel                  string
	SynthesisFallbackModel          string
	SynthesisIntervalSec            int
	SynthesisBatchSize              int
	SynthesisCardExpirationHours    int
}

func Load() *Config {
	loadDotEnv(".env", "../.env")
	grpcPort := 50051
	if pStr := os.Getenv("AMPERE_GRPC_PORT"); pStr != "" {
		if p, err := strconv.Atoi(pStr); err == nil && p > 0 {
			grpcPort = p
		}
	}

	httpPort := 8081
	if pStr := os.Getenv("AMPERE_HTTP_PORT"); pStr != "" {
		if p, err := strconv.Atoi(pStr); err == nil && p > 0 {
			httpPort = p
		}
	}

	authToken := strings.TrimSpace(os.Getenv("AUTH_TOKEN"))

	dbURL := strings.TrimSpace(os.Getenv("DATABASE_URL"))

	monitorHub := os.Getenv("MONITOR_HUB_URL")
	if monitorHub == "" {
		monitorHub = "http://localhost:8080"
	}

	sourcesPath := os.Getenv("SOURCES_JSON_PATH")
	if sourcesPath == "" {
		if info, err := os.Stat("config/sources"); err == nil && info.IsDir() {
			sourcesPath = "config/sources"
		} else {
			sourcesPath = "config/sources.json"
		}
	}

	downloadsDir := os.Getenv("DOWNLOADS_DIR")
	if downloadsDir == "" {
		downloadsDir = "downloads"
	}

	nodeID := os.Getenv("NODE_ID")
	if nodeID == "" {
		nodeID = "ampere-master-01"
	}

	routeXURL := strings.TrimSpace(os.Getenv("ROUTEX_URL"))

	routeXEnabled := true
	if re := os.Getenv("ROUTEX_ENABLED"); re == "false" || re == "0" {
		routeXEnabled = false
	}

	routeXMinProfiles := 15
	if minP := os.Getenv("ROUTEX_MIN_PROFILES"); minP != "" {
		if val, err := strconv.Atoi(minP); err == nil && val > 0 {
			routeXMinProfiles = val
		}
	}

	routeXMaxProfiles := 25
	if maxP := os.Getenv("ROUTEX_MAX_PROFILES"); maxP != "" {
		if val, err := strconv.Atoi(maxP); err == nil && val > 0 {
			routeXMaxProfiles = val
		}
	} else if mps := os.Getenv("ROUTEX_MAX_PER_SESSION"); mps != "" {
		if val, err := strconv.Atoi(mps); err == nil && val > 0 {
			routeXMaxProfiles = val
		}
	}

	routeXMinDelay := 12
	if mnd := os.Getenv("ROUTEX_MIN_DELAY_SEC"); mnd != "" {
		if val, err := strconv.Atoi(mnd); err == nil && val > 0 {
			routeXMinDelay = val
		}
	}

	routeXMaxDelay := 20
	if mxd := os.Getenv("ROUTEX_MAX_DELAY_SEC"); mxd != "" {
		if val, err := strconv.Atoi(mxd); err == nil && val > 0 {
			routeXMaxDelay = val
		}
	}

	routeXTimezone := os.Getenv("ROUTEX_TIMEZONE")
	if routeXTimezone == "" {
		routeXTimezone = "America/New_York"
	}

	aiRouterURL := strings.TrimSpace(os.Getenv("AIROUTER_URL"))

	aiRouterToken := strings.TrimSpace(os.Getenv("AIROUTER_TOKEN"))

	jevEnabled := true
	if je := os.Getenv("JEV_ENABLED"); je == "false" || je == "0" {
		jevEnabled = false
	}

	jevBatchSize := 10
	if jbs := os.Getenv("JEV_BATCH_SIZE"); jbs != "" {
		if val, err := strconv.Atoi(jbs); err == nil && val > 0 {
			jevBatchSize = val
		}
	}

	jevIntervalSec := 30
	if jis := os.Getenv("JEV_INTERVAL_SEC"); jis != "" {
		if val, err := strconv.Atoi(jis); err == nil && val > 0 {
			jevIntervalSec = val
		}
	}

	clefFallbackEnabled := true
	if cfe := os.Getenv("CLEF_FALLBACK_ENABLED"); cfe == "false" || cfe == "0" {
		clefFallbackEnabled = false
	}

	cloudflareAccountID := strings.TrimSpace(os.Getenv("CLOUDFLARE_ACCOUNT_ID"))

	cloudflareAPIToken := strings.TrimSpace(os.Getenv("CLOUDFLARE_API_TOKEN"))

	cloudflareClefModel := os.Getenv("CLOUDFLARE_CLEF_MODEL")
	if cloudflareClefModel == "" {
		cloudflareClefModel = "clef"
	}

	cloudflareClefURL := strings.TrimSpace(os.Getenv("CLOUDFLARE_CLEF_URL"))
	if cloudflareClefURL == "" && cloudflareAccountID != "" {
		cloudflareClefURL = fmt.Sprintf("https://api.cloudflare.com/client/v4/accounts/%s/ai/run/@cf/cloudflare/%s", cloudflareAccountID, cloudflareClefModel)
	}

	embeddingEnabled := true
	if ee := os.Getenv("EMBEDDING_ENABLED"); ee == "false" || ee == "0" {
		embeddingEnabled = false
	}

	embeddingModel := os.Getenv("EMBEDDING_MODEL")
	if embeddingModel == "" {
		embeddingModel = "text-embedding-3-large"
	}

	embeddingDimensions := 3072
	if ed := os.Getenv("EMBEDDING_DIMENSIONS"); ed != "" {
		if val, err := strconv.Atoi(ed); err == nil && val > 0 {
			embeddingDimensions = val
		}
	}

	embeddingBatchSize := 20
	if ebs := os.Getenv("EMBEDDING_BATCH_SIZE"); ebs != "" {
		if val, err := strconv.Atoi(ebs); err == nil && val > 0 {
			embeddingBatchSize = val
		}
	}

	embeddingIntervalSec := 30
	if eis := os.Getenv("EMBEDDING_INTERVAL_SEC"); eis != "" {
		if val, err := strconv.Atoi(eis); err == nil && val > 0 {
			embeddingIntervalSec = val
		}
	}

	clusteringEnabled := true
	if ce := os.Getenv("CLUSTERING_ENABLED"); ce == "false" || ce == "0" {
		clusteringEnabled = false
	}

	clusteringIntervalSec := 60
	if cis := os.Getenv("CLUSTERING_INTERVAL_SEC"); cis != "" {
		if val, err := strconv.Atoi(cis); err == nil && val > 0 {
			clusteringIntervalSec = val
		}
	}

	clusteringMaturationHours := 4
	if cmh := os.Getenv("CLUSTERING_MATURATION_HOURS"); cmh != "" {
		if val, err := strconv.Atoi(cmh); err == nil && val > 0 {
			clusteringMaturationHours = val
		}
	}

	clusteringHeatThreshold := 70.0
	if cht := os.Getenv("CLUSTERING_HEAT_THRESHOLD"); cht != "" {
		if val, err := strconv.ParseFloat(cht, 64); err == nil && val > 0 {
			clusteringHeatThreshold = val
		}
	}

	clusteringFallbackHeatThreshold := 60.0
	if cfht := os.Getenv("CLUSTERING_FALLBACK_HEAT_THRESHOLD"); cfht != "" {
		if val, err := strconv.ParseFloat(cfht, 64); err == nil && val > 0 {
			clusteringFallbackHeatThreshold = val
		}
	}

	clusteringWindowHours := 24
	if cwh := os.Getenv("CLUSTERING_WINDOW_HOURS"); cwh != "" {
		if val, err := strconv.Atoi(cwh); err == nil && val > 0 {
			clusteringWindowHours = val
		}
	}

	arcLinkerEnabled := true
	if ale := os.Getenv("ARC_LINKER_ENABLED"); ale == "false" || ale == "0" {
		arcLinkerEnabled = false
	}

	arcLinkerModel := os.Getenv("ARC_LINKER_MODEL")
	if arcLinkerModel == "" {
		arcLinkerModel = "gemini-4-hydrogen"
	}

	arcLinkerFallbackModel := os.Getenv("ARC_LINKER_FALLBACK_MODEL")
	if arcLinkerFallbackModel == "" {
		arcLinkerFallbackModel = "gemini-2.5-flash"
	}

	var arcLinkerKeys []string
	if rawKeys := os.Getenv("GEMINI_API_KEYS"); rawKeys != "" {
		for _, k := range strings.Split(rawKeys, ",") {
			if t := strings.TrimSpace(k); t != "" {
				arcLinkerKeys = append(arcLinkerKeys, t)
			}
		}
	}

	compressionEnabled := true
	if ce := os.Getenv("COMPRESSION_ENABLED"); ce == "false" || ce == "0" {
		compressionEnabled = false
	}

	compressionModel := os.Getenv("COMPRESSION_MODEL")
	if compressionModel == "" {
		compressionModel = "gemini-4-hydrogen-medium"
	}

	compressionFallbackModel := os.Getenv("COMPRESSION_FALLBACK_MODEL")
	if compressionFallbackModel == "" {
		compressionFallbackModel = "gemini-4-hydrogen-low"
	}

	compressionIntervalSec := 60
	if cis := os.Getenv("COMPRESSION_INTERVAL_SEC"); cis != "" {
		if val, err := strconv.Atoi(cis); err == nil && val > 0 {
			compressionIntervalSec = val
		}
	}

	compressionBatchSize := 5
	if cbs := os.Getenv("COMPRESSION_BATCH_SIZE"); cbs != "" {
		if val, err := strconv.Atoi(cbs); err == nil && val > 0 {
			compressionBatchSize = val
		}
	}

	compressionMinComments := 10
	if cmc := os.Getenv("COMPRESSION_MIN_COMMENTS"); cmc != "" {
		if val, err := strconv.Atoi(cmc); err == nil && val > 0 {
			compressionMinComments = val
		}
	}

	compressionMaxComments := 40
	if cmc := os.Getenv("COMPRESSION_MAX_COMMENTS"); cmc != "" {
		if val, err := strconv.Atoi(cmc); err == nil && val > 0 {
			compressionMaxComments = val
		}
	}

	enrichmentEnabled := true
	if ee := os.Getenv("ENRICHMENT_ENABLED"); ee == "false" || ee == "0" {
		enrichmentEnabled = false
	}

	enrichmentModel := os.Getenv("ENRICHMENT_MODEL")
	if enrichmentModel == "" {
		enrichmentModel = "gemini-4-hydrogen-medium"
	}

	enrichmentFallbackModel := os.Getenv("ENRICHMENT_FALLBACK_MODEL")
	if enrichmentFallbackModel == "" {
		enrichmentFallbackModel = "gemini-4-hydrogen-low"
	}

	enrichmentHeatThreshold := 80.0
	if eht := os.Getenv("ENRICHMENT_HEAT_THRESHOLD"); eht != "" {
		if val, err := strconv.ParseFloat(eht, 64); err == nil && val > 0 {
			enrichmentHeatThreshold = val
		}
	}

	enrichmentInterestThreshold := 75.0
	if eit := os.Getenv("ENRICHMENT_INTEREST_THRESHOLD"); eit != "" {
		if val, err := strconv.ParseFloat(eit, 64); err == nil && val > 0 {
			enrichmentInterestThreshold = val
		}
	}

	twitterServiceURL := strings.TrimSpace(os.Getenv("TWITTER_SERVICE_URL"))

	synthesisEnabled := true
	if se := os.Getenv("SYNTHESIS_ENABLED"); se == "false" || se == "0" {
		synthesisEnabled = false
	}

	synthesisTradeModel := os.Getenv("SYNTHESIS_TRADE_MODEL")
	if synthesisTradeModel == "" {
		synthesisTradeModel = "gemini-4-hydrogen-medium"
	}

	synthesisTradeFallbackModel := os.Getenv("SYNTHESIS_TRADE_FALLBACK_MODEL")
	if synthesisTradeFallbackModel == "" {
		synthesisTradeFallbackModel = "gemini-4-hydrogen-low"
	}

	synthesisExpertModel := os.Getenv("SYNTHESIS_EXPERT_MODEL")
	if synthesisExpertModel == "" {
		synthesisExpertModel = "gemini-4-hydrogen-medium"
	}

	synthesisExpertFallbackModel := os.Getenv("SYNTHESIS_EXPERT_FALLBACK_MODEL")
	if synthesisExpertFallbackModel == "" {
		synthesisExpertFallbackModel = "gemini-4-hydrogen-low"
	}

	synthesisModel := os.Getenv("SYNTHESIS_MODEL")
	if synthesisModel == "" {
		synthesisModel = "gemini-4-hydrogen-medium"
	}

	synthesisFallbackModel := os.Getenv("SYNTHESIS_FALLBACK_MODEL")
	if synthesisFallbackModel == "" {
		synthesisFallbackModel = "gemini-4-hydrogen-low"
	}

	synthesisIntervalSec := 60
	if sis := os.Getenv("SYNTHESIS_INTERVAL_SEC"); sis != "" {
		if val, err := strconv.Atoi(sis); err == nil && val > 0 {
			synthesisIntervalSec = val
		}
	}

	synthesisBatchSize := 5
	if sbs := os.Getenv("SYNTHESIS_BATCH_SIZE"); sbs != "" {
		if val, err := strconv.Atoi(sbs); err == nil && val > 0 {
			synthesisBatchSize = val
		}
	}

	synthesisCardExpirationHours := 24
	if sceh := os.Getenv("SYNTHESIS_CARD_EXPIRATION_HOURS"); sceh != "" {
		if val, err := strconv.Atoi(sceh); err == nil && val > 0 {
			synthesisCardExpirationHours = val
		}
	}

	return &Config{
		NodeID:                          nodeID,
		GRPCPort:                        grpcPort,
		HTTPPort:                        httpPort,
		AuthToken:                       authToken,
		DatabaseURL:                     dbURL,
		MonitorHubURL:                   monitorHub,
		SourcesJSONPath:                 sourcesPath,
		DownloadsDir:                    downloadsDir,
		RouteXURL:                       routeXURL,
		RouteXEnabled:                   routeXEnabled,
		RouteXMinProfiles:               routeXMinProfiles,
		RouteXMaxProfiles:               routeXMaxProfiles,
		RouteXMinDelaySec:               routeXMinDelay,
		RouteXMaxDelaySec:               routeXMaxDelay,
		RouteXTimezone:                  routeXTimezone,
		AIRouterURL:                     aiRouterURL,
		AIRouterToken:                   aiRouterToken,
		JevEnabled:                      jevEnabled,
		JevBatchSize:                    jevBatchSize,
		JevIntervalSec:                  jevIntervalSec,
		ClefFallbackEnabled:             clefFallbackEnabled,
		CloudflareClefURL:               cloudflareClefURL,
		CloudflareAPIToken:              cloudflareAPIToken,
		CloudflareAccountID:             cloudflareAccountID,
		CloudflareClefModel:             cloudflareClefModel,
		EmbeddingEnabled:                embeddingEnabled,
		EmbeddingModel:                  embeddingModel,
		EmbeddingDimensions:             embeddingDimensions,
		EmbeddingBatchSize:              embeddingBatchSize,
		EmbeddingIntervalSec:            embeddingIntervalSec,
		ClusteringEnabled:               clusteringEnabled,
		ClusteringIntervalSec:           clusteringIntervalSec,
		ClusteringMaturationHours:       clusteringMaturationHours,
		ClusteringHeatThreshold:         clusteringHeatThreshold,
		ClusteringFallbackHeatThreshold: clusteringFallbackHeatThreshold,
		ClusteringWindowHours:           clusteringWindowHours,
		ArcLinkerEnabled:                arcLinkerEnabled,
		ArcLinkerModel:                  arcLinkerModel,
		ArcLinkerFallbackModel:          arcLinkerFallbackModel,
		ArcLinkerAPIKeys:                arcLinkerKeys,
		CompressionEnabled:              compressionEnabled,
		CompressionModel:                compressionModel,
		CompressionFallbackModel:        compressionFallbackModel,
		CompressionIntervalSec:          compressionIntervalSec,
		CompressionBatchSize:            compressionBatchSize,
		CompressionMinComments:          compressionMinComments,
		CompressionMaxComments:          compressionMaxComments,
		EnrichmentEnabled:               enrichmentEnabled,
		EnrichmentModel:                 enrichmentModel,
		EnrichmentFallbackModel:         enrichmentFallbackModel,
		EnrichmentHeatThreshold:         enrichmentHeatThreshold,
		EnrichmentInterestThreshold:     enrichmentInterestThreshold,
		TwitterServiceURL:               twitterServiceURL,
		SynthesisEnabled:                synthesisEnabled,
		SynthesisTradeModel:             synthesisTradeModel,
		SynthesisTradeFallbackModel:     synthesisTradeFallbackModel,
		SynthesisExpertModel:            synthesisExpertModel,
		SynthesisExpertFallbackModel:    synthesisExpertFallbackModel,
		SynthesisModel:                  synthesisModel,
		SynthesisFallbackModel:          synthesisFallbackModel,
		SynthesisIntervalSec:            synthesisIntervalSec,
		SynthesisBatchSize:              synthesisBatchSize,
		SynthesisCardExpirationHours:    synthesisCardExpirationHours,
	}
}
