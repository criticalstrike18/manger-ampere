package main

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/keepalive"

	"manger-ampere/config"
	"manger-ampere/internal/clustering"
	"manger-ampere/internal/compressor"
	"manger-ampere/internal/db"
	"manger-ampere/internal/dispatcher"
	"manger-ampere/internal/embedding"
	"manger-ampere/internal/enrichment"
	"manger-ampere/internal/jev"
	"manger-ampere/internal/monitor"
	"manger-ampere/internal/registry"
	"manger-ampere/internal/routex"
	"manger-ampere/internal/scheduler"
	"manger-ampere/internal/server"
	"manger-ampere/internal/synthesis"
	scraperpb "manger-ampere/proto/scraperpb"
)

func main() {
	cfg := config.Load()
	if cfg.AuthToken == "" {
		fmt.Println("FATAL: AUTH_TOKEN environment variable is required")
		os.Exit(1)
	}
	if cfg.DatabaseURL == "" {
		fmt.Println("FATAL: DATABASE_URL environment variable is required")
		os.Exit(1)
	}

	fmt.Printf("====================================================\n")
	fmt.Printf("  Evinous Manager-Ampere Master Service\n")
	fmt.Printf("  Node ID:          %s (2 OCPU ARM / 12GB RAM)\n", cfg.NodeID)
	fmt.Printf("  gRPC Listen:      :%d\n", cfg.GRPCPort)
	fmt.Printf("  Database Target:  [configured]\n")
	fmt.Printf("  Sources Config:   %s\n", cfg.SourcesJSONPath)
	fmt.Printf("  Monitor Hub:      %s\n", cfg.MonitorHubURL)
	fmt.Printf("  Route-X Enabled:  %t (Target: %s | Profiles/session: %d-%d)\n",
		cfg.RouteXEnabled, cfg.RouteXURL, cfg.RouteXMinProfiles, cfg.RouteXMaxProfiles)
	fmt.Printf("  Jev System One:   %t (Target: %s | Interval: %ds | Batch: %d | Fallback: %t [%s])\n",
		cfg.JevEnabled, cfg.AIRouterURL, cfg.JevIntervalSec, cfg.JevBatchSize, cfg.ClefFallbackEnabled, cfg.CloudflareClefModel)
	fmt.Printf("  Dense Vectorizer: %t (Model: %s | Dims: %d | Batch: %d | Interval: %ds)\n",
		cfg.EmbeddingEnabled, cfg.EmbeddingModel, cfg.EmbeddingDimensions, cfg.EmbeddingBatchSize, cfg.EmbeddingIntervalSec)
	fmt.Printf("  Radial Clust'ring:%t (Interval: %ds | Maturation: %dh | HeatCutoff: %.1f%% [Fallback: %.1f%%])\n",
		cfg.ClusteringEnabled, cfg.ClusteringIntervalSec, cfg.ClusteringMaturationHours, cfg.ClusteringHeatThreshold, cfg.ClusteringFallbackHeatThreshold)
	fmt.Printf("  Arc Linker Judge: %t (Primary: %s | Fallback: %s)\n",
		cfg.ArcLinkerEnabled, cfg.ArcLinkerModel, cfg.ArcLinkerFallbackModel)
	fmt.Printf("  Context Compress: %t (Model: %s [Fallback: %s] | Interval: %ds | MinComments: %d | Batch: %d)\n",
		cfg.CompressionEnabled, cfg.CompressionModel, cfg.CompressionFallbackModel, cfg.CompressionIntervalSec, cfg.CompressionMinComments, cfg.CompressionBatchSize)
	fmt.Printf("  Synthesis Daemon: %t (Model: %s [Fallback: %s] | Interval: %ds | Batch: %d)\n",
		cfg.SynthesisEnabled, cfg.SynthesisModel, cfg.SynthesisFallbackModel, cfg.SynthesisIntervalSec, cfg.SynthesisBatchSize)
	fmt.Printf("====================================================\n")

	// 1. Initialize self-contained monitoring client
	mon, err := monitor.New(monitor.Config{
		NodeID:            cfg.NodeID,
		HubURL:            cfg.MonitorHubURL,
		AuthToken:         cfg.AuthToken,
		HeartbeatInterval: 5 * time.Second,
	})
	if err != nil {
		fmt.Printf("FATAL: Failed to init monitor: %v\n", err)
		os.Exit(1)
	}
	mon.Start()
	defer mon.Stop()

	// 2. Initialize Database Store (PostgreSQL with MemoryStore fallback for dev/testing)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var store db.Store
	pgStore, err := db.NewPostgresStore(ctx, cfg.DatabaseURL)
	if err != nil {
		mon.Log(monitor.LogLevelWarn, fmt.Sprintf("PostgreSQL connection unavailable (%v). Operating with MemoryStore for dev/testing.", err))
		store = db.NewMemoryStore()
	} else {
		mon.Log(monitor.LogLevelInfo, "Connected to PostgreSQL + pgvector successfully.")
		store = pgStore
	}
	defer store.Close()

	// Attach 55-second analytical catalog fetcher
	mon.SetColdCatalogFetcher(func() (monitor.ColdCatalogData, error) {
		fetchCtx, fetchCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer fetchCancel()
		byPlat, sizes, twAccs, err := store.GetColdCatalogStats(fetchCtx)
		if err != nil {
			return monitor.ColdCatalogData{}, err
		}
		intel, _ := store.GetIntelligenceStats(fetchCtx)
		return monitor.ColdCatalogData{
			ArticlesByPlatform:   byPlat,
			DatabaseTableSizesMB: sizes,
			TwitterAccounts:      twAccs,
			Intelligence:         intel,
		}, nil
	})

	// Periodic Cluster & Synthesis Telemetry collector
	go func() {
		ticker := time.NewTicker(10 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				cCtx, cCancel := context.WithTimeout(ctx, 4*time.Second)
				ct, err := store.GetClusterTelemetry(cCtx)
				cCancel()
				if err == nil && ct != nil {
					mon.UpdateClusterTelemetry(*ct)
				}
			}
		}
	}()

	// 3. Startup Queue Reconciliation: Un-orphan any in-flight tasks from previous deployment
	if err := store.ReconcileStartupQueue(ctx); err != nil {
		mon.Log(monitor.LogLevelWarn, fmt.Sprintf("Queue startup reconciliation warning: %v", err))
	} else {
		mon.Log(monitor.LogLevelInfo, "Reconciled startup queue. Reset in-flight leased tasks to READY.")
	}

	// 4. Initialize Live Worker Registry
	reg := registry.New()

	// 5. Initialize Scheduler (with sources.json guard rail and hot-reload)
	sched := scheduler.New(cfg.SourcesJSONPath, store, mon)
	if err := sched.Start(ctx); err != nil {
		mon.Log(monitor.LogLevelError, fmt.Sprintf("Scheduler startup halted: %v", err))
	}
	defer sched.Stop()

	// 6. Initialize Task Dispatcher (Push engine to idle workers)
	disp := dispatcher.New(store, reg, mon, cfg.RouteXEnabled)
	disp.Start(ctx)
	defer disp.Stop()

	// 6b. Initialize Route-X Human Governor & Dedicated Scraper Worker
	if cfg.RouteXEnabled {
		gov := routex.NewGovernor(routex.GovernorConfig{
			Timezone:              cfg.RouteXTimezone,
			MinProfilesPerSession: cfg.RouteXMinProfiles,
			MaxProfilesPerSession: cfg.RouteXMaxProfiles,
			MinDelay:              time.Duration(cfg.RouteXMinDelaySec) * time.Second,
			MaxDelay:              time.Duration(cfg.RouteXMaxDelaySec) * time.Second,
		})
		routexWorker := routex.NewWorker(gov, cfg.RouteXURL, store, mon)
		routexWorker.Start(ctx)
		defer routexWorker.Stop()
	}

	// 6c. Initialize TypeSafe Jev System One Evaluator (Phase 4 Filter)
	if cfg.JevEnabled {
		jevSvc := jev.NewService(jev.Config{
			BaseURL:             cfg.AIRouterURL,
			Token:               cfg.AIRouterToken,
			BatchSize:           cfg.JevBatchSize,
			IntervalSec:         cfg.JevIntervalSec,
			Concurrency:         5,
			CloudflareClefURL:   cfg.CloudflareClefURL,
			CloudflareToken:     cfg.CloudflareAPIToken,
			CloudflareAccountID: cfg.CloudflareAccountID,
			CloudflareModel:     cfg.CloudflareClefModel,
			FallbackEnabled:     cfg.ClefFallbackEnabled,
		}, store, mon)
		jevSvc.Start(ctx)
		defer jevSvc.Stop()
	}

	// 6d. Initialize Dense Semantic Vectorizer (Phase 5 Embeddings)
	if cfg.EmbeddingEnabled {
		embSvc := embedding.NewService(embedding.Config{
			BaseURL:     cfg.AIRouterURL,
			Token:       cfg.AIRouterToken,
			Model:       cfg.EmbeddingModel,
			Dimensions:  cfg.EmbeddingDimensions,
			BatchSize:   cfg.EmbeddingBatchSize,
			IntervalSec: cfg.EmbeddingIntervalSec,
		}, store, mon)
		embSvc.Start(ctx)
		defer embSvc.Stop()
	}

	// 6e. Initialize Seeded Radial Anchor Clustering & Staging (Phase 6 & 7)
	if cfg.ClusteringEnabled {
		clusterCfg := clustering.DefaultConfig()
		clusterCfg.MaturationHours = cfg.ClusteringMaturationHours
		clusterCfg.DefaultHeatThreshold = cfg.ClusteringHeatThreshold
		clusterCfg.FallbackHeatThreshold = cfg.ClusteringFallbackHeatThreshold
		clusterCfg.WindowHours = cfg.ClusteringWindowHours
		clusteringSvc := clustering.NewService(store, clusterCfg, slog.Default(), mon)

		// Wire up Stage 2 AI Arc Linker Judge via AIRouter Gateway (zero creds on server)
		if cfg.ArcLinkerEnabled {
			var linker clustering.ArcLinker
			if cfg.AIRouterURL != "" && cfg.AIRouterToken != "" {
				linker = clustering.NewAIRouterArcLinker(
					cfg.AIRouterURL,
					cfg.AIRouterToken,
					cfg.ArcLinkerModel,
					cfg.ArcLinkerFallbackModel,
					slog.Default(),
				)
				clusteringSvc.SetLinker(linker)
				mon.Log(monitor.LogLevelInfo, fmt.Sprintf("AI Arc Linker Judge initialized via AIRouter (Target: %s | Primary: %s | Fallback: %s)",
					cfg.AIRouterURL, cfg.ArcLinkerModel, cfg.ArcLinkerFallbackModel))
			} else {
				// Local / offline fallback with direct keys
				keys := cfg.ArcLinkerAPIKeys
				if len(keys) == 0 {
					keys = clustering.LoadGeminiAPIKeys()
				}
				if len(keys) > 0 {
					linker = clustering.NewGeminiArcLinker(keys, cfg.ArcLinkerModel, cfg.ArcLinkerFallbackModel, slog.Default())
					clusteringSvc.SetLinker(linker)
					mon.Log(monitor.LogLevelInfo, fmt.Sprintf("AI Arc Linker Judge initialized via direct key pool (%d keys | Primary: %s | Fallback: %s)",
						len(keys), cfg.ArcLinkerModel, cfg.ArcLinkerFallbackModel))
				} else {
					mon.Log(monitor.LogLevelWarn, "AI Arc Linker enabled but no AIRouter credentials or Gemini keys found; running heuristic-only Stage 1 linking")
				}
			}
		}

		// Wire up Active Search Enrichment for qualified candidate clusters (Heat >= 80% & Interest >= 75%)
		if cfg.EnrichmentEnabled {
			enricher := enrichment.NewEnricher(store, mon, slog.Default(), enrichment.Config{
				BaseURL:           cfg.AIRouterURL,
				Token:             cfg.AIRouterToken,
				Model:             cfg.EnrichmentModel,
				FallbackModel:     cfg.EnrichmentFallbackModel,
				HeatThreshold:     cfg.EnrichmentHeatThreshold,
				InterestThreshold: cfg.EnrichmentInterestThreshold,
				TwitterServiceURL: cfg.TwitterServiceURL,
			})
			clusteringSvc.SetEnricher(enricher)
		}

		clusteringSvc.Start(ctx, time.Duration(cfg.ClusteringIntervalSec)*time.Second)
	}

	// 6f. Initialize Candidate Hydration & Context Compression (Step 1)
	if cfg.CompressionEnabled {
		compClient := compressor.NewClient(cfg.AIRouterURL, cfg.AIRouterToken, cfg.CompressionModel, cfg.CompressionFallbackModel)
		compCfg := compressor.DefaultConfig()
		compCfg.Enabled = cfg.CompressionEnabled
		compCfg.BaseURL = cfg.AIRouterURL
		compCfg.Token = cfg.AIRouterToken
		compCfg.Model = cfg.CompressionModel
		compCfg.FallbackModel = cfg.CompressionFallbackModel
		compCfg.IntervalSec = cfg.CompressionIntervalSec
		compCfg.BatchSize = cfg.CompressionBatchSize
		compCfg.MinCommentsToCompress = cfg.CompressionMinComments
		compCfg.MaxInputComments = cfg.CompressionMaxComments

		compSvc := compressor.NewService(store, compClient, compCfg, mon, slog.Default())
		compSvc.Start(ctx)
	}

	// 6g. Initialize Autonomous Intelligence Card Synthesis Daemon (Steps 3-5)
	if cfg.SynthesisEnabled {
		synthClient := synthesis.NewClient(synthesis.Config{
			BaseURL:                cfg.AIRouterURL,
			Token:                  cfg.AIRouterToken,
			TradeModel:             cfg.SynthesisTradeModel,
			TradeFallbackModel:     cfg.SynthesisTradeFallbackModel,
			ExpertModel:            cfg.SynthesisExpertModel,
			ExpertFallbackModel:    cfg.SynthesisExpertFallbackModel,
			SynthesisModel:         cfg.SynthesisModel,
			SynthesisFallbackModel: cfg.SynthesisFallbackModel,
			IntervalSec:            cfg.SynthesisIntervalSec,
			BatchSize:              cfg.SynthesisBatchSize,
			CardExpirationHours:    cfg.SynthesisCardExpirationHours,
		})
		synthSvc := synthesis.NewService(store, synthClient, synthesis.Config{
			BaseURL:                cfg.AIRouterURL,
			Token:                  cfg.AIRouterToken,
			TradeModel:             cfg.SynthesisTradeModel,
			TradeFallbackModel:     cfg.SynthesisTradeFallbackModel,
			ExpertModel:            cfg.SynthesisExpertModel,
			ExpertFallbackModel:    cfg.SynthesisExpertFallbackModel,
			SynthesisModel:         cfg.SynthesisModel,
			SynthesisFallbackModel: cfg.SynthesisFallbackModel,
			IntervalSec:            cfg.SynthesisIntervalSec,
			BatchSize:              cfg.SynthesisBatchSize,
			CardExpirationHours:    cfg.SynthesisCardExpirationHours,
		}, mon, slog.Default())
		synthSvc.Start(ctx)
	}

	// 7. Start gRPC Server with HTTP/2 keepalive parameters
	lis, err := net.Listen("tcp", fmt.Sprintf(":%d", cfg.GRPCPort))
	if err != nil {
		mon.Log(monitor.LogLevelError, fmt.Sprintf("Failed to bind gRPC port %d: %v", cfg.GRPCPort, err))
		os.Exit(1)
	}

	grpcServer := grpc.NewServer(
		grpc.KeepaliveParams(keepalive.ServerParameters{
			Time:    15 * time.Second, // Send keepalive ping every 15s
			Timeout: 5 * time.Second,  // Wait 5s for ping ack
		}),
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{
			MinTime:             5 * time.Second,
			PermitWithoutStream: true,
		}),
	)

	srv := server.New(cfg.AuthToken, store, reg, mon)
	scraperpb.RegisterScraperServiceServer(grpcServer, srv)

	go func() {
		mon.Log(monitor.LogLevelInfo, fmt.Sprintf("gRPC ScraperService listening on port %d...", cfg.GRPCPort))
		if err := grpcServer.Serve(lis); err != nil {
			mon.Log(monitor.LogLevelError, fmt.Sprintf("gRPC server error: %v", err))
		}
	}()

	// 7b. Start HTTP Server for binary distribution and fleet trigger API
	httpServer := server.NewHTTPServer(cfg.HTTPPort, cfg.DownloadsDir, cfg.AuthToken, mon, disp, store)
	go func() {
		if err := httpServer.Start(); err != nil {
			mon.Log(monitor.LogLevelError, fmt.Sprintf("HTTP server error: %v", err))
		}
	}()
	defer httpServer.Close()

	// 8. Graceful Shutdown Handler
	stopSig := make(chan os.Signal, 1)
	signal.Notify(stopSig, os.Interrupt, syscall.SIGTERM)

	<-stopSig
	mon.Log(monitor.LogLevelInfo, "Shutdown signal received. Performing graceful termination...")

	stopped := make(chan struct{})
	go func() {
		grpcServer.GracefulStop()
		close(stopped)
	}()

	select {
	case <-stopped:
	case <-time.After(3 * time.Second):
		grpcServer.Stop()
	}

	time.Sleep(200 * time.Millisecond)
	fmt.Println("Manager-Ampere stopped cleanly.")
	os.Exit(0)
}
