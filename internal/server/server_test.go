package server

import (
	"context"
	"net"
	"strings"
	"testing"
	"time"

	"manger-ampere/internal/db"
	"manger-ampere/internal/monitor"
	"manger-ampere/internal/registry"
	"manger-ampere/proto/scraperpb"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
)

func TestServerStreamPipelineIntegration(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	store := db.NewMemoryStore()
	reg := registry.New()
	mon, _ := monitor.New(monitor.Config{NodeID: "test-ampere"})

	authToken := "test-secret-token"
	srv := New(authToken, store, reg, mon)

	// 1. Start gRPC server on random available port
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Failed to listen: %v", err)
	}
	defer lis.Close()

	grpcServer := grpc.NewServer()
	scraperpb.RegisterScraperServiceServer(grpcServer, srv)
	go func() {
		_ = grpcServer.Serve(lis)
	}()
	defer grpcServer.Stop()

	// 2. Dial from worker client side
	conn, err := grpc.DialContext(ctx, lis.Addr().String(),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithBlock(),
	)
	if err != nil {
		t.Fatalf("Failed to dial server: %v", err)
	}
	defer conn.Close()

	client := scraperpb.NewScraperServiceClient(conn)

	// Inject Bearer token
	md := metadata.Pairs("authorization", "Bearer "+authToken, "x-node-id", "micro-test-01")
	streamCtx := metadata.NewOutgoingContext(ctx, md)

	stream, err := client.StreamPipeline(streamCtx)
	if err != nil {
		t.Fatalf("Failed to open stream: %v", err)
	}

	// 3. Send Handshake
	handshake := &scraperpb.TaskResult{
		TaskId:     "handshake_init",
		NodeId:     "micro-test-01",
		StatusCode: 200,
	}
	if err := stream.Send(handshake); err != nil {
		t.Fatalf("Failed sending handshake: %v", err)
	}

	// Give server 50ms to register
	time.Sleep(50 * time.Millisecond)

	// Verify worker registered in registry
	total, active, idle := reg.Count()
	if total != 1 || idle != 1 || active != 0 {
		t.Fatalf("Expected 1 total, 1 idle worker, got total=%d, idle=%d, active=%d", total, idle, active)
	}

	// 4. Create a test queue task in store
	taskID := uuid.New()
	initialTask := &db.QueueTask{
		ID:          taskID,
		SourceID:    1,
		SourceCode:  "twitter_x",
		Vertical:    "ai",
		Target:      "sama",
		Priority:    10,
		RateDelayMs: 1500,
		Status:      "READY",
		CreatedAt:   time.Now().UTC(),
	}
	store.RequeueUnfinished(ctx, initialTask, []string{"dummy"})

	// 5. Worker streams back a TaskResult
	producedResult := &scraperpb.TaskResult{
		TaskId:     taskID.String(),
		NodeId:     "micro-test-01",
		SourceCode: "twitter_x",
		Target:     "sama",
		StatusCode: 200,
		Items: []*scraperpb.Article{
			{
				Id:              "tweet_9999",
				Title:           "@sama on X",
				Url:             "https://x.com/sama/status/9999",
				Author:          "sama",
				Content:         "We have released the latest frontier model weights and safety evaluation report across reasoning benchmarks.",
				Score:           500,
				RetweetsCount:   50,
				CommentsCount:   20,
				PublishedAtUnix: time.Now().Unix(),
				ExtractedAtUnix: time.Now().Unix(),
			},
		},
	}

	if err := stream.Send(producedResult); err != nil {
		t.Fatalf("Failed sending TaskResult: %v", err)
	}

	// Give server 50ms to process result
	time.Sleep(80 * time.Millisecond)

	// Verify article was stored in DB
	stats, _ := store.GetStats(ctx)
	if stats.RawDataRows != 1 {
		t.Fatalf("Expected 1 article ingested, got %d", stats.RawDataRows)
	}

	// Verify worker returned to idle state
	_, _, idleAfter := reg.Count()
	if idleAfter != 1 {
		t.Fatalf("Expected worker to be marked idle after finishing task, got idle=%d", idleAfter)
	}
}

func TestServerDeduplicationAndCanonicalization(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	store := db.NewMemoryStore()
	reg := registry.New()
	mon, _ := monitor.New(monitor.Config{NodeID: "test-ampere-dedup"})

	authToken := "test-secret-token"
	srv := New(authToken, store, reg, mon)

	taskUUID := uuid.New()

	// 1. Task result with 2 items linking to the same article with different UTM parameters
	// plus verbatim content duplicate
	result := &scraperpb.TaskResult{
		TaskId:     taskUUID.String(),
		NodeId:     "worker-test",
		SourceCode: "generic_rss",
		Target:     "https://variety.com/rss",
		StatusCode: 200,
		Items: []*scraperpb.Article{
			{
				Id:              "https://variety.com/2026/film/box-office/?utm_source=twitter",
				Title:           "Avatar 3 Breaks Worldwide Box Office Opening Record",
				Url:             "https://variety.com/2026/film/box-office/?utm_source=twitter&utm_medium=social",
				Author:          "Variety Trade Desk",
				Content:         "Avatar 3 surpassed industry projections grossing over $450 million worldwide during its opening weekend run.",
				Score:           150,
				CommentsCount:   25,
				PublishedAtUnix: time.Now().Unix(),
			},
			{
				Id:              "https://variety.com/2026/film/box-office/?ref=newsletter",
				Title:           "Avatar 3 Breaks Worldwide Box Office Opening Record",
				Url:             "https://variety.com/2026/film/box-office/?ref=newsletter",
				Author:          "Variety Trade Desk",
				Content:         "Avatar 3 surpassed industry projections grossing over $450 million worldwide during its opening weekend run.",
				Score:           160,
				CommentsCount:   28,
				PublishedAtUnix: time.Now().Unix(),
			},
		},
	}

	srv.handleTaskResult(ctx, "worker-test", "127.0.0.1", result)

	stats, _ := store.GetStats(ctx)
	if stats.RawDataRows != 1 {
		t.Fatalf("Expected exactly 1 article after URL canonicalization & deduplication, got %d", stats.RawDataRows)
	}

	// Verify that the stored article's URL has tracking parameters stripped
	articles := store.GetAllArticles()
	if len(articles) != 1 {
		t.Fatalf("Expected 1 article in store, got %d", len(articles))
	}
	for _, a := range articles {
		if strings.Contains(a.URL, "utm_source") || strings.Contains(a.URL, "ref=") {
			t.Errorf("Expected tracking params stripped from URL, got: %s", a.URL)
		}
		if a.Metadata["normalized_url"] != "https://variety.com/2026/film/box-office" {
			t.Errorf("Expected normalized_url in metadata, got: %s", a.Metadata["normalized_url"])
		}
		if a.Metadata["content_hash"] == "" {
			t.Errorf("Expected content_hash to be populated in metadata")
		}
	}
}
