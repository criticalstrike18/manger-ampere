package server

import (
	"context"
	"fmt"
	"io"
	"strings"
	"time"

	"manger-ampere/internal/db"
	"manger-ampere/internal/discoverer"
	"manger-ampere/internal/hygiene"
	"manger-ampere/internal/monitor"
	"manger-ampere/internal/registry"
	"manger-ampere/proto/scraperpb"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

type Server struct {
	scraperpb.UnimplementedScraperServiceServer
	authToken string
	store     db.Store
	reg       *registry.Registry
	mon       *monitor.Client
	disc      *discoverer.Discoverer
}

func New(authToken string, store db.Store, reg *registry.Registry, mon *monitor.Client) *Server {
	return &Server{
		authToken: authToken,
		store:     store,
		reg:       reg,
		mon:       mon,
		disc:      discoverer.New(store, mon),
	}
}

// StreamPipeline handles the persistent bi-directional gRPC stream from micro workers
func (s *Server) StreamPipeline(stream scraperpb.ScraperService_StreamPipelineServer) error {
	ctx := stream.Context()

	// 1. Authenticate incoming Bearer token from gRPC metadata
	if err := s.authenticate(ctx); err != nil {
		return status.Errorf(codes.Unauthenticated, "authentication failed: %v", err)
	}

	// 2. Extract Remote Client IP from network peer or forwarded headers
	remoteIP := "unknown"
	if p, ok := peer.FromContext(ctx); ok && p.Addr != nil {
		remoteIP = p.Addr.String()
	}
	if md, ok := metadata.FromIncomingContext(ctx); ok {
		if xff := md.Get("x-forwarded-for"); len(xff) > 0 && xff[0] != "" {
			remoteIP = xff[0]
		}
	}

	// 3. Receive Initial Handshake from worker
	firstMsg, err := stream.Recv()
	if err != nil {
		return err
	}

	nodeID := firstMsg.NodeId
	if nodeID == "" {
		nodeID = fmt.Sprintf("worker-%d", time.Now().UnixNano()%10000)
	}

	// 4. Register worker in live registry
	session := s.reg.Register(nodeID, remoteIP, stream)
	s.mon.Log(monitor.LogLevelInfo, fmt.Sprintf("Worker [%s] connected from %s. Added to active pool.", nodeID, session.RemoteIP))
	defer func() {
		unfinished := s.reg.Unregister(nodeID)
		s.mon.Log(monitor.LogLevelWarn, fmt.Sprintf("Worker [%s] disconnected.", nodeID))
		if unfinished != nil {
			s.mon.Log(monitor.LogLevelWarn, fmt.Sprintf("Worker [%s] had task [%s] in progress upon disconnect. Re-queuing.", nodeID, unfinished.TaskId))
			_, _ = s.store.ReapExpiredLeases(context.Background())
		}
	}()

	// 5. Receive Loop: Worker streams back produced results asynchronously
	for {
		result, err := stream.Recv()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}

		if result == nil || result.TaskId == "" || result.TaskId == "handshake_init" {
			continue
		}

		s.handleTaskResult(ctx, nodeID, session.RemoteIP, result)
		s.reg.SetWorkerFree(nodeID)
	}
}

func (s *Server) handleTaskResult(ctx context.Context, nodeID, remoteIP string, result *scraperpb.TaskResult) {
	// 0. Handle OTA System Update Completion
	if result.SourceCode == "system_update" {
		s.mon.Log(monitor.LogLevelInfo, fmt.Sprintf("Worker [%s] successfully processed OTA system_update task.", nodeID))
		return
	}

	taskUUID, err := uuid.Parse(result.TaskId)
	if err != nil {
		s.mon.Log(monitor.LogLevelError, fmt.Sprintf("Invalid task UUID from worker %s: %s", nodeID, result.TaskId))
		return
	}

	vertical := s.store.ResolveVertical(ctx, taskUUID, result.SourceCode, result.Target)

	// 1. Ingest Articles (UPSERT preserves existing records and updates metrics)
	var articles []*db.ArticleRecord
	var comments []*db.CommentRecord
	var newestPublished int64
	var newEtag, newLastMod string

	if result.Etag != "" {
		newEtag = result.Etag
	}
	if result.LastModified != "" {
		newLastMod = result.LastModified
	}

	seenIDs := make(map[string]bool)
	seenURLs := make(map[string]bool)
	seenContentHashes := make(map[string]bool)

	for _, it := range result.Items {
		var pubTime *time.Time
		if it.PublishedAtUnix > 0 {
			t := time.Unix(it.PublishedAtUnix, 0).UTC()
			pubTime = &t
			if it.PublishedAtUnix > newestPublished {
				newestPublished = it.PublishedAtUnix
			}
		}

		if newEtag == "" {
			if et, ok := it.Metadata["etag"]; ok && et != "" {
				newEtag = et
			}
		}
		if newLastMod == "" {
			if lm, ok := it.Metadata["last_modified"]; ok && lm != "" {
				newLastMod = lm
			}
		}

		// 1. Normalize URL and derive Canonical Article ID
		normURL := hygiene.NormalizeURL(it.Url)
		canonicalID := hygiene.CanonicalArticleID(result.SourceCode, it.Id, normURL)
		if canonicalID == "" {
			continue
		}

		// 2. Intra-batch duplicate check by canonical ID and normalized URL
		if seenIDs[canonicalID] || (normURL != "" && seenURLs[normURL]) {
			s.mon.Log(monitor.LogLevelInfo, fmt.Sprintf("Skipping intra-batch duplicate article %s (%s)", canonicalID, normURL))
			continue
		}

		// 3. Gatekeeper: Ingestion Structural Hygiene Filter
		cleanContent := it.Content
		keepArticle := true
		if result.SourceCode == "twitter_x" {
			var reason string
			cleanContent, keepArticle, reason = hygiene.CleanAndEvaluateTweet(it.Content)
			if !keepArticle {
				s.mon.Log(monitor.LogLevelInfo, fmt.Sprintf("Dropping tweet %s: %s", canonicalID, reason))
				continue
			}
		} else if result.SourceCode == "bluesky" {
			var reason string
			cleanContent, keepArticle, reason = hygiene.CleanAndEvaluateBlueskyPost(it.Content)
			if !keepArticle {
				s.mon.Log(monitor.LogLevelInfo, fmt.Sprintf("Dropping bluesky post %s: %s", canonicalID, reason))
				continue
			}
		} else if result.SourceCode == "reddit" {
			var reason string
			cleanContent, keepArticle, reason = hygiene.CleanAndEvaluateRedditPost(it.Title, it.Content, "", it.Score, it.CommentsCount)
			if !keepArticle {
				s.mon.Log(monitor.LogLevelInfo, fmt.Sprintf("Dropping reddit post %s: %s", canonicalID, reason))
				continue
			}
		}

		// 4. Verbatim syndicated copy-paste fingerprint check
		cHash := hygiene.ComputeContentHash(cleanContent)
		if cHash != "" {
			if seenContentHashes[cHash] {
				s.mon.Log(monitor.LogLevelInfo, fmt.Sprintf("Skipping intra-batch verbatim duplicate content for article %s", canonicalID))
				continue
			}
			seenContentHashes[cHash] = true
		}

		seenIDs[canonicalID] = true
		if normURL != "" {
			seenURLs[normURL] = true
		}

		if it.Metadata == nil {
			it.Metadata = make(map[string]string)
		}
		it.Metadata["normalized_url"] = normURL
		if cHash != "" {
			it.Metadata["content_hash"] = cHash
		}
		if it.Url != normURL && it.Url != "" {
			it.Metadata["raw_url"] = it.Url
		}

		articles = append(articles, &db.ArticleRecord{
			ID:            canonicalID,
			SourceCode:    result.SourceCode,
			Vertical:      vertical,
			Title:         it.Title,
			URL:           normURL,
			Author:        it.Author,
			PublishedAt:   pubTime,
			Summary:       it.Summary,
			Content:       cleanContent,
			Score:         it.Score,
			CommentsCount: it.CommentsCount,
			RetweetsCount: it.RetweetsCount,
			Tags:          it.Tags,
			Metadata:      it.Metadata,
			ExtractedAt:   time.Now().UTC(),
		})

		if len(it.Comments) > 0 {
			comments = append(comments, flattenComments(canonicalID, it.Comments)...)
		}
	}

	if len(articles) > 0 {
		newCount, updatedCount, err := s.store.UpsertArticles(ctx, articles)
		if err != nil {
			s.mon.Log(monitor.LogLevelError, fmt.Sprintf("Failed to upsert %d articles for task [%s]: %v", len(articles), result.TaskId, err))
		} else {
			s.mon.Log(monitor.LogLevelInfo, fmt.Sprintf("Ingested %d articles (%d new, %d updated) from worker %s for task [%s]", len(articles), newCount, updatedCount, nodeID, result.TaskId))
			s.mon.RecordArticleIngestion(newCount, updatedCount, result.SourceCode, result.Target)
		}
	}
	if len(comments) > 0 {
		_ = s.store.InsertComments(ctx, comments)
	}

	if s.disc != nil && len(articles) > 0 {
		s.disc.ProcessArticles(ctx, result.Items, result.SourceCode, vertical)
	}

	// 2. Handle Block / Partial Yield / Rate Limit
	if result.HitBlock {
		cooldownSec := result.SuggestedCooldownSeconds
		if cooldownSec <= 0 {
			cooldownSec = 900 // 15 mins default
		}
		cooldownDur := time.Duration(cooldownSec) * time.Second

		// IP-level cooldown is only sensible for centralized platforms (reddit, twitter, bluesky)
		// and only for actual anti-bot rate-limits or WAF challenges.
		isTrueIPBlock := result.BlockReason == scraperpb.FailureCategory_HTTP_RATE_LIMITED_429 ||
			result.BlockReason == scraperpb.FailureCategory_HTTP_FORBIDDEN_403 ||
			result.BlockReason == scraperpb.FailureCategory_WAF_CLOUDFLARE_BLOCKED ||
			result.BlockReason == scraperpb.FailureCategory_CAPTCHA_ENCOUNTERED

		isDecentralized := result.SourceCode == "rss" || result.SourceCode == "atom" || result.SourceCode == "generic_rss" || result.SourceCode == "html" || result.SourceCode == "generic_html"

		if isTrueIPBlock && !isDecentralized {
			s.mon.Log(monitor.LogLevelWarn, fmt.Sprintf("Worker %s hit %v on %s. Setting IP cooldown for %v.", nodeID, result.BlockReason, result.SourceCode, cooldownDur))
			s.reg.RecordCooldown(remoteIP, result.SourceCode, cooldownDur)
		} else {
			s.mon.Log(monitor.LogLevelWarn, fmt.Sprintf("Task [%s] on %s hit %v (%s). Setting task cooldown for %v (no IP cooldown).", result.TaskId, result.SourceCode, result.BlockReason, result.BlockDetails, cooldownDur))
		}

		// If partial yield had uncompleted URLs, shard them back into micro-batches of 3-5 URLs
		if len(result.UncompletedUrls) > 0 {
			parent := &db.QueueTask{
				ID:          taskUUID,
				SourceCode:  result.SourceCode,
				Target:      result.Target,
				Priority:    5,
				RateDelayMs: 1500,
			}
			_ = s.store.RequeueUnfinished(ctx, parent, result.UncompletedUrls)
			s.mon.Log(monitor.LogLevelInfo, fmt.Sprintf("Re-queued %d uncompleted URLs from task [%s] into micro-batches.", len(result.UncompletedUrls), result.TaskId))
		}

		_ = s.store.CooldownTask(ctx, taskUUID, cooldownDur)
		return
	}

	// If the worker safely skipped heavy syndication via pre-flight watermark check,
	// reset the mandatory platform quiet rest window so this worker can immediately process next jobs!
	if strings.Contains(result.BlockDetails, "SKIPPED_SYNDICATION") {
		s.reg.ResetPlatformRest(remoteIP, result.SourceCode)
	}

	// 3. Mark Task Completed & Update Source Watermarks
	wm := db.SourceWatermark{
		SinceTimestamp: newestPublished,
		ETag:           newEtag,
		LastModified:   newLastMod,
	}
	if strings.HasPrefix(result.BlockDetails, "TWEETS_COUNT:") {
		var tweetCount int64
		parts := strings.Split(result.BlockDetails, ";")
		if n, _ := fmt.Sscanf(parts[0], "TWEETS_COUNT:%d", &tweetCount); n == 1 && tweetCount > 0 {
			wm.SinceTimestamp = tweetCount
		}
	}
	// Do not bookmark dynamic search tasks or Reddit feeds with a hard LastSeenID
	if !strings.HasPrefix(result.Target, "search:") && result.SourceCode != "reddit" && len(result.Items) > 0 {
		var newestItem *scraperpb.Article
		for _, it := range result.Items {
			if newestItem == nil || it.PublishedAtUnix > newestItem.PublishedAtUnix {
				newestItem = it
			}
		}
		if newestItem != nil && newestItem.Id != "" {
			wm.LastSeenID = newestItem.Id
		}
	}

	if err := s.store.CompleteTask(ctx, taskUUID, 0, wm); err != nil {
		s.mon.Log(monitor.LogLevelError, fmt.Sprintf("Failed completing task [%s]: %v", result.TaskId, err))
	}
}

func (s *Server) authenticate(ctx context.Context) error {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return fmt.Errorf("missing metadata")
	}

	authHeaders := md.Get("authorization")
	if len(authHeaders) == 0 {
		return fmt.Errorf("missing authorization header")
	}

	expected := "Bearer " + s.authToken
	if strings.TrimSpace(authHeaders[0]) != expected {
		return fmt.Errorf("invalid token")
	}

	return nil
}

// flattenComments recursively traverses nested comment trees (e.g. from Reddit) and flattens them for DB insertion,
// applying structural hygiene filtering while preserving active replies under dropped parents.
func flattenComments(articleID string, comments []*scraperpb.Comment) []*db.CommentRecord {
	var records []*db.CommentRecord
	var traverse func(c *scraperpb.Comment)
	traverse = func(c *scraperpb.Comment) {
		if c == nil || c.Id == "" {
			return
		}
		cleanBody, keep, _ := hygiene.CleanAndEvaluateComment(c.Body, c.Author)
		if keep {
			var cPub *time.Time
			if c.PublishedAtUnix > 0 {
				t := time.Unix(c.PublishedAtUnix, 0).UTC()
				cPub = &t
			}
			records = append(records, &db.CommentRecord{
				ID:          c.Id,
				ArticleID:   articleID,
				Author:      c.Author,
				Body:        cleanBody,
				Score:       c.Score,
				PublishedAt: cPub,
				ExtractedAt: time.Now().UTC(),
			})
		}
		for _, rep := range c.Replies {
			traverse(rep)
		}
	}
	for _, c := range comments {
		traverse(c)
	}
	return records
}
