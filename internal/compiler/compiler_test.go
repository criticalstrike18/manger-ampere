package compiler

import (
	"os"
	"path/filepath"
	"testing"
)

func TestCompileLiveTopicSources(t *testing.T) {
	// Points to the standardized topic files in config/sources
	sourcesDir := "../../config/sources"
	if _, err := os.Stat(sourcesDir); os.IsNotExist(err) {
		t.Skipf("config/sources does not exist yet: %v", err)
	}

	sources, stats, err := CompileDirectory(sourcesDir)
	if err != nil {
		t.Fatalf("Failed to compile sources from %s: %v", sourcesDir, err)
	}

	t.Logf("Compiled %d sources from %d files (Raw items: %d, Duplicates merged: %d)",
		stats.TotalCompiled, stats.FilesScanned, stats.RawItemsCount, stats.DuplicatesMerged)
	for plat, count := range stats.PlatformBreakdown {
		t.Logf("  Platform %s: %d sources", plat, count)
	}

	if stats.FilesScanned < 4 {
		t.Errorf("Expected at least 4 topic files scanned, got %d", stats.FilesScanned)
	}

	if stats.TotalCompiled == 0 {
		t.Errorf("Expected >0 compiled sources, got 0")
	}

	if stats.DuplicatesMerged == 0 {
		t.Errorf("Expected duplicates to be detected and merged across topics")
	}

	// Verify no duplicates in output
	seen := make(map[string]bool)
	for _, s := range sources {
		key := s.SourceCode + ":" + s.Target
		if seen[key] {
			t.Errorf("Duplicate source in compiled output: %s", key)
		}
		seen[key] = true
	}

	// Test writing out the generated file
	outPath := filepath.Join(sourcesDir, "main_sources.generated.json")
	if err := WriteGeneratedCatalog(outPath, sources); err != nil {
		t.Fatalf("Failed to write generated catalog: %v", err)
	}
}

func TestDeduplicationAndConflictResolution(t *testing.T) {
	tempDir := t.TempDir()

	file1 := filepath.Join(tempDir, "topic1.json")
	json1 := `{
		"vertical": "ai",
		"archetypes": [
			{
				"id": 1,
				"name": "AI Models",
				"reddit": [
					{"subreddit": "LocalLLaMA", "priority": 7, "check_interval_seconds": 7200}
				],
				"x_twitter": [
					{"handle": "karpathy", "name": "Andrej", "priority": 8, "check_interval_seconds": 7200}
				]
			}
		]
	}`
	if err := os.WriteFile(file1, []byte(json1), 0644); err != nil {
		t.Fatal(err)
	}

	file2 := filepath.Join(tempDir, "topic2.json")
	json2 := `{
		"vertical": "software",
		"archetypes": [
			{
				"id": 1,
				"name": "Dev Tools",
				"reddit": [
					{"subreddit": "r/localllama", "priority": 10, "check_interval_seconds": 3600}
				],
				"x_twitter": [
					{"handle": "@karpathy", "name": "Andrej Karpathy", "priority": 9, "check_interval_seconds": 3600}
				]
			}
		]
	}`
	if err := os.WriteFile(file2, []byte(json2), 0644); err != nil {
		t.Fatal(err)
	}

	sources, stats, err := CompileDirectory(tempDir)
	if err != nil {
		t.Fatalf("Compilation failed: %v", err)
	}

	if stats.TotalCompiled != 2 {
		t.Fatalf("Expected 2 deduplicated sources, got %d", stats.TotalCompiled)
	}
	if stats.DuplicatesMerged != 2 {
		t.Fatalf("Expected 2 duplicates merged, got %d", stats.DuplicatesMerged)
	}

	for _, s := range sources {
		if s.SourceCode == "reddit" && s.Target == "LocalLLaMA" {
			if s.Priority != 10 {
				t.Errorf("Expected Priority 10 for LocalLLaMA (max wins), got %d", s.Priority)
			}
			if s.CheckIntervalSeconds != 3600 {
				t.Errorf("Expected Interval 3600 for LocalLLaMA (min wins), got %d", s.CheckIntervalSeconds)
			}
			if s.Vertical != "ai,software" {
				t.Errorf("Expected combined vertical 'ai,software', got '%s'", s.Vertical)
			}
		}
		if s.SourceCode == "twitter_x" && s.Target == "karpathy" {
			if s.Priority != 9 {
				t.Errorf("Expected Priority 9 for karpathy (max wins), got %d", s.Priority)
			}
			if s.CheckIntervalSeconds != 3600 {
				t.Errorf("Expected Interval 3600 for karpathy (min wins), got %d", s.CheckIntervalSeconds)
			}
			if s.Name != "Andrej Karpathy on X" {
				t.Errorf("Expected longer descriptive name 'Andrej Karpathy on X', got '%s'", s.Name)
			}
		}
	}
}
