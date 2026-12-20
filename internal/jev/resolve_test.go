package jev

import (
	"strings"
	"testing"
)

func TestResolveVerticalFromArchetype_ArchetypeAuthority(t *testing.T) {
	tests := []struct {
		name        string
		rawVertical string
		archetype   string
		title       string
		expected    string
	}{
		{
			name:        "Startup archetype overrides AI in title",
			rawVertical: "ai,startup",
			archetype:   "fundraise_milestone",
			title:       "Cognition raises $175M at $2B valuation for AI coding agent Devin",
			expected:    "startup",
		},
		{
			name:        "Software archetype for CVE vulnerability",
			rawVertical: "ai,software",
			archetype:   "security_vulnerability",
			title:       "PSA: Cisco ISE CVSS 10.0 actively exploited",
			expected:    "software",
		},
		{
			name:        "Software archetype for outage_or_vulnerability fallback",
			rawVertical: "ai,software",
			archetype:   "outage_or_vulnerability",
			title:       "vCenter pre-auth RCE: CVE-2026-59309 patch released",
			expected:    "software",
		},
		{
			name:        "Entertainment archetype for box office",
			rawVertical: "entertainment",
			archetype:   "box_office_milestone",
			title:       "Grand Theft Auto VI breaks all-time entertainment records",
			expected:    "entertainment",
		},
		{
			name:        "AI archetype for model release",
			rawVertical: "ai,software",
			archetype:   "frontier_model_launch",
			title:       "Meta releases Llama 4 with 400B parameters",
			expected:    "ai",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := ResolveVerticalFromArchetype(tc.rawVertical, tc.archetype, tc.title)
			if got != tc.expected {
				t.Errorf("ResolveVerticalFromArchetype(%q, %q, %q) = %q; want %q",
					tc.rawVertical, tc.archetype, tc.title, got, tc.expected)
			}
		})
	}
}

func TestResolveVerticalFromArchetype_GenericArchetypeDisambiguation(t *testing.T) {
	tests := []struct {
		name        string
		rawVertical string
		archetype   string
		title       string
		expected    string
	}{
		{
			name:        "Generic announcement with AI keyword",
			rawVertical: "ai,software",
			archetype:   "primary_announcement",
			title:       "OpenAI announces GPT-6 Astra reasoning model",
			expected:    "ai",
		},
		{
			name:        "Generic announcement with ARR/startup keyword",
			rawVertical: "ai,startup",
			archetype:   "primary_announcement",
			title:       "Let's go! Cognition has crossed $1B in annualized revenue run rate",
			expected:    "startup",
		},
		{
			name:        "Generic announcement with entertainment keyword",
			rawVertical: "ai,entertainment",
			archetype:   "primary_announcement",
			title:       "Game Informer Cover Reveal: Grand Theft Auto VI",
			expected:    "entertainment",
		},
		{
			name:        "Generic announcement from software source defaults to software",
			rawVertical: "ai,software",
			archetype:   "technical_critique",
			title:       "Partitioning in MySQL: How we cut peak database load by 60%",
			expected:    "software",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := ResolveVerticalFromArchetype(tc.rawVertical, tc.archetype, tc.title)
			if got != tc.expected {
				t.Errorf("ResolveVerticalFromArchetype(%q, %q, %q) = %q; want %q",
					tc.rawVertical, tc.archetype, tc.title, got, tc.expected)
			}
			if strings.Contains(got, ",") {
				t.Errorf("expected clean single vertical without commas, got %q", got)
			}
		})
	}
}

func TestBuildQuestions_MultiVerticalMerging(t *testing.T) {
	q := BuildQuestions("ai,software")
	archQ, ok := q["detected_archetype"].(map[string]interface{})
	if !ok {
		t.Fatalf("expected detected_archetype question map")
	}

	criteria, ok := archQ["criteria"].(map[string]string)
	if !ok {
		t.Fatalf("expected criteria map")
	}

	// Should contain AI archetype
	if _, hasAI := criteria["frontier_model_launch"]; !hasAI {
		t.Errorf("expected frontier_model_launch in merged criteria")
	}

	// Should contain Software archetype
	if _, hasSW := criteria["security_vulnerability"]; !hasSW {
		t.Errorf("expected security_vulnerability in merged criteria")
	}
}
