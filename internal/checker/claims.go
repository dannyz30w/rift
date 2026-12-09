package checker

import (
	"fmt"
	"rift/internal/config"
)

// ClaimInfo describes a numbered claim from docs/guarantees/.
type ClaimInfo struct {
	ID      string
	DocFile string
	Label   string
	Summary string
}

// ClaimRegistry maps every Milestone 0 claim ID to its guarantees file.
var ClaimRegistry = map[string]ClaimInfo{
	"Q1": {ID: "Q1", DocFile: "docs/guarantees/qdrant.md", Label: "default", Summary: "Availability-first defaults; replicas converge after quiesce"},
	"Q2": {ID: "Q2", DocFile: "docs/guarantees/qdrant.md", Label: "promise", Summary: "write_consistency_factor requires W acks; W=RF prevents lost acked writes"},
	"Q3": {ID: "Q3", DocFile: "docs/guarantees/qdrant.md", Label: "promise", Summary: "Read consistency majority/quorum/all intersects write acks"},
	"Q4": {ID: "Q4", DocFile: "docs/guarantees/qdrant.md", Label: "promise", Summary: "Write ordering medium/strong serializes via elected leader"},
	"Q5": {ID: "Q5", DocFile: "docs/guarantees/qdrant.md", Label: "warning", Summary: "Point operations do not go through Raft"},
	"Q6": {ID: "Q6", DocFile: "docs/guarantees/qdrant.md", Label: "warning", Summary: "No atomic distributed updates; wait=true waits for application"},
	"Q7": {ID: "Q7", DocFile: "docs/guarantees/qdrant.md", Label: "promise", Summary: "Minimum 3-node, RF>=2 topology for fault tolerance"},

	"W1": {ID: "W1", DocFile: "docs/guarantees/weaviate.md", Label: "promise", Summary: "Raft replicates metadata only; data objects use leaderless design"},
	"W2": {ID: "W2", DocFile: "docs/guarantees/weaviate.md", Label: "promise", Summary: "Tunable write/read consistency ONE, QUORUM, ALL"},
	"W3": {ID: "W3", DocFile: "docs/guarantees/weaviate.md", Label: "promise", Summary: "r + w > n strong consistency claim vs eventual consistency"},
	"W4": {ID: "W4", DocFile: "docs/guarantees/weaviate.md", Label: "warning", Summary: "Search result lists use coordinator local index regardless of read consistency"},
	"W5": {ID: "W5", DocFile: "docs/guarantees/weaviate.md", Label: "promise", Summary: "Deletion strategies: NoAutomatedResolution, DeleteOnConflict, TimeBasedResolution"},
	"W6": {ID: "W6", DocFile: "docs/guarantees/weaviate.md", Label: "default", Summary: "Async Merkle-tree replication runs above RF=1"},
	"W7": {ID: "W7", DocFile: "docs/guarantees/weaviate.md", Label: "warning", Summary: "Reads at ONE may return stale data while replicas disagree"},
	"W8": {ID: "W8", DocFile: "docs/guarantees/weaviate.md", Label: "promise", Summary: "Replica movement INTEGRATING state preserves accepted writes"},
}

// ValidateClaims ensures Hard Rule #2: every check must cite at least one valid claim ID.
func ValidateClaims(claims []string) error {
	if len(claims) == 0 {
		return fmt.Errorf("Hard Rule #2: at least one claim ID from docs/guarantees/ is required")
	}
	for _, c := range claims {
		if _, ok := ClaimRegistry[c]; !ok || !config.ValidClaims[c] {
			return fmt.Errorf("Hard Rule #2: unknown claim ID %q", c)
		}
	}
	return nil
}

// PickClaim returns the first matching cited claim from preferred, or the first cited claim.
func PickClaim(cited []string, preferred ...string) string {
	set := make(map[string]bool, len(cited))
	for _, c := range cited {
		set[c] = true
	}
	for _, p := range preferred {
		if set[p] {
			return p
		}
	}
	if len(cited) > 0 {
		return cited[0]
	}
	return ""
}
