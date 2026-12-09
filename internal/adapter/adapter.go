package adapter

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
)

// ErrDefinite wraps errors that were definitively rejected before reaching
// the database (e.g., invalid input validation errors). Any non-ErrDefinite
// write error is treated as indeterminate per RIFT Hard Rule #3.
var ErrDefinite = errors.New("definite pre-database rejection")

// DefiniteError marks an error as a definite pre-database rejection.
func DefiniteError(err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("%w: %v", ErrDefinite, err)
}

// ClassifyError maps a Go error to "ok", "definite", or "indeterminate".
// Writes default to "indeterminate" on any non-nil error unless wrapped with ErrDefinite.
func ClassifyError(err error) string {
	if err == nil {
		return "ok"
	}
	if errors.Is(err, ErrDefinite) {
		return "definite"
	}
	return "indeterminate"
}

// Point represents a versioned vector point stored in a database.
type Point struct {
	ID     uint64    `json:"id"`
	Rev    uint64    `json:"rev"`
	Vector []float32 `json:"vector,omitempty"`
}

// Hit represents a single search result returned by a database.
type Hit struct {
	ID    uint64  `json:"id"`
	Rev   uint64  `json:"rev"`
	Score float32 `json:"score"`
}

// Node describes a pinned cluster node and its fault sidecar.
type Node struct {
	Name      string `json:"name"`
	Addr      string `json:"addr"`
	Container string `json:"container,omitempty"`
	Sidecar   string `json:"sidecar,omitempty"`
}

// CollectionConfig holds collection/class setup parameters.
type CollectionConfig struct {
	Name                   string `json:"name" yaml:"name"`
	Dim                    int    `json:"dim" yaml:"dim"`
	Distance               string `json:"distance" yaml:"distance"`
	ReplicationFactor      int    `json:"replication_factor" yaml:"replication_factor"`
	ShardNumber            int    `json:"shard_number" yaml:"shard_number"`
	WriteConsistencyFactor int    `json:"write_consistency_factor" yaml:"write_consistency_factor"`
	DeletionStrategy       string `json:"deletion_strategy,omitempty" yaml:"deletion_strategy"`
	AsyncReplication       bool   `json:"async_replication" yaml:"async_replication"`
}

// WriteOpts controls routing and durability/consistency for writes.
type WriteOpts struct {
	Node        string `json:"node" yaml:"node"`
	Wait        bool   `json:"wait" yaml:"wait"`
	Ordering    string `json:"ordering,omitempty" yaml:"ordering"`
	Consistency string `json:"consistency,omitempty" yaml:"consistency"`
}

// ReadOpts controls routing and read consistency for point gets.
type ReadOpts struct {
	Node        string `json:"node" yaml:"node"`
	Consistency string `json:"consistency,omitempty" yaml:"consistency"`
}

// SearchOpts controls routing, consistency, and exact-scan override for searches.
type SearchOpts struct {
	Node        string `json:"node" yaml:"node"`
	Consistency string `json:"consistency,omitempty" yaml:"consistency"`
	Exact       bool   `json:"exact" yaml:"exact"`
}

// Adapter keeps the RIFT core independent of any single vector database.
type Adapter interface {
	Setup(ctx context.Context, cfg CollectionConfig) error
	Upsert(ctx context.Context, p Point, w WriteOpts) error
	Delete(ctx context.Context, id uint64, w WriteOpts) error
	Get(ctx context.Context, id uint64, r ReadOpts) (Point, bool, error)
	Search(ctx context.Context, q []float32, k int, s SearchOpts) ([]Hit, error)
	Dump(ctx context.Context, node string) ([]Point, error)
	Nodes() []Node
}

// ClusterController is an optional interface implemented by adapters that
// support cluster inspection, health checks, and shard/replica movement.
type ClusterController interface {
	Version(ctx context.Context) (string, error)
	HealthCheck(ctx context.Context) error
	LeaderNode(ctx context.Context) (string, error)
	MoveShardOrReplica(ctx context.Context, fromNode, toNode string) error
	Close() error
}

// LocalReplicaInspector is an optional interface for inspecting individual
// node replicas directly (used to detect replica convergence delays).
type LocalReplicaInspector interface {
	DumpNodeLocal(ctx context.Context, node string, keys []uint64) ([]Point, error)
}

// BatchUpserter is an optional interface for fast bulk point preloading.
type BatchUpserter interface {
	UpsertBatch(ctx context.Context, pts []Point, w WriteOpts) error
}

// StrongKeyReader is an optional interface for reading keys with the strongest
// consistency level the database API offers when constructing S.
type StrongKeyReader interface {
	ReadStrongKeys(ctx context.Context, keys []uint64) ([]Point, error)
}

// ShardPlacementInspector is an optional interface for inspecting shard/replica
// placement and transfer status during move_shard / move_and_kill_sender faults.
type ShardPlacementInspector interface {
	ShardHolders(ctx context.Context) ([]string, error)
	FindMovePair(ctx context.Context) (fromNode, toNode string, err error)
	WaitForActiveTransfer(ctx context.Context, timeout time.Duration) (bool, error)
}

// ClassifyHTTPError classifies 4xx/5xx adapter HTTP responses, keeping genuine
// client validation errors definite while treating consistency/quorum/availability
// rejections as indeterminate so partial writes cannot hide.
func ClassifyHTTPError(status int, raw []byte) error {
	msg := strings.TrimSpace(string(raw))
	err := fmt.Errorf("HTTP %d: %s", status, msg)
	if status != 400 && status != 422 {
		return err
	}
	lower := strings.ToLower(msg)
	for _, kw := range []string{"consistency", "quorum", "replica", "unavailable", "timeout", "consensus", "leader", "not enough"} {
		if strings.Contains(lower, kw) {
			return err
		}
	}
	return DefiniteError(err)
}
