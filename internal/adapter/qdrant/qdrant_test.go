package qdrant

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"rift/internal/adapter"
)

func TestQdrantAdapterEndpointsAndErrorClassification(t *testing.T) {
	var seenUpsertQuery string
	var seenExact bool
	var seenSearchConsistency string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/":
			_ = json.NewEncoder(w).Encode(map[string]any{"version": "1.20.3"})
		case r.Method == http.MethodDelete && r.URL.Path == "/collections/test_col":
			_ = json.NewEncoder(w).Encode(map[string]any{"result": true})
		case r.Method == http.MethodPut && r.URL.Path == "/collections/test_col":
			_ = json.NewEncoder(w).Encode(map[string]any{"result": true})
		case r.Method == http.MethodPut && r.URL.Path == "/collections/test_col/points":
			seenUpsertQuery = r.URL.RawQuery
			_ = json.NewEncoder(w).Encode(map[string]any{"result": map[string]any{"status": "completed"}})
		case r.Method == http.MethodPost && r.URL.Path == "/collections/test_col/points":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"result": []map[string]any{
					{"id": 7, "payload": map[string]any{"rift_rev": 3}, "vector": []float32{1, 0}},
				},
			})
		case r.Method == http.MethodPost && r.URL.Path == "/collections/test_col/points/search":
			seenSearchConsistency = r.URL.Query().Get("consistency")
			var body struct {
				Params struct {
					Exact bool `json:"exact"`
				} `json:"params"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			seenExact = body.Params.Exact
			_ = json.NewEncoder(w).Encode(map[string]any{
				"result": []map[string]any{
					{"id": 7, "score": 0.99, "payload": map[string]any{"rift_rev": 3}},
				},
			})
		case r.Method == http.MethodPost && r.URL.Path == "/collections/test_col/points/scroll":
			var req struct {
				Offset *uint64 `json:"offset"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			if req.Offset == nil {
				_ = json.NewEncoder(w).Encode(map[string]any{
					"result": map[string]any{
						"points":           []map[string]any{{"id": 7, "payload": map[string]any{"rift_rev": 3}, "vector": []float32{1, 0}}},
						"next_page_offset": nil,
					},
				})
			} else if *req.Offset == 8 {
				// Simulate second page recovered past short-page consistency filter.
				_ = json.NewEncoder(w).Encode(map[string]any{
					"result": map[string]any{
						"points":           []map[string]any{{"id": 9, "payload": map[string]any{"rift_rev": 1}, "vector": []float32{0, 1}}},
						"next_page_offset": nil,
					},
				})
			} else {
				_ = json.NewEncoder(w).Encode(map[string]any{
					"result": map[string]any{
						"points":           []map[string]any{},
						"next_page_offset": nil,
					},
				})
			}
		case r.Method == http.MethodPost && r.URL.Path == "/collections/test_col/points/delete":
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte("node shutting down"))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	c := New([]adapter.Node{{Name: "qdrant-node1", Addr: srv.URL}})
	ctx := context.Background()

	ver, err := c.Version(ctx)
	if err != nil || ver != "1.20.3" {
		t.Fatalf("Version got (%q, %v)", ver, err)
	}
	if err := c.Setup(ctx, adapter.CollectionConfig{
		Name: "test_col", Dim: 2, Distance: "cosine", ReplicationFactor: 3, WriteConsistencyFactor: 3,
	}); err != nil {
		t.Fatalf("Setup: %v", err)
	}
	if err := c.Upsert(ctx, adapter.Point{ID: 7, Rev: 3, Vector: []float32{1, 0}}, adapter.WriteOpts{
		Node: "qdrant-node1", Wait: true, Ordering: "strong",
	}); err != nil {
		t.Fatalf("Upsert: %v", err)
	}
	if !strings.Contains(seenUpsertQuery, "wait=true") || !strings.Contains(seenUpsertQuery, "ordering=strong") {
		t.Fatalf("unexpected upsert query %q", seenUpsertQuery)
	}

	pt, found, err := c.Get(ctx, 7, adapter.ReadOpts{Node: "qdrant-node1", Consistency: "majority"})
	if err != nil || !found || pt.Rev != 3 {
		t.Fatalf("Get got (%+v, %v, %v)", pt, found, err)
	}

	hits, err := c.Search(ctx, []float32{1, 0}, 5, adapter.SearchOpts{Node: "qdrant-node1", Consistency: "quorum", Exact: true})
	if err != nil || len(hits) != 1 || !seenExact || seenSearchConsistency != "quorum" {
		t.Fatalf("Search got (%+v, %v) exact=%v cons=%q", hits, err, seenExact, seenSearchConsistency)
	}

	dump, err := c.Dump(ctx, "qdrant-node1")
	if err != nil || len(dump) != 2 || dump[0].Rev != 3 || dump[1].ID != 9 {
		t.Fatalf("Dump got (%+v, %v)", dump, err)
	}

	if err := c.UpsertBatch(ctx, []adapter.Point{
		{ID: 10, Rev: 1, Vector: []float32{1, 0}},
		{ID: 11, Rev: 1, Vector: []float32{0, 1}},
	}, adapter.WriteOpts{Node: "qdrant-node1", Wait: true}); err != nil {
		t.Fatalf("UpsertBatch: %v", err)
	}

	// HTTP 503 on delete must be classified as indeterminate, never definite.
	delErr := c.Delete(ctx, 7, adapter.WriteOpts{Node: "qdrant-node1", Wait: true})
	if cls := adapter.ClassifyError(delErr); cls != "indeterminate" {
		t.Fatalf("expected indeterminate for HTTP 503, got %q (%v)", cls, delErr)
	}
	// Pre-DB validation error must be definite.
	if cls := adapter.ClassifyError(c.Upsert(ctx, adapter.Point{ID: 0}, adapter.WriteOpts{})); cls != "definite" {
		t.Fatalf("expected definite for id=0, got %q", cls)
	}
	// HTTP 400 consistency/replica rejection must be indeterminate, while HTTP 400 bad payload stays definite.
	if cls := adapter.ClassifyError(adapter.ClassifyHTTPError(http.StatusBadRequest, []byte(`{"status":{"error":"Write consistency factor 3 cannot be achieved, only 2 active replicas"}}`))); cls != "indeterminate" {
		t.Fatalf("expected indeterminate for write consistency 400 error, got %q", cls)
	}
	if cls := adapter.ClassifyError(adapter.ClassifyHTTPError(http.StatusBadRequest, []byte(`{"status":{"error":"Wrong input: Vector dimension mismatch"}}`))); cls != "definite" {
		t.Fatalf("expected definite for dimension mismatch 400 error, got %q", cls)
	}
}

func TestQdrantShardPlacementInspector(t *testing.T) {
	srv1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/collections/test_col/cluster":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"result": map[string]any{
					"local_shards":    []map[string]any{{"shard_id": 0}},
					"shard_transfers": []map[string]any{{"shard_id": 0, "from": 1, "to": 3}},
				},
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv1.Close()

	srv2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"result": map[string]any{
				"local_shards":    []map[string]any{},
				"shard_transfers": []any{},
			},
		})
	}))
	defer srv2.Close()

	c := New([]adapter.Node{
		{Name: "qdrant-node1", Addr: srv1.URL},
		{Name: "qdrant-node2", Addr: srv2.URL},
	})
	c.collectionName = "test_col"
	ctx := context.Background()

	holders, err := c.ShardHolders(ctx)
	if err != nil || len(holders) != 1 || holders[0] != "qdrant-node1" {
		t.Fatalf("ShardHolders got (%v, %v)", holders, err)
	}
	from, to, err := c.FindMovePair(ctx)
	if err != nil || from != "qdrant-node1" || to != "qdrant-node2" {
		t.Fatalf("FindMovePair got (%s->%s, %v)", from, to, err)
	}
	active, err := c.WaitForActiveTransfer(ctx, 200*1e6)
	if err != nil || !active {
		t.Fatalf("WaitForActiveTransfer got (%v, %v)", active, err)
	}
}
