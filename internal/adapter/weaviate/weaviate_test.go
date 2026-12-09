package weaviate

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"rift/internal/adapter"
)

func TestWeaviateAdapterAndUUIDRoundTrip(t *testing.T) {
	uuid := KeyToUUID(42)
	if got, ok := UUIDToKey(uuid); !ok || got != 42 {
		t.Fatalf("UUID round trip failed: %q -> (%d, %v)", uuid, got, ok)
	}

	var putAttempted, postCreated bool
	var seenConsistency string
	var seenReplicateBody map[string]any

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/meta":
			_ = json.NewEncoder(w).Encode(map[string]any{"version": "1.41.2"})
		case r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, "/v1/schema/"):
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodPost && r.URL.Path == "/v1/schema":
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodPut && r.URL.Path == "/v1/objects/Rift_w01/"+uuid:
			putAttempted = true
			seenConsistency = r.URL.Query().Get("consistency_level")
			w.WriteHeader(http.StatusNotFound)
		case r.Method == http.MethodPost && r.URL.Path == "/v1/objects":
			postCreated = true
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodPost && r.URL.Path == "/v1/batch/objects":
			_ = json.NewEncoder(w).Encode([]map[string]any{
				{"result": map[string]any{"status": "SUCCESS"}},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/v1/objects/Rift_w01/"+uuid:
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":         uuid,
				"properties": map[string]any{"rift_key": 42, "rift_rev": 5},
				"vector":     []float32{0.5, 0.5},
			})
		case r.Method == http.MethodPost && r.URL.Path == "/v1/graphql":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": map[string]any{
					"Get": map[string]any{
						"Rift_w01": []map[string]any{
							{
								"rift_key":    42,
								"rift_rev":    5,
								"_additional": map[string]any{"id": uuid, "distance": 0.05},
							},
						},
					},
				},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/v1/objects":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"objects": []map[string]any{
					{"id": uuid, "properties": map[string]any{"rift_key": 42, "rift_rev": 5}, "vector": []float32{0.5, 0.5}},
				},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/v1/nodes":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"nodes": []map[string]any{
					{"name": "node1", "shards": []map[string]any{{"name": "shardA", "class": "Rift_w01"}}},
				},
			})
		case r.Method == http.MethodPost && r.URL.Path == "/v1/replication/replicate":
			_ = json.NewDecoder(r.Body).Decode(&seenReplicateBody)
			w.WriteHeader(http.StatusAccepted)
			_ = json.NewEncoder(w).Encode(map[string]any{"id": "op-1"})
		case r.Method == http.MethodDelete && r.URL.Path == "/v1/objects/Rift_w01/"+uuid:
			w.WriteHeader(http.StatusInternalServerError)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	c := New([]adapter.Node{{Name: "node1", Addr: srv.URL}, {Name: "node2", Addr: srv.URL}})
	ctx := context.Background()

	ver, err := c.Version(ctx)
	if err != nil || ver != "1.41.2" {
		t.Fatalf("Version got (%q, %v)", ver, err)
	}
	if err := c.Setup(ctx, adapter.CollectionConfig{
		Name: "rift_w01", Dim: 2, Distance: "cosine", ReplicationFactor: 3, DeletionStrategy: "DeleteOnConflict", AsyncReplication: true,
	}); err != nil {
		t.Fatalf("Setup: %v", err)
	}
	if err := c.Upsert(ctx, adapter.Point{ID: 42, Rev: 5, Vector: []float32{0.5, 0.5}}, adapter.WriteOpts{
		Node: "node1", Consistency: "QUORUM",
	}); err != nil {
		t.Fatalf("Upsert: %v", err)
	}
	if !putAttempted || !postCreated || seenConsistency != "QUORUM" {
		t.Fatalf("unexpected upsert flow put=%v post=%v cons=%q", putAttempted, postCreated, seenConsistency)
	}

	pt, found, err := c.Get(ctx, 42, adapter.ReadOpts{Node: "node1", Consistency: "QUORUM"})
	if err != nil || !found || pt.Rev != 5 {
		t.Fatalf("Get got (%+v, %v, %v)", pt, found, err)
	}

	hits, err := c.Search(ctx, []float32{0.5, 0.5}, 5, adapter.SearchOpts{Node: "node1"})
	if err != nil || len(hits) != 1 || hits[0].ID != 42 || hits[0].Rev != 5 {
		t.Fatalf("Search got (%+v, %v)", hits, err)
	}

	dump, err := c.Dump(ctx, "node1")
	if err != nil || len(dump) != 1 || dump[0].Rev != 5 {
		t.Fatalf("Dump got (%+v, %v)", dump, err)
	}

	if err := c.MoveShardOrReplica(ctx, "node1", "node2"); err != nil {
		t.Fatalf("MoveShardOrReplica: %v", err)
	}
	if seenReplicateBody["shard"] != "shardA" || seenReplicateBody["type"] != "MOVE" {
		t.Fatalf("unexpected replicate body: %+v", seenReplicateBody)
	}

	if err := c.UpsertBatch(ctx, []adapter.Point{{ID: 43, Rev: 1, Vector: []float32{1, 0}}}, adapter.WriteOpts{Node: "node1", Consistency: "QUORUM"}); err != nil {
		t.Fatalf("UpsertBatch: %v", err)
	}

	// HTTP 500 on delete must be indeterminate.
	if cls := adapter.ClassifyError(c.Delete(ctx, 42, adapter.WriteOpts{Node: "node1"})); cls != "indeterminate" {
		t.Fatalf("expected indeterminate on HTTP 500, got %q", cls)
	}
}

func TestReadStrongKeysNodeFailover(t *testing.T) {
	deadSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte("node1 down"))
	}))
	defer deadSrv.Close()

	uuid7 := KeyToUUID(7)
	healthySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/objects/Rift_w01/"+uuid7 {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":         uuid7,
				"properties": map[string]any{"rift_key": 7, "rift_rev": 4},
				"vector":     []float32{1, 0},
			})
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer healthySrv.Close()

	c := New([]adapter.Node{
		{Name: "node1", Addr: deadSrv.URL},
		{Name: "node2", Addr: healthySrv.URL},
	})
	c.className = "Rift_w01"
	pts, err := c.ReadStrongKeys(context.Background(), []uint64{7})
	if err != nil {
		t.Fatalf("ReadStrongKeys should fail over to node2: %v", err)
	}
	if len(pts) != 1 || pts[0].ID != 7 || pts[0].Rev != 4 {
		t.Fatalf("unexpected ReadStrongKeys result: %+v", pts)
	}
}
