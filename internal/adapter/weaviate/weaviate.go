package weaviate

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"rift/internal/adapter"
)

// Client implements adapter.Adapter, ClusterController, and LocalReplicaInspector
// over Weaviate's REST & GraphQL APIs with deterministic uint64<->UUID mapping.
type Client struct {
	nodes      []adapter.Node
	nodeMap    map[string]adapter.Node
	httpClient *http.Client
	className  string
	distance   string
}

// DefaultNodes returns the 3-node Compose topology from deploy/weaviate.yml.
func DefaultNodes() []adapter.Node {
	return []adapter.Node{
		{Name: "node1", Addr: "http://127.0.0.1:8080", Container: "weaviate-node1", Sidecar: "weaviate-net1"},
		{Name: "node2", Addr: "http://127.0.0.1:8081", Container: "weaviate-node2", Sidecar: "weaviate-net2"},
		{Name: "node3", Addr: "http://127.0.0.1:8082", Container: "weaviate-node3", Sidecar: "weaviate-net3"},
	}
}

// New creates a Weaviate client pinned to the provided nodes.
func New(nodes []adapter.Node) *Client {
	if len(nodes) == 0 {
		nodes = DefaultNodes()
	}
	nm := make(map[string]adapter.Node, len(nodes))
	for _, n := range nodes {
		n.Addr = strings.TrimRight(n.Addr, "/")
		nm[n.Name] = n
	}
	return &Client{
		nodes:   nodes,
		nodeMap: nm,
		httpClient: &http.Client{
			Timeout: 15 * time.Second,
			Transport: &http.Transport{
				DisableKeepAlives: true,
				MaxIdleConns:      64,
			},
		},
	}
}

// KeyToUUID deterministically maps a uint64 key to an RFC 4122 UUID.
func KeyToUUID(id uint64) string {
	return fmt.Sprintf("00000000-0000-4000-8000-%012x", id)
}

// UUIDToKey reverses KeyToUUID back to a uint64 point ID.
func UUIDToKey(u string) (uint64, bool) {
	parts := strings.Split(strings.TrimSpace(u), "-")
	if len(parts) != 5 {
		return 0, false
	}
	v, err := strconv.ParseUint(parts[4], 16, 64)
	if err != nil {
		return 0, false
	}
	return v, true
}

func (c *Client) Nodes() []adapter.Node {
	out := make([]adapter.Node, len(c.nodes))
	copy(out, c.nodes)
	return out
}

func (c *Client) Close() error {
	c.httpClient.CloseIdleConnections()
	return nil
}

func (c *Client) nodeAddr(name string) string {
	if n, ok := c.nodeMap[name]; ok {
		return strings.TrimRight(n.Addr, "/")
	}
	return strings.TrimRight(c.nodes[0].Addr, "/")
}

func (c *Client) Version(ctx context.Context) (string, error) {
	var resp struct {
		Version string `json:"version"`
	}
	if err := c.doJSON(ctx, http.MethodGet, c.nodes[0].Addr+"/v1/meta", nil, &resp); err != nil {
		return "", err
	}
	return resp.Version, nil
}

func (c *Client) HealthCheck(ctx context.Context) error {
	for _, n := range c.nodes {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, n.Addr+"/v1/.well-known/ready", nil)
		if err != nil {
			return err
		}
		resp, err := c.httpClient.Do(req)
		if err != nil {
			return fmt.Errorf("%s ready: %w", n.Name, err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode >= 400 {
			return fmt.Errorf("%s ready status %d", n.Name, resp.StatusCode)
		}
	}
	return nil
}

func (c *Client) Setup(ctx context.Context, cfg adapter.CollectionConfig) error {
	if cfg.Name == "" || cfg.Dim <= 0 {
		return adapter.DefiniteError(fmt.Errorf("invalid collection config: %+v", cfg))
	}
	// Weaviate class names must start with an uppercase ASCII letter.
	className := capitalize(cfg.Name)
	c.className = className
	base := c.nodes[0].Addr

	_ = c.doJSON(ctx, http.MethodDelete, fmt.Sprintf("%s/v1/schema/%s", base, url.PathEscape(className)), nil, nil)

	rf := cfg.ReplicationFactor
	if rf <= 0 {
		rf = 3
	}
	delStrat := cfg.DeletionStrategy
	if delStrat == "" {
		delStrat = "TimeBasedResolution"
	}

	dist := "cosine"
	if strings.EqualFold(cfg.Distance, "dot") {
		dist = "dot"
	}
	c.distance = dist

	body := map[string]any{
		"class":           className,
		"vectorizer":      "none",
		"vectorIndexType": "hnsw",
		"vectorIndexConfig": map[string]any{
			"distance": dist,
		},
		"properties": []map[string]any{
			{"name": "rift_key", "dataType": []string{"int"}},
			{"name": "rift_rev", "dataType": []string{"int"}},
		},
		"replicationConfig": map[string]any{
			"factor":           rf,
			"asyncEnabled":     cfg.AsyncReplication,
			"deletionStrategy": delStrat,
		},
	}
	if cfg.ShardNumber > 0 {
		body["shardingConfig"] = map[string]any{
			"desiredCount": cfg.ShardNumber,
		}
	}
	return c.doJSON(ctx, http.MethodPost, base+"/v1/schema", body, nil)
}

func (c *Client) Upsert(ctx context.Context, p adapter.Point, w adapter.WriteOpts) error {
	if p.ID == 0 || len(p.Vector) == 0 {
		return adapter.DefiniteError(fmt.Errorf("invalid point id=%d", p.ID))
	}
	uuid := KeyToUUID(p.ID)
	q := url.Values{}
	if w.Consistency != "" {
		q.Set("consistency_level", strings.ToUpper(w.Consistency))
	}
	qs := ""
	if len(q) > 0 {
		qs = "?" + q.Encode()
	}

	payload := map[string]any{
		"class": c.className,
		"id":    uuid,
		"properties": map[string]any{
			"rift_key": int64(p.ID),
			"rift_rev": int64(p.Rev),
		},
		"vector": p.Vector,
	}

	// Try PUT /v1/objects/{class}/{id}; on 404 create via POST /v1/objects.
	putURL := fmt.Sprintf("%s/v1/objects/%s/%s%s", c.nodeAddr(w.Node), url.PathEscape(c.className), uuid, qs)
	status, err := c.doJSONWithStatus(ctx, http.MethodPut, putURL, payload, nil)
	if err == nil {
		return nil
	}
	if status == http.StatusNotFound {
		postURL := fmt.Sprintf("%s/v1/objects%s", c.nodeAddr(w.Node), qs)
		postStatus, postErr := c.doJSONWithStatus(ctx, http.MethodPost, postURL, payload, nil)
		if postErr == nil {
			return nil
		}
		// Concurrent creator race: retry PUT once.
		if postStatus == http.StatusUnprocessableEntity {
			_, retryErr := c.doJSONWithStatus(ctx, http.MethodPut, putURL, payload, nil)
			return retryErr
		}
		return postErr
	}
	return err
}

// UpsertBatch uploads points in chunks of 200 via POST /v1/batch/objects.
func (c *Client) UpsertBatch(ctx context.Context, pts []adapter.Point, w adapter.WriteOpts) error {
	if len(pts) == 0 {
		return nil
	}
	q := url.Values{}
	if w.Consistency != "" {
		q.Set("consistency_level", strings.ToUpper(w.Consistency))
	}
	qs := ""
	if len(q) > 0 {
		qs = "?" + q.Encode()
	}
	batchURL := fmt.Sprintf("%s/v1/batch/objects%s", c.nodeAddr(w.Node), qs)

	const chunkSize = 200
	for start := 0; start < len(pts); start += chunkSize {
		end := start + chunkSize
		if end > len(pts) {
			end = len(pts)
		}
		objs := make([]map[string]any, 0, end-start)
		for _, p := range pts[start:end] {
			if p.ID == 0 || len(p.Vector) == 0 {
				return adapter.DefiniteError(fmt.Errorf("invalid point id=%d", p.ID))
			}
			objs = append(objs, map[string]any{
				"class": c.className,
				"id":    KeyToUUID(p.ID),
				"properties": map[string]any{
					"rift_key": int64(p.ID),
					"rift_rev": int64(p.Rev),
				},
				"vector": p.Vector,
			})
		}
		body := map[string]any{"objects": objs}
		var results []struct {
			Result struct {
				Status string `json:"status"`
				Errors *struct {
					Error []struct {
						Message string `json:"message"`
					} `json:"error"`
				} `json:"errors"`
			} `json:"result"`
		}
		if err := c.doJSON(ctx, http.MethodPost, batchURL, body, &results); err != nil {
			return err
		}
		for _, res := range results {
			if res.Result.Errors != nil && len(res.Result.Errors.Error) > 0 {
				return fmt.Errorf("batch object error: %s", res.Result.Errors.Error[0].Message)
			}
		}
	}
	return nil
}

// Delete removes an object by deterministic UUID.
func (c *Client) Delete(ctx context.Context, id uint64, w adapter.WriteOpts) error {
	if id == 0 {
		return adapter.DefiniteError(fmt.Errorf("invalid delete id=0"))
	}
	uuid := KeyToUUID(id)
	q := url.Values{}
	if w.Consistency != "" {
		q.Set("consistency_level", strings.ToUpper(w.Consistency))
	}
	qs := ""
	if len(q) > 0 {
		qs = "?" + q.Encode()
	}
	delURL := fmt.Sprintf("%s/v1/objects/%s/%s%s", c.nodeAddr(w.Node), url.PathEscape(c.className), uuid, qs)
	status, err := c.doJSONWithStatus(ctx, http.MethodDelete, delURL, nil, nil)
	if status == http.StatusNotFound {
		return nil
	}
	return err
}

func (c *Client) Get(ctx context.Context, id uint64, r adapter.ReadOpts) (adapter.Point, bool, error) {
	uuid := KeyToUUID(id)
	q := url.Values{}
	q.Set("include", "vector")
	if r.Consistency != "" {
		q.Set("consistency_level", strings.ToUpper(r.Consistency))
	}
	getURL := fmt.Sprintf("%s/v1/objects/%s/%s?%s", c.nodeAddr(r.Node), url.PathEscape(c.className), uuid, q.Encode())
	var obj weaviateObject
	status, err := c.doJSONWithStatus(ctx, http.MethodGet, getURL, nil, &obj)
	if status == http.StatusNotFound {
		return adapter.Point{}, false, nil
	}
	if err != nil {
		return adapter.Point{}, false, err
	}
	return obj.toPoint(id), true, nil
}

func (c *Client) Search(ctx context.Context, qVec []float32, k int, s adapter.SearchOpts) ([]adapter.Hit, error) {
	vecJSON, _ := json.Marshal(qVec)
	gql := fmt.Sprintf(`{ Get { %s(nearVector: { vector: %s }, limit: %d) { rift_key rift_rev _additional { id distance } } } }`,
		c.className, string(vecJSON), k)
	body := map[string]any{"query": gql}

	var resp struct {
		Data struct {
			Get map[string][]struct {
				RiftKey    float64 `json:"rift_key"`
				RiftRev    float64 `json:"rift_rev"`
				Additional struct {
					ID       string  `json:"id"`
					Distance float32 `json:"distance"`
				} `json:"_additional"`
			} `json:"Get"`
		} `json:"data"`
		Errors []struct {
			Message string `json:"message"`
		} `json:"errors"`
	}
	if err := c.doJSON(ctx, http.MethodPost, c.nodeAddr(s.Node)+"/v1/graphql", body, &resp); err != nil {
		return nil, err
	}
	if len(resp.Errors) > 0 {
		return nil, fmt.Errorf("graphql error: %s", resp.Errors[0].Message)
	}
	rows := resp.Data.Get[c.className]
	hits := make([]adapter.Hit, 0, len(rows))
	for _, row := range rows {
		id := uint64(row.RiftKey)
		if id == 0 {
			if parsed, ok := UUIDToKey(row.Additional.ID); ok {
				id = parsed
			}
		}
		score := 1.0 - row.Additional.Distance
		if c.distance == "dot" {
			score = -row.Additional.Distance
		}
		hits = append(hits, adapter.Hit{
			ID:    id,
			Rev:   uint64(row.RiftRev),
			Score: score,
		})
	}
	return hits, nil
}

func (c *Client) Dump(ctx context.Context, node string) ([]adapter.Point, error) {
	var all []adapter.Point
	after := ""
	base := c.nodeAddr(node)

	for {
		q := url.Values{}
		q.Set("class", c.className)
		q.Set("limit", "500")
		q.Set("include", "vector")
		if after != "" {
			q.Set("after", after)
		}
		endpoint := fmt.Sprintf("%s/v1/objects?%s", base, q.Encode())
		var resp struct {
			Objects []weaviateObject `json:"objects"`
		}
		if err := c.doJSON(ctx, http.MethodGet, endpoint, nil, &resp); err != nil {
			return nil, err
		}
		if len(resp.Objects) == 0 {
			break
		}
		for _, o := range resp.Objects {
			id, _ := UUIDToKey(o.ID)
			all = append(all, o.toPoint(id))
		}
		if len(resp.Objects) < 500 {
			break
		}
		after = resp.Objects[len(resp.Objects)-1].ID
	}
	return all, nil
}

func (c *Client) DumpNodeLocal(ctx context.Context, node string, keys []uint64) ([]adapter.Point, error) {
	out := make([]adapter.Point, 0, len(keys))
	base := c.nodeAddr(node)
	for _, k := range keys {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		uuid := KeyToUUID(k)
		u := fmt.Sprintf("%s/v1/objects/%s/%s?node_name=%s", base, url.PathEscape(c.className), uuid, url.QueryEscape(node))
		var obj weaviateObject
		status, err := c.doJSONWithStatus(ctx, http.MethodGet, u, nil, &obj)
		if status == http.StatusNotFound {
			continue
		}
		if err != nil {
			// On multi-shard RF < N clusters a node does not host every shard.
			if strings.Contains(strings.ToLower(err.Error()), "does not exist locally") {
				continue
			}
			return nil, err
		}
		out = append(out, obj.toPoint(k))
	}
	return out, nil
}

// ReadStrongKeys reads each key using consistency_level=ALL (falling back to QUORUM,
// and to ONE on NoAutomatedResolution read-repair conflicts) with node failover.
func (c *Client) ReadStrongKeys(ctx context.Context, keys []uint64) ([]adapter.Point, error) {
	out := make([]adapter.Point, 0, len(keys))
	preferred := 0

	tryNodes := func(pathAndQuery string) (weaviateObject, int, error) {
		var lastErr error
		n := len(c.nodes)
		for off := 0; off < n; off++ {
			idx := (preferred + off) % n
			var obj weaviateObject
			status, err := c.doJSONWithStatus(ctx, http.MethodGet, c.nodes[idx].Addr+pathAndQuery, nil, &obj)
			if err == nil || status == http.StatusNotFound {
				preferred = idx
				return obj, status, nil
			}
			lastErr = err
		}
		return weaviateObject{}, 0, lastErr
	}

	isConflictErr := func(err error) bool {
		if err == nil {
			return false
		}
		lower := strings.ToLower(err.Error())
		return strings.Contains(lower, "read repair error") || strings.Contains(lower, "conflict")
	}

	for _, k := range keys {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		uuid := KeyToUUID(k)
		basePath := fmt.Sprintf("/v1/objects/%s/%s?include=vector&consistency_level=", url.PathEscape(c.className), uuid)
		obj, status, err := tryNodes(basePath + "ALL")
		if status == http.StatusNotFound {
			continue
		}
		if err != nil {
			obj, status, err = tryNodes(basePath + "QUORUM")
			if status == http.StatusNotFound {
				continue
			}
			if err != nil {
				if isConflictErr(err) {
					obj1, status1, err1 := tryNodes(basePath + "ONE")
					if err1 != nil {
						return nil, err1
					}
					if status1 != http.StatusNotFound {
						out = append(out, obj1.toPoint(k))
					}
					continue
				}
				return nil, err
			}
		}
		out = append(out, obj.toPoint(k))
	}
	return out, nil
}

func (c *Client) LeaderNode(ctx context.Context) (string, error) {
	// Weaviate data objects are leaderless (claim W1); return first healthy node.
	for _, n := range c.nodes {
		var resp struct {
			Nodes []struct {
				Name   string `json:"name"`
				Status string `json:"status"`
			} `json:"nodes"`
		}
		if err := c.doJSON(ctx, http.MethodGet, n.Addr+"/v1/nodes", nil, &resp); err == nil {
			for _, nd := range resp.Nodes {
				if nd.Status == "HEALTHY" {
					return nd.Name, nil
				}
			}
		}
	}
	return c.nodes[0].Name, nil
}

func (c *Client) shardPlacements(ctx context.Context) (map[string][]string, error) {
	var nodesResp struct {
		Nodes []struct {
			Name   string `json:"name"`
			Shards []struct {
				Name  string `json:"name"`
				Class string `json:"class"`
			} `json:"shards"`
		} `json:"nodes"`
	}
	var lastErr error
	for _, n := range c.nodes {
		if err := c.doJSON(ctx, http.MethodGet, n.Addr+"/v1/nodes?output=verbose", nil, &nodesResp); err == nil {
			byShard := make(map[string][]string)
			for _, nd := range nodesResp.Nodes {
				for _, sh := range nd.Shards {
					if strings.EqualFold(sh.Class, c.className) {
						byShard[sh.Name] = append(byShard[sh.Name], nd.Name)
					}
				}
			}
			return byShard, nil
		} else {
			lastErr = err
		}
	}
	return nil, lastErr
}

func (c *Client) MoveShardOrReplica(ctx context.Context, fromNode, toNode string) error {
	placements, err := c.shardPlacements(ctx)
	if err != nil {
		return err
	}
	var fallbackShard string
	var chosenShard string
	for shName, holders := range placements {
		hasFrom, hasTo := false, false
		for _, h := range holders {
			if h == fromNode {
				hasFrom = true
			}
			if h == toNode {
				hasTo = true
			}
		}
		if hasFrom {
			if fallbackShard == "" {
				fallbackShard = shName
			}
			if !hasTo {
				chosenShard = shName
				break
			}
		}
	}
	if chosenShard == "" {
		chosenShard = fallbackShard
	}
	if chosenShard == "" {
		return fmt.Errorf("no shard found on %s for class %s", fromNode, c.className)
	}
	body := map[string]any{
		"sourceNode": fromNode,
		"targetNode": toNode,
		"collection": c.className,
		"shard":      chosenShard,
		"type":       "MOVE",
	}
	return c.doJSON(ctx, http.MethodPost, c.nodeAddr(fromNode)+"/v1/replication/replicate", body, nil)
}

// ShardHolders returns node names that currently hold at least one shard for the active class.
func (c *Client) ShardHolders(ctx context.Context) ([]string, error) {
	placements, err := c.shardPlacements(ctx)
	if err != nil {
		return nil, err
	}
	seen := make(map[string]bool)
	var holders []string
	for _, n := range c.nodes {
		for _, ndList := range placements {
			for _, h := range ndList {
				if h == n.Name && !seen[n.Name] {
					seen[n.Name] = true
					holders = append(holders, n.Name)
				}
			}
		}
	}
	return holders, nil
}

// FindMovePair selects a Weaviate (fromNode, toNode) pair where at least one shard is held by fromNode and absent on toNode.
func (c *Client) FindMovePair(ctx context.Context) (string, string, error) {
	placements, err := c.shardPlacements(ctx)
	if err != nil {
		return "", "", err
	}
	if len(placements) == 0 {
		return "", "", fmt.Errorf("no shards found for class %s", c.className)
	}
	for _, holders := range placements {
		if len(holders) == 0 {
			continue
		}
		holderSet := make(map[string]bool, len(holders))
		for _, h := range holders {
			holderSet[h] = true
		}
		for _, n := range c.nodes {
			if !holderSet[n.Name] {
				return holders[0], n.Name, nil
			}
		}
	}
	// Fallback only when every node holds every shard.
	holders, _ := c.ShardHolders(ctx)
	if len(holders) > 0 {
		for _, n := range c.nodes {
			if n.Name != holders[0] {
				return holders[0], n.Name, nil
			}
		}
	}
	return "", "", fmt.Errorf("cannot find distinct move pair for class %s", c.className)
}

// WaitForActiveTransfer polls Weaviate's replication endpoint for an active transfer.
func (c *Client) WaitForActiveTransfer(ctx context.Context, timeout time.Duration) (bool, error) {
	deadline := time.Now().Add(timeout)
	for {
		for _, n := range c.nodes {
			var ops []struct {
				Status struct {
					State string `json:"state"`
				} `json:"status"`
			}
			err := c.doJSON(ctx, http.MethodGet, n.Addr+"/v1/replication/replicate/list", nil, &ops)
			if err == nil {
				for _, op := range ops {
					st := strings.ToUpper(op.Status.State)
					if st == "HYDRATING" || st == "SYNCING" || st == "FINALIZING" {
						return true, nil
					}
				}
			}
		}
		if time.Now().After(deadline) {
			return false, nil
		}
		select {
		case <-ctx.Done():
			return false, ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
}

func (c *Client) doJSON(ctx context.Context, method, rawURL string, reqBody any, out any) error {
	_, err := c.doJSONWithStatus(ctx, method, rawURL, reqBody, out)
	return err
}

func (c *Client) doJSONWithStatus(ctx context.Context, method, rawURL string, reqBody any, out any) (int, error) {
	var bodyReader io.Reader
	if reqBody != nil {
		b, err := json.Marshal(reqBody)
		if err != nil {
			return 0, adapter.DefiniteError(err)
		}
		bodyReader = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, rawURL, bodyReader)
	if err != nil {
		return 0, adapter.DefiniteError(err)
	}
	if reqBody != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()

	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return resp.StatusCode, err
	}
	if resp.StatusCode >= 400 {
		return resp.StatusCode, adapter.ClassifyHTTPError(resp.StatusCode, raw)
	}
	if out != nil && len(raw) > 0 {
		if err := json.Unmarshal(raw, out); err != nil {
			return resp.StatusCode, fmt.Errorf("decode %s: %w", rawURL, err)
		}
	}
	return resp.StatusCode, nil
}

type weaviateObject struct {
	ID         string         `json:"id"`
	Properties map[string]any `json:"properties"`
	Vector     []float32      `json:"vector"`
}

func (o weaviateObject) toPoint(fallbackID uint64) adapter.Point {
	id := fallbackID
	var rev uint64
	if o.Properties != nil {
		if rk, ok := o.Properties["rift_key"].(float64); ok && rk > 0 {
			id = uint64(rk)
		}
		if rr, ok := o.Properties["rift_rev"].(float64); ok && rr > 0 {
			rev = uint64(rr)
		}
	}
	if id == 0 {
		if parsed, ok := UUIDToKey(o.ID); ok {
			id = parsed
		}
	}
	return adapter.Point{
		ID:     id,
		Rev:    rev,
		Vector: o.Vector,
	}
}

func capitalize(s string) string {
	if s == "" {
		return "RiftCollection"
	}
	return strings.ToUpper(s[:1]) + s[1:]
}
