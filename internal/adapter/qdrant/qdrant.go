package qdrant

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
// over Qdrant's REST API with explicit pinned-node routing.
type Client struct {
	nodes          []adapter.Node
	nodeMap        map[string]adapter.Node
	httpClient     *http.Client
	collectionName string
}

// DefaultNodes returns the 3-node Compose topology from deploy/qdrant.yml.
func DefaultNodes() []adapter.Node {
	return []adapter.Node{
		{Name: "qdrant-node1", Addr: "http://127.0.0.1:6333", Container: "qdrant-node1", Sidecar: "qdrant-net1"},
		{Name: "qdrant-node2", Addr: "http://127.0.0.1:6343", Container: "qdrant-node2", Sidecar: "qdrant-net2"},
		{Name: "qdrant-node3", Addr: "http://127.0.0.1:6353", Container: "qdrant-node3", Sidecar: "qdrant-net3"},
	}
}

// New creates a Qdrant REST adapter pinned to the provided nodes.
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
	if err := c.doJSON(ctx, http.MethodGet, c.nodes[0].Addr+"/", nil, &resp); err != nil {
		return "", err
	}
	return resp.Version, nil
}

func (c *Client) HealthCheck(ctx context.Context) error {
	for _, n := range c.nodes {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, n.Addr+"/readyz", nil)
		if err != nil {
			return err
		}
		resp, err := c.httpClient.Do(req)
		if err != nil {
			return fmt.Errorf("%s readyz: %w", n.Name, err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode >= 400 {
			return fmt.Errorf("%s readyz status %d", n.Name, resp.StatusCode)
		}
	}
	return nil
}

func (c *Client) Setup(ctx context.Context, cfg adapter.CollectionConfig) error {
	if cfg.Name == "" || cfg.Dim <= 0 {
		return adapter.DefiniteError(fmt.Errorf("invalid collection config: %+v", cfg))
	}
	c.collectionName = cfg.Name
	base := c.nodes[0].Addr

	// Best-effort clean slate.
	_ = c.doJSON(ctx, http.MethodDelete, fmt.Sprintf("%s/collections/%s", base, url.PathEscape(cfg.Name)), nil, nil)

	dist := "Cosine"
	if strings.EqualFold(cfg.Distance, "dot") {
		dist = "Dot"
	} else if strings.EqualFold(cfg.Distance, "euclid") {
		dist = "Euclid"
	}

	rf := cfg.ReplicationFactor
	if rf <= 0 {
		rf = 3
	}
	sn := cfg.ShardNumber
	if sn <= 0 {
		sn = 1
	}
	wcf := cfg.WriteConsistencyFactor
	if wcf <= 0 {
		wcf = 1
	}

	body := map[string]any{
		"vectors": map[string]any{
			"size":     cfg.Dim,
			"distance": dist,
		},
		"shard_number":             sn,
		"replication_factor":       rf,
		"write_consistency_factor": wcf,
	}
	var out map[string]any
	if err := c.doJSON(ctx, http.MethodPut, fmt.Sprintf("%s/collections/%s", base, url.PathEscape(cfg.Name)), body, &out); err != nil {
		return err
	}
	return nil
}

func (c *Client) Upsert(ctx context.Context, p adapter.Point, w adapter.WriteOpts) error {
	if p.ID == 0 || len(p.Vector) == 0 {
		return adapter.DefiniteError(fmt.Errorf("invalid point id=%d", p.ID))
	}
	q := url.Values{}
	q.Set("wait", strconv.FormatBool(w.Wait))
	if w.Ordering != "" {
		q.Set("ordering", strings.ToLower(w.Ordering))
	}
	endpoint := fmt.Sprintf("%s/collections/%s/points?%s",
		c.nodeAddr(w.Node), url.PathEscape(c.collectionName), q.Encode())

	body := map[string]any{
		"points": []map[string]any{
			{
				"id":     p.ID,
				"vector": p.Vector,
				"payload": map[string]any{
					"rift_key": p.ID,
					"rift_rev": p.Rev,
				},
			},
		},
	}
	return c.doJSON(ctx, http.MethodPut, endpoint, body, nil)
}

// UpsertBatch uploads points in chunks of 200 using Qdrant's batch points endpoint.
func (c *Client) UpsertBatch(ctx context.Context, pts []adapter.Point, w adapter.WriteOpts) error {
	if len(pts) == 0 {
		return nil
	}
	q := url.Values{}
	q.Set("wait", strconv.FormatBool(w.Wait))
	if w.Ordering != "" {
		q.Set("ordering", strings.ToLower(w.Ordering))
	}
	endpoint := fmt.Sprintf("%s/collections/%s/points?%s",
		c.nodeAddr(w.Node), url.PathEscape(c.collectionName), q.Encode())

	const chunkSize = 200
	for start := 0; start < len(pts); start += chunkSize {
		end := start + chunkSize
		if end > len(pts) {
			end = len(pts)
		}
		batch := make([]map[string]any, 0, end-start)
		for _, p := range pts[start:end] {
			if p.ID == 0 || len(p.Vector) == 0 {
				return adapter.DefiniteError(fmt.Errorf("invalid point id=%d", p.ID))
			}
			batch = append(batch, map[string]any{
				"id":     p.ID,
				"vector": p.Vector,
				"payload": map[string]any{
					"rift_key": p.ID,
					"rift_rev": p.Rev,
				},
			})
		}
		body := map[string]any{"points": batch}
		if err := c.doJSON(ctx, http.MethodPut, endpoint, body, nil); err != nil {
			return err
		}
	}
	return nil
}

func (c *Client) Delete(ctx context.Context, id uint64, w adapter.WriteOpts) error {
	if id == 0 {
		return adapter.DefiniteError(fmt.Errorf("invalid delete id=0"))
	}
	q := url.Values{}
	q.Set("wait", strconv.FormatBool(w.Wait))
	if w.Ordering != "" {
		q.Set("ordering", strings.ToLower(w.Ordering))
	}
	endpoint := fmt.Sprintf("%s/collections/%s/points/delete?%s",
		c.nodeAddr(w.Node), url.PathEscape(c.collectionName), q.Encode())
	body := map[string]any{
		"points": []uint64{id},
	}
	return c.doJSON(ctx, http.MethodPost, endpoint, body, nil)
}

func (c *Client) Get(ctx context.Context, id uint64, r adapter.ReadOpts) (adapter.Point, bool, error) {
	q := url.Values{}
	if r.Consistency != "" {
		q.Set("consistency", strings.ToLower(r.Consistency))
	}
	endpoint := fmt.Sprintf("%s/collections/%s/points", c.nodeAddr(r.Node), url.PathEscape(c.collectionName))
	if len(q) > 0 {
		endpoint += "?" + q.Encode()
	}
	body := map[string]any{
		"ids":          []uint64{id},
		"with_payload": true,
		"with_vector":  true,
	}
	var resp struct {
		Result []qdrantPoint `json:"result"`
	}
	if err := c.doJSON(ctx, http.MethodPost, endpoint, body, &resp); err != nil {
		return adapter.Point{}, false, err
	}
	if len(resp.Result) == 0 {
		return adapter.Point{}, false, nil
	}
	pt := resp.Result[0].toPoint()
	return pt, true, nil
}

func (c *Client) Search(ctx context.Context, qVec []float32, k int, s adapter.SearchOpts) ([]adapter.Hit, error) {
	q := url.Values{}
	if s.Consistency != "" {
		q.Set("consistency", strings.ToLower(s.Consistency))
	}
	endpoint := fmt.Sprintf("%s/collections/%s/points/search", c.nodeAddr(s.Node), url.PathEscape(c.collectionName))
	if len(q) > 0 {
		endpoint += "?" + q.Encode()
	}
	body := map[string]any{
		"vector":       qVec,
		"limit":        k,
		"with_payload": true,
	}
	if s.Exact {
		body["params"] = map[string]any{"exact": true}
	}
	var resp struct {
		Result []struct {
			ID      uint64         `json:"id"`
			Score   float32        `json:"score"`
			Payload map[string]any `json:"payload"`
		} `json:"result"`
	}
	if err := c.doJSON(ctx, http.MethodPost, endpoint, body, &resp); err != nil {
		return nil, err
	}
	hits := make([]adapter.Hit, 0, len(resp.Result))
	for _, r := range resp.Result {
		hits = append(hits, adapter.Hit{
			ID:    r.ID,
			Rev:   extractRev(r.Payload),
			Score: r.Score,
		})
	}
	return hits, nil
}

func (c *Client) Dump(ctx context.Context, node string) ([]adapter.Point, error) {
	return c.scrollAll(ctx, node, "majority")
}

func (c *Client) DumpNodeLocal(ctx context.Context, node string, keys []uint64) ([]adapter.Point, error) {
	if len(keys) == 0 {
		return nil, nil
	}
	endpoint := fmt.Sprintf("%s/collections/%s/points?consistency=1", c.nodeAddr(node), url.PathEscape(c.collectionName))
	const chunkSize = 500
	out := make([]adapter.Point, 0, len(keys))
	for start := 0; start < len(keys); start += chunkSize {
		end := start + chunkSize
		if end > len(keys) {
			end = len(keys)
		}
		body := map[string]any{
			"ids":          keys[start:end],
			"with_payload": true,
			"with_vector":  false,
		}
		var resp struct {
			Result []qdrantPoint `json:"result"`
		}
		if err := c.doJSON(ctx, http.MethodPost, endpoint, body, &resp); err != nil {
			return nil, err
		}
		for _, rp := range resp.Result {
			out = append(out, rp.toPoint())
		}
	}
	return out, nil
}

func (c *Client) scrollAll(ctx context.Context, node, consistency string) ([]adapter.Point, error) {
	var all []adapter.Point
	seen := make(map[uint64]bool)
	var nextOffset any
	var maxSeenID uint64

	for {
		q := url.Values{}
		if consistency != "" {
			q.Set("consistency", consistency)
		}
		endpoint := fmt.Sprintf("%s/collections/%s/points/scroll?%s",
			c.nodeAddr(node), url.PathEscape(c.collectionName), q.Encode())
		body := map[string]any{
			"limit":        500,
			"with_payload": true,
			"with_vector":  true,
		}
		if nextOffset != nil {
			body["offset"] = nextOffset
		}
		var resp struct {
			Result struct {
				Points         []qdrantPoint `json:"points"`
				NextPageOffset any           `json:"next_page_offset"`
			} `json:"result"`
		}
		if err := c.doJSON(ctx, http.MethodPost, endpoint, body, &resp); err != nil {
			return nil, err
		}
		if len(resp.Result.Points) == 0 {
			break
		}
		added := 0
		for _, rp := range resp.Result.Points {
			pt := rp.toPoint()
			if !seen[pt.ID] {
				seen[pt.ID] = true
				all = append(all, pt)
				added++
			}
			if pt.ID > maxSeenID {
				maxSeenID = pt.ID
			}
		}
		if resp.Result.NextPageOffset != nil {
			nextOffset = resp.Result.NextPageOffset
			continue
		}
		// Qdrant may return NextPageOffset == nil on a short page if consistency filtering
		// trimmed entries; probe once past maxSeenID+1 and only stop when 0 points return.
		if added == 0 {
			break
		}
		nextOffset = maxSeenID + 1
	}
	return all, nil
}

// LeaderNode queries GET /cluster to determine the current Raft leader node name.
func (c *Client) LeaderNode(ctx context.Context) (string, error) {
	for _, n := range c.nodes {
		var resp struct {
			Result struct {
				Peers map[string]struct {
					URI string `json:"uri"`
				} `json:"peers"`
				RaftInfo struct {
					Leader uint64 `json:"leader"`
				} `json:"raft_info"`
			} `json:"result"`
		}
		if err := c.doJSON(ctx, http.MethodGet, n.Addr+"/cluster", nil, &resp); err != nil {
			continue
		}
		leaderKey := strconv.FormatUint(resp.Result.RaftInfo.Leader, 10)
		if p, ok := resp.Result.Peers[leaderKey]; ok {
			for _, node := range c.nodes {
				if strings.Contains(p.URI, node.Name) {
					return node.Name, nil
				}
			}
		}
	}
	return "", fmt.Errorf("could not resolve Qdrant Raft leader")
}

// MoveShardOrReplica moves the first active shard from fromNode to toNode.
func (c *Client) MoveShardOrReplica(ctx context.Context, fromNode, toNode string) error {
	var clusterResp struct {
		Result struct {
			PeerID uint64 `json:"peer_id"`
		} `json:"result"`
	}
	if err := c.doJSON(ctx, http.MethodGet, c.nodeAddr(fromNode)+"/cluster", nil, &clusterResp); err != nil {
		return err
	}
	fromPeerID := clusterResp.Result.PeerID

	var toClusterResp struct {
		Result struct {
			PeerID uint64 `json:"peer_id"`
		} `json:"result"`
	}
	if err := c.doJSON(ctx, http.MethodGet, c.nodeAddr(toNode)+"/cluster", nil, &toClusterResp); err != nil {
		return err
	}
	toPeerID := toClusterResp.Result.PeerID

	var colResp struct {
		Result struct {
			LocalShards []struct {
				ShardID uint64 `json:"shard_id"`
			} `json:"local_shards"`
		} `json:"result"`
	}
	if err := c.doJSON(ctx, http.MethodGet,
		fmt.Sprintf("%s/collections/%s/cluster", c.nodeAddr(fromNode), url.PathEscape(c.collectionName)),
		nil, &colResp); err != nil {
		return err
	}
	if len(colResp.Result.LocalShards) == 0 {
		return fmt.Errorf("no local shards found on %s for %s", fromNode, c.collectionName)
	}
	shardID := colResp.Result.LocalShards[0].ShardID

	body := map[string]any{
		"move_shard": map[string]any{
			"shard_id":     shardID,
			"from_peer_id": fromPeerID,
			"to_peer_id":   toPeerID,
		},
	}
	return c.doJSON(ctx, http.MethodPost,
		fmt.Sprintf("%s/collections/%s/cluster", c.nodeAddr(fromNode), url.PathEscape(c.collectionName)),
		body, nil)
}

// ShardHolders returns the configured nodes that currently host at least one local shard.
func (c *Client) ShardHolders(ctx context.Context) ([]string, error) {
	var holders []string
	var lastErr error
	for _, n := range c.nodes {
		var colResp struct {
			Result struct {
				LocalShards []struct {
					ShardID uint64 `json:"shard_id"`
				} `json:"local_shards"`
			} `json:"result"`
		}
		err := c.doJSON(ctx, http.MethodGet,
			fmt.Sprintf("%s/collections/%s/cluster", n.Addr, url.PathEscape(c.collectionName)),
			nil, &colResp)
		if err != nil {
			lastErr = err
			continue
		}
		if len(colResp.Result.LocalShards) > 0 {
			holders = append(holders, n.Name)
		}
	}
	if len(holders) == 0 && lastErr != nil {
		return nil, lastErr
	}
	return holders, nil
}

// FindMovePair selects a node currently holding a shard and a reachable peer without it.
func (c *Client) FindMovePair(ctx context.Context) (string, string, error) {
	holders, err := c.ShardHolders(ctx)
	if err != nil {
		return "", "", err
	}
	if len(holders) == 0 {
		return "", "", fmt.Errorf("no shard holders found for %s", c.collectionName)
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
	if len(c.nodes) > 1 {
		for _, n := range c.nodes {
			if n.Name != holders[0] {
				return holders[0], n.Name, nil
			}
		}
	}
	return "", "", fmt.Errorf("cannot find distinct move target from %s", holders[0])
}

// WaitForActiveTransfer polls Qdrant cluster state until shard_transfers is non-empty or timeout expires.
func (c *Client) WaitForActiveTransfer(ctx context.Context, timeout time.Duration) (bool, error) {
	deadline := time.Now().Add(timeout)
	for {
		for _, n := range c.nodes {
			var colResp struct {
				Result struct {
					ShardTransfers []any `json:"shard_transfers"`
				} `json:"result"`
			}
			err := c.doJSON(ctx, http.MethodGet,
				fmt.Sprintf("%s/collections/%s/cluster", n.Addr, url.PathEscape(c.collectionName)),
				nil, &colResp)
			if err == nil && len(colResp.Result.ShardTransfers) > 0 {
				return true, nil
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
	var bodyReader io.Reader
	if reqBody != nil {
		b, err := json.Marshal(reqBody)
		if err != nil {
			return adapter.DefiniteError(err)
		}
		bodyReader = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, rawURL, bodyReader)
	if err != nil {
		return adapter.DefiniteError(err)
	}
	if reqBody != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		// Network/timeout errors are indeterminate.
		return err
	}
	defer resp.Body.Close()

	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	if resp.StatusCode >= 400 {
		return adapter.ClassifyHTTPError(resp.StatusCode, raw)
	}
	if out != nil && len(raw) > 0 {
		if err := json.Unmarshal(raw, out); err != nil {
			return fmt.Errorf("decode %s: %w", rawURL, err)
		}
	}
	return nil
}

type qdrantPoint struct {
	ID      uint64         `json:"id"`
	Payload map[string]any `json:"payload"`
	Vector  []float32      `json:"vector"`
}

func (p qdrantPoint) toPoint() adapter.Point {
	return adapter.Point{
		ID:     p.ID,
		Rev:    extractRev(p.Payload),
		Vector: p.Vector,
	}
}

func extractRev(payload map[string]any) uint64 {
	if payload == nil {
		return 0
	}
	v, ok := payload["rift_rev"]
	if !ok || v == nil {
		return 0
	}
	switch n := v.(type) {
	case float64:
		if n < 0 {
			return 0
		}
		return uint64(n)
	case int64:
		if n < 0 {
			return 0
		}
		return uint64(n)
	case uint64:
		return n
	default:
		return 0
	}
}
