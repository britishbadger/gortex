package server

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/zzet/gortex/internal/graph"
	"github.com/zzet/gortex/internal/graph/store_sqlite"
	"github.com/zzet/gortex/internal/graphview"
	"go.uber.org/zap"
)

const (
	constellationNodeLimit = 1600
	constellationEdgeLimit = 3000
	graphPreviewCacheLimit = 4
)

// graphPreviewTTL bounds how long a built preview serves as fresh. A live
// daemon mutates the store constantly, so revision-pinned caching never
// hits; the TTL plus stale-while-rebuilding keeps the endpoint cheap there.
// A var so tests can expire entries immediately.
var graphPreviewTTL = 60 * time.Second

type graphPreviewNode struct {
	ID     string         `json:"id"`
	Name   string         `json:"name"`
	Kind   graph.NodeKind `json:"kind"`
	File   string         `json:"file_path,omitempty"`
	Repo   string         `json:"repo_prefix,omitempty"`
	Line   int            `json:"start_line,omitempty"`
	Degree int            `json:"degree"`
}

type constellationNode struct {
	graphPreviewNode
	X int `json:"x"`
	Y int `json:"y"`
}

// Edges contain source index, target index and a cross-repository flag (0/1).
type constellationEdge [3]int

const (
	previewCross = 1 << iota
	previewCall
)

type constellationSnapshot struct {
	Nodes      []constellationNode `json:"nodes"`
	Edges      []constellationEdge `json:"edges"`
	TotalNodes int                 `json:"total_nodes"`
	TotalEdges int                 `json:"total_edges"`
	View       *BaseScopedRider    `json:"view,omitempty"`
}

type graphPreviewEntry struct {
	key     string
	builtAt time.Time
	body    []byte
	etag    string
	// stale records that the build detected the corpus moving under it. A stale
	// entry still serves while a rebuild runs, but must never answer as fresh
	// (ETag/304) afterward.
	stale bool
}

type graphPreviewCache struct {
	mu      sync.Mutex
	entries []graphPreviewEntry
	once    sync.Once
	build   chan struct{}
}

func (c *graphPreviewCache) lookup(key string) (graphPreviewEntry, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for i := range c.entries {
		if c.entries[i].key == key {
			return c.entries[i], true
		}
	}
	return graphPreviewEntry{}, false
}

func (c *graphPreviewCache) remember(entry graphPreviewEntry) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.entries = slices.DeleteFunc(c.entries, func(old graphPreviewEntry) bool { return old.key == entry.key })
	if len(c.entries) == graphPreviewCacheLimit {
		c.entries = slices.Delete(c.entries, 0, 1)
	}
	c.entries = append(c.entries, entry)
}

func (h *Handler) handleConstellation(w http.ResponseWriter, r *http.Request) {
	h.handleGraphPreview(w, r, false)
}

func (h *Handler) handleGraph3D(w http.ResponseWriter, r *http.Request) {
	h.handleGraphPreview(w, r, true)
}

func (h *Handler) handleGraphPreview(w http.ResponseWriter, r *http.Request, threeD bool) {
	q := r.URL.Query()
	if len(r.URL.RawQuery) > 16384 || len(q["repo"]) > 256 || len(q["kind"]) > 64 || len(q["exclude_repo"]) > 256 {
		WriteJSONError(w, http.StatusBadRequest, "Graph preview filters exceed their limits")
		return
	}
	// Individual values are short identifiers; an oversized one is an abuse of
	// the endpoint, not a filter.
	for _, values := range [][]string{q["repo"], q["kind"], q["exclude_repo"]} {
		for _, v := range values {
			if len(v) > 255 {
				WriteJSONError(w, http.StatusBadRequest, "Graph preview filters exceed their limits")
				return
			}
		}
	}
	repos, err := h.resolveRepoFilter(strings.TrimSpace(q.Get("project")), "")
	if err != nil {
		WriteJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	for _, repo := range q["repo"] {
		if repo = strings.TrimSpace(repo); repo != "" {
			if repos == nil {
				repos = make(map[string]struct{})
			}
			repos[repo] = struct{}{}
		}
	}
	kinds := make(map[string]bool)
	for _, kind := range q["kind"] {
		if kind = strings.TrimSpace(kind); kind != "" {
			kinds[kind] = true
		}
	}
	// Exclusions express a wide selection within the wire limits: the corpus
	// minus the named repositories, still ranked inside that scope.
	excludes := make(map[string]struct{})
	for _, repo := range q["exclude_repo"] {
		if repo = strings.TrimSpace(repo); repo != "" {
			excludes[repo] = struct{}{}
		}
	}
	scope := store_sqlite.GraphPreviewScope{
		Repos:        slices.Sorted(maps.Keys(repos)),
		NodeKinds:    slices.Sorted(maps.Keys(kinds)),
		ExcludeRepos: slices.Sorted(maps.Keys(excludes)),
	}
	// A cache key records resolved scope (rather than a potentially changed
	// project configuration) and the request's view selector for the rider.
	keyJSON, _ := json.Marshal([5]any{threeD, repos, kinds, excludes, requestViewCWD(r)})
	key := string(keyJSON)
	var prefix string
	if len(repos) == 1 {
		for repo := range repos {
			prefix = repo
		}
	}
	read := h.beginBaseRead(r, prefix, graphview.CapSyntaxGraph, graphview.CapResolutionLocal)
	defer read.release()
	c := &h.graphPreview
	// The store mutates constantly on a live daemon, so a revision-pinned cache
	// never hits. Freshness and rebuild eligibility are separate windows over
	// the same TTL: a fresh entry answers with its ETag; an expired or
	// stale-flagged entry within the TTL still answers (flagged stale, never
	// 304) instead of rebuilding — otherwise a daemon that writes during every
	// build would run rank queries back-to-back. Only past the TTL does a
	// request rebuild.
	fresh := func(entry graphPreviewEntry) bool {
		return !entry.stale && time.Since(entry.builtAt) < graphPreviewTTL && read.pin.ValidateCurrent() != graphview.ErrBaseCorpusChanged
	}
	if entry, ok := c.lookup(key); ok {
		if fresh(entry) {
			writeGraphPreview(w, r, entry, false)
			return
		}
		if time.Since(entry.builtAt) < graphPreviewTTL {
			writeGraphPreview(w, r, entry, true)
			return
		}
	}
	c.once.Do(func() { c.build = make(chan struct{}, 1) })
	select {
	case c.build <- struct{}{}:
		defer func() { <-c.build }()
	case <-r.Context().Done():
		return
	default:
		if entry, ok := c.lookup(key); ok {
			writeGraphPreview(w, r, entry, true)
		} else {
			WriteJSONError(w, http.StatusServiceUnavailable, "Graph preview is being prepared; retry shortly")
		}
		return
	}
	revision, hasRevision := h.graph.(interface{ MutationRevision() uint64 })
	var start uint64
	if hasRevision {
		start = revision.MutationRevision()
	}
	// Call flags are cheap per row and both consumers use them: the 3D scene
	// highlights calls, and the web UI derives its edge kinds from them.
	corpus, err := readGraphPreview(r.Context(), h.graph, scope, threeD)
	var snapshot any
	var view **BaseScopedRider
	if err == nil {
		if threeD {
			scene := buildGraph3D(r.Context(), corpus, repos, kinds)
			snapshot, view = &scene, &scene.View
		} else {
			preview := selectConstellation(r.Context(), corpus, repos, kinds)
			snapshot, view = &preview, &preview.View
		}
	}
	if r.Context().Err() != nil {
		return
	}
	if err != nil {
		h.logger.Warn("graph preview read failed", zap.Error(err))
		WriteJSONError(w, http.StatusInternalServerError, "Graph preview could not be read")
		return
	}
	*view = read.close()
	// A mid-build move is detected two ways: the base-corpus pin witness, and
	// the store's mutation revision compared across the build (the pin has no
	// owner witness for unscoped or multi-repo reads). SQLite reads both
	// projections in one transaction, so a moved corpus yields an old but
	// internally consistent snapshot; the TTL bounds how long it can serve.
	// A generic two-pass reader has no snapshot guarantee — its changed build
	// is served once, never cached.
	changed := (hasRevision && revision.MutationRevision() != start) || (*view != nil && (*view).BaseChanged)
	_, snapshotSafe := h.graph.(graphPreviewReader)
	body, err := json.Marshal(snapshot)
	if err != nil {
		WriteJSONError(w, http.StatusInternalServerError, "Graph preview encoding failed")
		return
	}
	entry := graphPreviewEntry{key: key, builtAt: time.Now(), body: body, etag: fmt.Sprintf(`"%x"`, sha256.Sum256(body)), stale: changed}
	if snapshotSafe || !changed {
		c.remember(entry)
	}
	writeGraphPreview(w, r, entry, changed)
}

func writeGraphPreview(w http.ResponseWriter, r *http.Request, entry graphPreviewEntry, stale bool) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Add("Access-Control-Expose-Headers", "X-Gortex-Snapshot-Stale")
	if stale {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Gortex-Snapshot-Stale", "true")
	} else {
		w.Header().Set("Cache-Control", "private, no-cache")
		w.Header().Set("ETag", entry.etag)
		for _, tag := range strings.Split(r.Header.Get("If-None-Match"), ",") {
			tag = strings.TrimPrefix(strings.TrimSpace(tag), "W/")
			if tag == entry.etag || tag == "*" {
				w.WriteHeader(http.StatusNotModified)
				return
			}
		}
	}
	_, _ = w.Write(entry.body)
}

type graphPreviewReader interface {
	ReadGraphPreview(context.Context, store_sqlite.GraphPreviewScope, bool, func(int, int), func(graph.Node), func(string, string, int)) error
}

// graphPreviewTopReader is the bounded unscoped build: SQL ranks nodes by
// corpus degree, hydrates the best, and reads only edges between them, so an
// unscoped preview costs O(topN) memory instead of O(corpus). perRepoLimit > 0
// selects each repository's own top nodes (the 3D scene's groups).
type graphPreviewTopReader interface {
	ReadGraphPreviewTop(context.Context, store_sqlite.GraphPreviewScope, bool, int, int, func(int, int), func(graph.Node, int), func(string, string, int)) error
}

type graphPreviewCorpus struct {
	nodes []graphPreviewNode
	edges []constellationEdge
	// totalNodes is the store's corpus (or scope) count, known before selection
	// caps the working set. Zero means "the slice is the whole set" — builders
	// fall back to its length. Edge totals always count the selection.
	totalNodes int
}

func readGraphPreview(ctx context.Context, store graph.Store, scope store_sqlite.GraphPreviewScope, threeD bool) (graphPreviewCorpus, error) {
	var corpus graphPreviewCorpus
	ids := make(map[string]int)
	visibleKinds := make(map[string]bool, len(scope.NodeKinds))
	for _, kind := range scope.NodeKinds {
		visibleKinds[kind] = true
	}
	acceptNode := func(n graph.Node) {
		ids[n.ID] = len(corpus.nodes)
		corpus.nodes = append(corpus.nodes, graphPreviewNode{ID: n.ID, Name: n.Name, Kind: n.Kind, File: n.FilePath, Line: n.StartLine, Repo: n.RepoPrefix})
	}
	acceptEdge := func(from, to string, flags int) {
		a, aok := ids[from]
		b, bok := ids[to]
		if !aok || !bok {
			return
		}
		corpus.nodes[a].Degree++
		corpus.nodes[b].Degree++
		corpus.edges = append(corpus.edges, constellationEdge{a, b, flags})
	}
	// On a capable store every preview — scoped or not — takes the bounded
	// ranked read: SQL ranks nodes by degree within the scope, hydrates the
	// best, and reads only edges between them, so a preview never retains the
	// whole matching subgraph. The 3D scene ranks per repository so every repo
	// keeps its own nodes; the constellation ranks scope-wide. Call flags are
	// always computed: both consumers use them.
	if top, ok := store.(graphPreviewTopReader); ok {
		perRepo := 0
		if threeD {
			perRepo = maxGalaxyNodes
		}
		err := top.ReadGraphPreviewTop(ctx, scope, true, constellationNodeLimit, perRepo, func(nodes, edges int) {
			corpus.totalNodes = nodes
			corpus.nodes = make([]graphPreviewNode, 0, min(nodes, constellationNodeLimit))
			corpus.edges = make([]constellationEdge, 0, min(edges, constellationEdgeLimit))
			ids = make(map[string]int, min(nodes, constellationNodeLimit))
		}, func(n graph.Node, degree int) {
			ids[n.ID] = len(corpus.nodes)
			corpus.nodes = append(corpus.nodes, graphPreviewNode{ID: n.ID, Name: n.Name, Kind: n.Kind, File: n.FilePath, Line: n.StartLine, Repo: n.RepoPrefix, Degree: degree})
		}, func(from, to string, flags int) {
			a, aok := ids[from]
			b, bok := ids[to]
			if !aok || !bok {
				return
			}
			corpus.edges = append(corpus.edges, constellationEdge{a, b, flags})
		})
		return corpus, err
	}
	if reader, ok := store.(graphPreviewReader); ok {
		if err := reader.ReadGraphPreview(ctx, scope, true, func(nodes, edges int) {
			// Unscoped counts are corpus-wide; scoped counts cover the scope.
			// Edge totals are reported from the returned selection, so only the
			// node count rides the hint.
			corpus.totalNodes = nodes
			// These are capacity hints only. Cap up-front allocation on very
			// large stores so cancellation doesn't immediately reserve it all.
			const maxHint = 1 << 17
			corpus.nodes = make([]graphPreviewNode, 0, min(nodes, maxHint))
			corpus.edges = make([]constellationEdge, 0, min(edges, maxHint))
			ids = make(map[string]int, min(nodes, maxHint))
		}, acceptNode, acceptEdge); err != nil {
			return graphPreviewCorpus{}, err
		}
	} else {
		// A generic reader cannot push the scope into the store: read the light
		// shape and filter here, as before. Cancellation still works per row.
		repos := make(map[string]struct{}, len(scope.Repos))
		for _, repo := range scope.Repos {
			repos[repo] = struct{}{}
		}
		excluded := make(map[string]struct{}, len(scope.ExcludeRepos))
		for _, repo := range scope.ExcludeRepos {
			excluded[repo] = struct{}{}
		}
		for n := range graph.NodesLightSeq(graph.BindReadContext(store, ctx)) {
			if err := ctx.Err(); err != nil {
				return graphPreviewCorpus{}, err
			}
			if _, ok := repos[n.RepoPrefix]; len(repos) > 0 && !ok {
				continue
			}
			if _, ok := excluded[n.RepoPrefix]; ok {
				continue
			}
			if len(visibleKinds) == 0 {
				if n.Kind == graph.KindFile {
					continue
				}
			} else if !visibleKinds[string(n.Kind)] {
				continue
			}
			acceptNode(*n)
		}
		all := store.AllEdges
		if light, ok := store.(graph.LightEdgeScanner); ok {
			all = func() []*graph.Edge { return light.AllEdgesLight() }
		}
		for _, e := range all() {
			if err := ctx.Err(); err != nil {
				return graphPreviewCorpus{}, err
			}
			if _, aok := ids[e.From]; !aok {
				continue
			}
			if _, bok := ids[e.To]; !bok {
				continue
			}
			var flags int
			if e.CrossRepo {
				flags |= previewCross
			}
			if e.Kind == graph.EdgeCalls {
				flags |= previewCall
			}
			acceptEdge(e.From, e.To, flags)
		}
	}
	return corpus, ctx.Err()
}

func previewNodeVisible(n graphPreviewNode, repos map[string]struct{}, kinds map[string]bool) bool {
	if _, ok := repos[n.Repo]; repos != nil && !ok {
		return false
	}
	if len(kinds) == 0 {
		return n.Kind != graph.KindFile
	}
	return kinds[string(n.Kind)]
}

func selectConstellation(ctx context.Context, corpus graphPreviewCorpus, repos map[string]struct{}, kinds map[string]bool) constellationSnapshot {
	nodes, edges := corpus.nodes, corpus.edges
	result := constellationSnapshot{Nodes: []constellationNode{}, Edges: []constellationEdge{}, TotalNodes: len(nodes), TotalEdges: len(edges)}
	// TotalNodes covers the scope's visible set even when the selection capped
	// it; TotalEdges always counts the candidate edges among visible nodes.
	if corpus.totalNodes > 0 {
		result.TotalNodes = corpus.totalNodes
	}
	visible := make([]int, 0, len(nodes))
	for i, n := range nodes {
		if previewNodeVisible(n, repos, kinds) {
			visible = append(visible, i)
		}
	}
	slices.SortFunc(visible, func(a, b int) int {
		if order := cmp.Compare(nodes[b].Degree, nodes[a].Degree); order != 0 {
			return order
		}
		return cmp.Compare(nodes[a].ID, nodes[b].ID)
	})
	visible = visible[:min(len(visible), constellationNodeLimit)]
	selected := make([]int, len(nodes))
	for i := range selected {
		selected[i] = -1
	}
	for _, i := range visible {
		selected[i] = len(result.Nodes)
		result.Nodes = append(result.Nodes, constellationNode{graphPreviewNode: nodes[i]})
	}
	ranked := make(constellationEdgeHeap, 0, constellationEdgeLimit)
	// Rank by the degree on the complete corpus, as the browser did before
	// applying display filters. Keep a bounded set rather than sorting all edges.
	for _, e := range edges {
		a, b := selected[e[0]], selected[e[1]]
		if a < 0 || b < 0 || a == b {
			continue
		}
		row := rankedConstellationEdge{constellationEdge{a, b, e[2]}, nodes[e[0]].Degree + nodes[e[1]].Degree}
		keepPreviewEdge(&ranked, row)
	}
	result.Edges = sortedPreviewEdges(ranked)
	layoutConstellation(ctx, result.Nodes, result.Edges)
	return result
}

type rankedConstellationEdge struct {
	edge  constellationEdge
	score int
}
type constellationEdgeHeap []rankedConstellationEdge

func compareConstellationEdge(a, b rankedConstellationEdge) int {
	if order := cmp.Compare(a.score, b.score); order != 0 {
		return order
	}
	return slices.Compare(b.edge[:], a.edge[:])
}
func (h constellationEdgeHeap) Len() int           { return len(h) }
func (h constellationEdgeHeap) Less(i, j int) bool { return compareConstellationEdge(h[i], h[j]) < 0 }
func (h constellationEdgeHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *constellationEdgeHeap) Push(x any)        { *h = append(*h, x.(rankedConstellationEdge)) }
func (h *constellationEdgeHeap) Pop() any          { i := len(*h) - 1; x := (*h)[i]; *h = (*h)[:i]; return x }

// Deterministic bounded force layout: repulsion samples at most 32 points per
// node, and attraction uses one spring per visible undirected pair. Coordinates
// are fixed-point thousandths in a centered 22 by 13 display rectangle.
func layoutConstellation(ctx context.Context, nodes []constellationNode, edges []constellationEdge) {
	type point struct{ x, y float64 }
	n := len(nodes)
	if n < 2 {
		return
	}
	pos, force := make([]point, n), make([]point, n)
	for i := range pos {
		r := math.Sqrt(float64(i) + 0.5)
		theta := float64(i) * 2.399963229728653
		pos[i] = point{r * math.Cos(theta), r * math.Sin(theta)}
	}
	springs := make([][2]int, 0, len(edges))
	seen := make(map[[2]int]bool, len(edges))
	for _, e := range edges {
		k := [2]int{min(e[0], e[1]), max(e[0], e[1])}
		if !seen[k] {
			seen[k] = true
			springs = append(springs, k)
		}
	}
	const rounds = 80
	samples := min(32, n-1)
	for round := range rounds {
		if ctx.Err() != nil {
			return
		}
		for i, p := range pos {
			f := point{-.035 * p.x, -.035 * p.y}
			for s := range samples {
				j := i + 1 + (s*(n-1)/samples+round)%(n-1)
				if j >= n {
					j -= n
				}
				dx, dy := p.x-pos[j].x, p.y-pos[j].y
				rep := 1.4 / (dx*dx + dy*dy + .25)
				f.x += dx * rep
				f.y += dy * rep
			}
			force[i] = f
		}
		for _, e := range springs {
			a, b := e[0], e[1]
			dx, dy := (pos[b].x-pos[a].x)*.055, (pos[b].y-pos[a].y)*.055
			force[a].x += dx
			force[a].y += dy
			force[b].x -= dx
			force[b].y -= dy
		}
		step := .65*(1-float64(round)/rounds) + .04
		for i, f := range force {
			pos[i].x += step * max(-2, min(2, f.x))
			pos[i].y += step * max(-2, min(2, f.y))
		}
	}
	lo, hi := pos[0], pos[0]
	for _, p := range pos {
		lo.x = min(lo.x, p.x)
		lo.y = min(lo.y, p.y)
		hi.x = max(hi.x, p.x)
		hi.y = max(hi.y, p.y)
	}
	scale := min(22000/max(.001, hi.x-lo.x), 13000/max(.001, hi.y-lo.y))
	for i, p := range pos {
		nodes[i].X = int(math.Round((p.x - (lo.x+hi.x)/2) * scale))
		nodes[i].Y = int(math.Round((p.y - (lo.y+hi.y)/2) * scale))
	}
}
