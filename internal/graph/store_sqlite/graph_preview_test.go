package store_sqlite

import (
	"fmt"
	"context"
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/zzet/gortex/internal/graph"
)

func previewFixture(t *testing.T) *Store {
	t.Helper()
	s := openCatalogStore(t)
	s.AddBatch([]*graph.Node{
		{ID: "a/a.go::A", Name: "A", Kind: graph.KindFunction, FilePath: "a/a.go", RepoPrefix: "a"},
		{ID: "a/b.go::B", Name: "B", Kind: graph.KindMethod, FilePath: "a/b.go", RepoPrefix: "a"},
		{ID: "a/a.go", Name: "a.go", Kind: graph.KindFile, FilePath: "a/a.go", RepoPrefix: "a"},
		{ID: "c/c.go::C", Name: "C", Kind: graph.KindFunction, FilePath: "c/c.go", RepoPrefix: "c"},
	}, []*graph.Edge{
		{From: "a/a.go::A", To: "a/b.go::B", Kind: graph.EdgeCalls},
		{From: "a/a.go::A", To: "c/c.go::C", Kind: graph.EdgeCalls, CrossRepo: true},
		{From: "a/a.go", To: "a/a.go::A", Kind: graph.EdgeDefines},
		{From: "c/c.go::C", To: "a/b.go::B", Kind: graph.EdgeCalls, CrossRepo: true},
	})
	return s
}

func readPreview(t *testing.T, s *Store, scope GraphPreviewScope) (map[string]graph.Node, [][2]string) {
	t.Helper()
	nodes := map[string]graph.Node{}
	var edges [][2]string
	err := s.ReadGraphPreview(context.Background(), scope, false,
		func(int, int) {},
		func(n graph.Node) { nodes[n.ID] = n },
		func(from, to string, _ int) { edges = append(edges, [2]string{from, to}) })
	if err != nil {
		t.Fatal(err)
	}
	return nodes, edges
}

func TestReadGraphPreviewUnscopedExcludesFiles(t *testing.T) {
	s := previewFixture(t)
	nodes, edges := readPreview(t, s, GraphPreviewScope{})
	if len(nodes) != 3 || nodes["a/a.go"].ID != "" {
		t.Fatalf("unscoped keeps non-file nodes only: %v", slices.Sorted(maps.Keys(nodes)))
	}
	// The unscoped edge read stays a corpus scan: the caller drops edges whose
	// endpoints were excluded (here the file node's define edge).
	if len(edges) != 4 {
		t.Fatalf("unscoped streams every edge: %v", edges)
	}
}

func TestReadGraphPreviewScopedReadsOnlyTheScope(t *testing.T) {
	s := previewFixture(t)
	nodes, edges := readPreview(t, s, GraphPreviewScope{Repos: []string{"a"}})
	if len(nodes) != 2 || nodes["a/a.go::A"].ID == "" || nodes["a/b.go::B"].ID == "" {
		t.Fatalf("scoped to repo a: %v", slices.Sorted(maps.Keys(nodes)))
	}
	// Both endpoints must be in scope: the cross-repo edges drop, the
	// file-owned edge drops with its excluded endpoint.
	if len(edges) != 1 || edges[0] != [2]string{"a/a.go::A", "a/b.go::B"} {
		t.Fatalf("scoped edges: %v", edges)
	}
}

func TestReadGraphPreviewKindFilter(t *testing.T) {
	s := previewFixture(t)
	// An explicit kind list admits exactly those kinds, files included.
	nodes, _ := readPreview(t, s, GraphPreviewScope{NodeKinds: []string{"file"}})
	if len(nodes) != 1 || nodes["a/a.go"].ID == "" {
		t.Fatalf("kind=file: %v", slices.Sorted(maps.Keys(nodes)))
	}
	nodes, edges := readPreview(t, s, GraphPreviewScope{Repos: []string{"a"}, NodeKinds: []string{"function"}})
	if len(nodes) != 1 || nodes["a/a.go::A"].ID == "" {
		t.Fatalf("repo a + kind=function: %v", slices.Sorted(maps.Keys(nodes)))
	}
	if len(edges) != 0 {
		t.Fatalf("no edge has both endpoints as functions in repo a: %v", edges)
	}
}

// The scoped edge read must keep its drive-from-nodes plan: probing
// edges_by_from per scoped id. If the planner switches to the (from_id,to_id)
// autoindex for the IN shape, the read goes quadratic in scoped node count —
// that regression once made a 10k-node repo's preview take 35 s.
func TestReadGraphPreviewScopedEdgePlan(t *testing.T) {
	s := previewFixture(t)
	nodeWhere, nodeArgs := graphPreviewNodePredicate(GraphPreviewScope{Repos: []string{"a"}})
	scopedNodes := `SELECT id FROM nodes WHERE view_gen = ?1` + nodeWhere
	query := `SELECT e.from_id, e.to_id, (e.cross_repo != 0) FROM edges e WHERE e.view_gen = ?1` +
		` AND e.from_id IN (` + scopedNodes + `) AND e.to_id IN (` + scopedNodes + `)`
	args := append([]any{int64(0)}, nodeArgs...)
	args = append(args, nodeArgs...)
	rows, err := s.db.Query(`EXPLAIN QUERY PLAN `+query, args...)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var plan string
	for rows.Next() {
		var id, parent, notUsed int
		var detail string
		if err := rows.Scan(&id, &parent, &notUsed, &detail); err != nil {
			t.Fatal(err)
		}
		plan += detail + "\n"
	}
	if strings.Contains(plan, "autoindex") {
		t.Fatalf("scoped edge read fell back to the quadratic pair-probe plan:\n%s", plan)
	}
	// Either endpoint index is an equivalent drive-from-nodes probe; the
	// planner picks per statistics.
	if !strings.Contains(plan, "edges_by_from") && !strings.Contains(plan, "edges_by_to") {
		t.Fatalf("scoped edge read does not probe an endpoint index:\n%s", plan)
	}
}

func readPreviewTop(t *testing.T, s *Store, maxNodes, perRepo int) (map[string]int, [][2]string) {
	t.Helper()
	nodes := map[string]int{}
	var edges [][2]string
	err := s.ReadGraphPreviewTop(context.Background(), GraphPreviewScope{}, false, maxNodes, perRepo,
		func(int, int) {},
		func(n graph.Node, d int) { nodes[n.ID] = d },
		func(from, to string, _ int) { edges = append(edges, [2]string{from, to}) })
	if err != nil {
		t.Fatal(err)
	}
	return nodes, edges
}

// An edge whose endpoints sort into different 500-id chunks must still be
// read: the from-side pages while the to-side binds the whole selection.
func TestReadGraphPreviewTopKeepsChunkCrossingEdges(t *testing.T) {
	s := openCatalogStore(t)
	const count = 1200 // > two chunks
	nodes := make([]*graph.Node, 0, count)
	edges := make([]*graph.Edge, 0, count)
	for i := range count {
		id := "n" + fmt.Sprintf("%04d", i)
		nodes = append(nodes, &graph.Node{ID: id, Name: id, Kind: graph.KindFunction, RepoPrefix: "r"})
		edges = append(edges, &graph.Edge{From: id, To: "n" + fmt.Sprintf("%04d", (i+1)%count), Kind: graph.EdgeCalls})
	}
	s.AddBatch(nodes, edges)
	got, gotEdges := readPreviewTop(t, s, count, 0)
	if len(got) != count {
		t.Fatalf("ring nodes: %d", len(got))
	}
	if len(gotEdges) != count {
		t.Fatalf("ring edges cross chunk boundaries: got %d of %d", len(gotEdges), count)
	}
}

// Global ranking alone would starve small repos of any selection; the 3D
// scene's per-repo mode keeps each repository's own best nodes.
func TestReadGraphPreviewTopPerRepoKeepsEveryRepo(t *testing.T) {
	s := openCatalogStore(t)
	var nodes []*graph.Node
	var edges []*graph.Edge
	// big: three highly connected nodes; small: one barely connected node.
	for i := range 3 {
		id := fmt.Sprintf("big/f%d", i)
		nodes = append(nodes, &graph.Node{ID: id, Name: id, Kind: graph.KindFunction, RepoPrefix: "big"})
	}
	for i := range 3 {
		edges = append(edges, &graph.Edge{From: fmt.Sprintf("big/f%d", i), To: fmt.Sprintf("big/f%d", (i+1)%3), Kind: graph.EdgeCalls})
	}
	nodes = append(nodes, &graph.Node{ID: "big/isolated", Name: "iso", Kind: graph.KindFunction, RepoPrefix: "big"})
	nodes = append(nodes, &graph.Node{ID: "small/lonely", Name: "lonely", Kind: graph.KindFunction, RepoPrefix: "small"})
	edges = append(edges, &graph.Edge{From: "small/lonely", To: "big/f0", Kind: graph.EdgeCalls})
	s.AddBatch(nodes, edges)
	got, _ := readPreviewTop(t, s, 3, 2)
	if got["small/lonely"] != 1 {
		t.Fatalf("per-repo selection dropped the small repo: %v", got)
	}
	if _, ok := got["big/isolated"]; ok {
		t.Fatalf("per-repo limit 2 must cut big's third node: %v", got)
	}
	if len(got) != 3 {
		t.Fatalf("want big/f1,big/f2 (or f0) + small/lonely: %v", got)
	}
}

// The per-repo window query binds its limit after the scope filters: a plain
// ? after ?1 numbers from 2, so the limit must ride the final slot. Regression
// for filtered 3D previews (kind= / exclude_repo= used to eat the limit).
func TestReadGraphPreviewTopPerRepoHonorsFilters(t *testing.T) {
	s := openCatalogStore(t)
	nodes := []*graph.Node{
		{ID: "big/f0", Name: "f0", Kind: graph.KindFunction, RepoPrefix: "big"},
		{ID: "big/m0", Name: "m0", Kind: graph.KindMethod, RepoPrefix: "big"},
		{ID: "small/f1", Name: "f1", Kind: graph.KindFunction, RepoPrefix: "small"},
	}
	edges := []*graph.Edge{
		{From: "big/f0", To: "big/m0", Kind: graph.EdgeCalls},
		{From: "small/f1", To: "big/f0", Kind: graph.EdgeCalls},
	}
	s.AddBatch(nodes, edges)

	nodes2 := map[string]int{}
	err := s.ReadGraphPreviewTop(context.Background(), GraphPreviewScope{NodeKinds: []string{"function"}}, false, 100, 10,
		func(int, int) {},
		func(n graph.Node, d int) { nodes2[n.ID] = d },
		func(string, string, int) {})
	if err != nil {
		t.Fatal(err)
	}
	if len(nodes2) != 2 || nodes2["big/m0"] != 0 {
		t.Fatalf("kind filter lost or limit misbound: %v", nodes2)
	}

	nodes3 := map[string]int{}
	err = s.ReadGraphPreviewTop(context.Background(), GraphPreviewScope{ExcludeRepos: []string{"big"}}, false, 100, 10,
		func(int, int) {},
		func(n graph.Node, d int) { nodes3[n.ID] = d },
		func(string, string, int) {})
	if err != nil {
		t.Fatal(err)
	}
	if len(nodes3) != 1 || nodes3["small/lonely"]+nodes3["small/f1"] == 0 && len(nodes3) == 0 {
		t.Fatalf("exclusion lost or limit misbound: %v", nodes3)
	}
	if _, ok := nodes3["small/f1"]; !ok {
		t.Fatalf("exclusion lost or limit misbound: %v", nodes3)
	}
}

// An exclusion scope ranks by edges among VISIBLE nodes: the NOT IN legs
// subtract the excluded ids, not the visible ones (an earlier inversion dropped
// every edge touching a visible node, zeroing all degrees).
func TestReadGraphPreviewTopExclusionRanksVisibleNodes(t *testing.T) {
	s := openCatalogStore(t)
	s.AddBatch([]*graph.Node{
		{ID: "keep/a.go::A", Name: "A", Kind: graph.KindFunction, RepoPrefix: "keep"},
		{ID: "keep/b.go::B", Name: "B", Kind: graph.KindFunction, RepoPrefix: "keep"},
		{ID: "drop/c.go::C", Name: "C", Kind: graph.KindFunction, RepoPrefix: "drop"},
	}, []*graph.Edge{
		{From: "keep/a.go::A", To: "keep/b.go::B", Kind: graph.EdgeCalls},
		{From: "drop/c.go::C", To: "drop/c.go::C", Kind: graph.EdgeCalls},
	})
	nodes := map[string]int{}
	err := s.ReadGraphPreviewTop(context.Background(), GraphPreviewScope{ExcludeRepos: []string{"drop"}}, false, 100, 0,
		func(int, int) {},
		func(n graph.Node, d int) { nodes[n.ID] = d },
		func(string, string, int) {})
	if err != nil {
		t.Fatal(err)
	}
	if nodes["keep/a.go::A"] != 1 || nodes["keep/b.go::B"] != 1 {
		t.Fatalf("visible pair must keep its degree: %v", nodes)
	}
	if _, ok := nodes["drop/c.go::C"]; ok {
		t.Fatalf("excluded repo ranked: %v", nodes)
	}
}

// The ranked reader's degree aggregation must keep its endpoint-index probe:
// without the unary + on the second term, the planner picks the (from,to)
// pair-probe autoindex — quadratic in scoped nodes.
func TestReadGraphPreviewTopRankPlan(t *testing.T) {
	s := previewFixture(t)
	nodeWhere, nodeArgs := graphPreviewNodePredicate(GraphPreviewScope{Repos: []string{"a"}})
	if _, err := s.db.Exec(`CREATE TEMPORARY TABLE preview_visible AS SELECT id FROM nodes WHERE view_gen = 0` + nodeWhere, nodeArgs...); err != nil {
		t.Fatal(err)
	}
	visible := `SELECT id FROM preview_visible`
	leg := func(col, other string) string {
		return `SELECT e.` + col + ` AS id, COUNT(*) AS c FROM edges e WHERE e.view_gen = 0` +
			` AND e.` + col + ` IN (` + visible + `) AND +e.` + other + ` IN (` + visible + `) GROUP BY e.` + col
	}
	// Build the production union exactly as ReadGraphPreviewTop does.
	query := `SELECT id, SUM(c) AS deg FROM (` + leg(`from_id`, `to_id`) + ` UNION ALL ` +
		leg(`to_id`, `from_id`) + `) GROUP BY id ORDER BY deg DESC`
	rows, err := s.db.Query(`EXPLAIN QUERY PLAN ` + query)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var plan string
	for rows.Next() {
		var id, parent, notUsed int
		var detail string
		if err := rows.Scan(&id, &parent, &notUsed, &detail); err != nil {
			t.Fatal(err)
		}
		plan += detail + "\n"
	}
	// The failure mode is a (from_id,to_id) pair probe on the edges PK; a
	// benign autoindex may still serve the ephemeral visible list.
	if strings.Contains(plan, "autoindex_edges") {
		t.Fatalf("rank aggregation fell back to the quadratic pair-probe plan:\n%s", plan)
	}
}
