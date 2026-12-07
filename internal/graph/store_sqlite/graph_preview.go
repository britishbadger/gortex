package store_sqlite

import (
	"context"
	"database/sql"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/zzet/gortex/internal/graph"
)

// GraphPreviewScope bounds a preview read at the source. Repos empty means the
// whole corpus. NodeKinds non-empty admits only those node kinds; when empty,
// file nodes are excluded (they are display chrome, not structure) — the same
// default the preview's visibility rule applied after the read. ExcludeRepos
// drops the named repositories from an otherwise unscoped read (the UI's
// wide-selection escape hatch: exclusions are few and fit the wire limits).
type GraphPreviewScope struct {
	Repos        []string
	NodeKinds    []string
	ExcludeRepos []string
}

// ReadGraphPreview streams the display columns and edge endpoints from one
// SQLite snapshot. Callbacks do not retain SQL rows or call into the store.
// A repo-scoped read drives edges from the scoped node ids through
// edges_by_from instead of scanning the corpus; a degree computed from it
// covers the visible set only, not the whole store.
func (s *Store) ReadGraphPreview(ctx context.Context, scope GraphPreviewScope, includeCalls bool, size func(int, int), node func(graph.Node), edge func(string, string, int)) error {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	nodeWhere, nodeArgs := graphPreviewNodePredicate(scope)

	// ?1 is the generation everywhere; plain ? placeholders bind the argument
	// positions after it in occurrence order.
	nodeCountSQL := `SELECT COUNT(*) FROM nodes WHERE view_gen = ?1` + nodeWhere
	nodeSelect := `SELECT id, kind, name, file_path, start_line, repo_prefix FROM nodes WHERE view_gen = ?1` + nodeWhere
	edgeFlagExpr := `(cross_repo != 0)`
	if includeCalls {
		edgeFlagExpr = `(cross_repo != 0) + 2 * (kind = 'calls')`
	}
	edgeCountSQL := `SELECT COUNT(*) FROM edges WHERE view_gen = ?1`
	edgeSelect := `SELECT from_id, to_id, ` + edgeFlagExpr + ` FROM edges WHERE view_gen = ?1`

	countArgs := append([]any{s.viewGen}, nodeArgs...)
	edgeArgs := []any{s.viewGen}
	if len(scope.Repos) > 0 {
		// Drive from the scoped node ids: edges_by_from probes per id rather
		// than a corpus scan. Both endpoints must be in scope, as the filtered
		// response always required.
		scopedNodes := `SELECT id FROM nodes WHERE view_gen = ?1` + nodeWhere
		scopedFlagExpr := `(e.cross_repo != 0)`
		if includeCalls {
			scopedFlagExpr = `(e.cross_repo != 0) + 2 * (e.kind = 'calls')`
		}
		edgeSelect = `SELECT e.from_id, e.to_id, ` + scopedFlagExpr + ` FROM edges e WHERE e.view_gen = ?1` +
			` AND e.from_id IN (` + scopedNodes + `) AND e.to_id IN (` + scopedNodes + `)`
		edgeArgs = append(edgeArgs, nodeArgs...)
		edgeArgs = append(edgeArgs, nodeArgs...)
	}

	// Use counts from the same snapshot to avoid repeatedly copying growing
	// slices of display rows. The counts don't affect selection or degree.
	// Scoped reads skip the edge count: its both-endpoints IN shape plans as
	// (from,to) pair probes on the unique index — quadratic in scoped nodes —
	// while the streaming select below gets the edges_by_from probe plan. The
	// node count alone is hint enough.
	var nodes, edges int
	if len(scope.Repos) > 0 {
		if err := tx.QueryRowContext(ctx, nodeCountSQL, countArgs...).Scan(&nodes); err != nil {
			return err
		}
	} else if err := tx.QueryRowContext(ctx, `SELECT (`+nodeCountSQL+`), (`+edgeCountSQL+`)`, countArgs...).Scan(&nodes, &edges); err != nil {
		return err
	}
	size(nodes, edges)
	// Reuse scan destinations across rows. The callback receives a value copy.
	var n graph.Node
	if err := visitGraphPreviewRowsArgs(ctx, tx, nodeSelect, append([]any{s.viewGen}, nodeArgs...),
		func(rows *sql.Rows) error {
			if err := rows.Scan(&n.ID, &n.Kind, &n.Name, &n.FilePath, &n.StartLine, &n.RepoPrefix); err != nil {
				return err
			}
			node(n)
			return nil
		}); err != nil {
		return err
	}
	var from, to string
	var flags int
	if err := visitGraphPreviewRowsArgs(ctx, tx, edgeSelect, edgeArgs,
		func(rows *sql.Rows) error {
			if err := rows.Scan(&from, &to, &flags); err != nil {
				return err
			}
			edge(from, to, flags)
			return nil
		}); err != nil {
		return err
	}
	return tx.Commit()
}

// graphPreviewNodePredicate renders the repo/kind scope as a WHERE suffix for
// the nodes table (leading space included when non-empty), plus its arguments.
func graphPreviewNodePredicate(scope GraphPreviewScope) (string, []any) {
	var b strings.Builder
	var args []any
	if len(scope.Repos) > 0 {
		b.WriteString(` AND repo_prefix IN (`)
		for i, repo := range scope.Repos {
			if i > 0 {
				b.WriteByte(',')
			}
			b.WriteByte('?')
			args = append(args, repo)
		}
		b.WriteByte(')')
	}
	if len(scope.NodeKinds) > 0 {
		b.WriteString(` AND kind IN (`)
		for i, kind := range scope.NodeKinds {
			if i > 0 {
				b.WriteByte(',')
			}
			b.WriteByte('?')
			args = append(args, kind)
		}
		b.WriteByte(')')
	} else {
		b.WriteString(` AND kind != 'file'`)
	}
	if len(scope.ExcludeRepos) > 0 {
		b.WriteString(` AND repo_prefix NOT IN (`)
		for i, repo := range scope.ExcludeRepos {
			if i > 0 {
				b.WriteByte(',')
			}
			b.WriteByte('?')
			args = append(args, repo)
		}
		b.WriteByte(')')
	}
	return b.String(), args
}

func visitGraphPreviewRowsArgs(ctx context.Context, tx *sql.Tx, query string, args []any, visit func(*sql.Rows) error) error {
	rows, err := tx.QueryContext(ctx, query, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		if err := visit(rows); err != nil {
			return err
		}
	}
	return rows.Err()
}

// ReadGraphPreviewTop builds a bounded unscoped preview: rank every node by
// total edge degree in SQL (temp store, no Go-side corpus), hydrate the best
// ranked nodes until maxNodes pass the kind filter, then read only the edges
// between them. Memory stays proportional to maxNodes, not the corpus.
// perRepoLimit > 0 switches the selection to the top perRepoLimit nodes of
// EACH repository (the 3D scene's per-repo groups), still capped at maxNodes
// overall.
func (s *Store) ReadGraphPreviewTop(ctx context.Context, scope GraphPreviewScope, includeCalls bool, maxNodes, perRepoLimit int, size func(int, int), node func(graph.Node, int), edge func(string, string, int)) error {
	if maxNodes <= 0 {
		maxNodes = 1
	}
	// The degree ranking groups and sorts the corpus's endpoints in SQLite's
	// temp store. On a large store that scratch is corpus-sized, so it runs on
	// a dedicated read connection with temp_store=FILE: the shared reader pool
	// keeps its in-memory temp store for hot paths, and one preview build
	// cannot hold gigabytes of RAM. mode=ro keeps the main file read-only while
	// TEMP stays writable.
	db := s.db
	if s.dbPath != "" && s.dbPath != ":memory:" {
		// temp_store(1) = FILE: ranking scratch spills to disk, not the heap.
		// (A second connection to an in-memory store would see a different,
		// empty database — the shared pool keeps those.) The connection passes
		// through the same read gate as the pool, so a WAL reclaim's closed
		// admission applies to it and its snapshot is drained before a reset.
		connector, err := newSQLiteStoreConnector(sqliteDSN(s.dbPath, "mode=ro&"+sqliteBusyPragma+"&_pragma=temp_store(1)"))
		if err == nil {
			if s.readGate != nil {
				connector = gatedConnector{inner: connector, gate: s.readGate}
			}
			rankDB := sql.OpenDB(connector)
			rankDB.SetMaxOpenConns(1)
			defer rankDB.Close()
			db = rankDB
		}
	}
	tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	nodeWhere, nodeArgs := graphPreviewNodePredicate(scope)
	// A repo filter's visible-node subquery feeds four ranking legs; build it
	// once as a keyed temp table on this build's connection (disk-backed temp
	// store): one index serves all four probes instead of a fresh ephemeral
	// index per leg (~25% faster on a 180k-node fixture, measured).
	visibleRef := ``
	if len(scope.Repos) > 0 || len(scope.ExcludeRepos) > 0 {
		if _, err := tx.ExecContext(ctx, `CREATE TEMPORARY TABLE preview_visible (id TEXT PRIMARY KEY)`); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO preview_visible SELECT id FROM nodes WHERE view_gen = ?1`+nodeWhere, append([]any{s.viewGen}, nodeArgs...)...); err != nil {
			return err
		}
		visibleRef = `SELECT id FROM preview_visible`
	}
	// Degree ranks nodes by their edges among the visible set, whatever form the
	// repo filter takes: both legs probe the visible set through an endpoint
	// index, with the unary + on the second term keeping the planner off the
	// (from,to) pair-probe autoindex (measured 22-25 s CPU per leg on an
	// 8k-node repo without it). The ranking's temp b-trees live on the
	// dedicated connection's disk-backed temp store; the Go side streams.
	rankUnion := func(col string) string {
		other := `to_id`
		if col == `to_id` {
			other = `from_id`
		}
		q := `SELECT e.` + col + ` AS id, COUNT(*) AS c FROM edges e WHERE e.view_gen = ?1`
		if visibleRef != `` {
			q += ` AND e.` + col + ` IN (` + visibleRef + `) AND +e.` + other + ` IN (` + visibleRef + `)`
		}
		return q + ` GROUP BY e.` + col
	}
	rankBody := `SELECT id, SUM(c) AS deg FROM (` + rankUnion(`from_id`) + ` UNION ALL ` + rankUnion(`to_id`) + `) GROUP BY id`
	rankSQL := rankBody + ` ORDER BY deg DESC`
	// The visible set rides the temp table, so the legs bind no node args.
	rankArgs := []any{s.viewGen}

	var totalNodes int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM nodes WHERE view_gen = ?1`+nodeWhere, append([]any{s.viewGen}, nodeArgs...)...).Scan(&totalNodes); err != nil {
		return err
	}
	// Edges are not counted: the response's total covers the returned
	// selection, and a corpus-wide count is not worth a second full scan.
	size(totalNodes, 0)

	selected := make(map[string]int, maxNodes) // id -> degree
	if perRepoLimit > 0 {
		// Per-repo selection for the 3D scene: each repository keeps its own
		// best nodes instead of competing for one global budget. The window
		// ranks degree-zero rows too, so no fill pass is needed.
		// Plain ? placeholders number from ?1 onward in occurrence order, so the
		// per-repo limit binds LAST: the filter's placeholders take ?2, ?3, …
		rows, err := tx.QueryContext(ctx, `WITH ranked AS (`+rankBody+`), visible AS (
			SELECT n.id, n.kind, n.name, n.file_path, n.start_line, n.repo_prefix, COALESCE(r.deg, 0) AS deg,
				ROW_NUMBER() OVER (PARTITION BY n.repo_prefix ORDER BY COALESCE(r.deg, 0) DESC, n.id) AS rn
			FROM nodes n LEFT JOIN ranked r ON r.id = n.id
			WHERE n.view_gen = ?1`+nodeWhere+`
		)
		SELECT id, kind, name, file_path, start_line, repo_prefix, deg FROM visible WHERE rn <= ? ORDER BY repo_prefix, rn`,
			append(append(rankArgs, nodeArgs...), perRepoLimit)...)
		if err != nil {
			return err
		}
		err = func() error {
			defer rows.Close()
			for rows.Next() && len(selected) < maxNodes {
				if err := ctx.Err(); err != nil {
					return err
				}
				var n graph.Node
				var degree int
				if err := rows.Scan(&n.ID, &n.Kind, &n.Name, &n.FilePath, &n.StartLine, &n.RepoPrefix, &degree); err != nil {
					return err
				}
				selected[n.ID] = degree
				node(n, degree)
			}
			return rows.Err()
		}()
		if err != nil {
			return err
		}
	} else {
		rankRows, err := tx.QueryContext(ctx, rankSQL, rankArgs...)
		if err != nil {
			return err
		}
		hydrate := `SELECT id, kind, name, file_path, start_line, repo_prefix FROM nodes WHERE view_gen = ?1 AND id = ?` + nodeWhere
		hydrateArgs := func(id string) []any { return append([]any{s.viewGen, id}, nodeArgs...) }
		err = func() error {
			defer rankRows.Close()
			for rankRows.Next() && len(selected) < maxNodes {
				if err := ctx.Err(); err != nil {
					return err
				}
				var id string
				var degree int
				if err := rankRows.Scan(&id, &degree); err != nil {
					return err
				}
				var n graph.Node
				err := tx.QueryRowContext(ctx, hydrate, hydrateArgs(id)...).Scan(&n.ID, &n.Kind, &n.Name, &n.FilePath, &n.StartLine, &n.RepoPrefix)
				if err == sql.ErrNoRows {
					continue // a kind the scope excludes, or an endpoint without a node row
				}
				if err != nil {
					return err
				}
				selected[n.ID] = degree
				node(n, degree)
			}
			return rankRows.Err()
		}()
		if err != nil {
			return err
		}
		// Degree-zero nodes appear in no ranking row. Fill the remaining budget
		// in id order so small corpora stay complete; on a large corpus the
		// ranked pass already filled it and this never scans.
		if len(selected) < maxNodes {
			fillRows, err := tx.QueryContext(ctx, `SELECT id, kind, name, file_path, start_line, repo_prefix FROM nodes WHERE view_gen = ?1`+nodeWhere+` ORDER BY id`, append([]any{s.viewGen}, nodeArgs...)...)
			if err != nil {
				return err
			}
			err = func() error {
				defer fillRows.Close()
				for fillRows.Next() && len(selected) < maxNodes {
					var n graph.Node
					if err := fillRows.Scan(&n.ID, &n.Kind, &n.Name, &n.FilePath, &n.StartLine, &n.RepoPrefix); err != nil {
						return err
					}
					if _, ok := selected[n.ID]; ok {
						continue
					}
					selected[n.ID] = 0
					node(n, 0)
				}
				return fillRows.Err()
			}()
			if err != nil {
				return err
			}
		}
	}

	// Edges between selected nodes, driven from an endpoint index in id chunks:
	// the from-side pages, the to-side always binds the FULL selection so an
	// edge never depends on two ids sharing a chunk. Retention is capped: many
	// call sites can share endpoints, so a node cap alone does not bound it.
	// Cross-repo edges are read FIRST under their own pass so local calls can
	// never exhaust the budget before the skybridges are seen.
	const maxSelectionEdges = 100_000
	accepted := 0
	if ids := slices.Sorted(maps.Keys(selected)); len(ids) > 0 {
		flagExpr := `(e.cross_repo != 0)`
		if includeCalls {
			flagExpr = `(e.cross_repo != 0) + 2 * (e.kind = 'calls')`
		}
		toMarks := strings.Repeat(",?", len(ids)-1)
		toArgs := make([]any, 0, len(ids))
		for _, id := range ids {
			toArgs = append(toArgs, id)
		}
		const chunk = 500
		for _, crossFirst := range []string{` AND e.cross_repo != 0`, ` AND e.cross_repo = 0`} {
			for start := 0; start < len(ids) && accepted < maxSelectionEdges; start += chunk {
				if err := ctx.Err(); err != nil {
					return err
				}
				part := ids[start:min(start+chunk, len(ids))]
				args := make([]any, 0, len(part)+len(toArgs)+1)
				args = append(args, s.viewGen)
				for _, id := range part {
					args = append(args, id)
				}
				args = append(args, toArgs...)
				rows, err := tx.QueryContext(ctx, `SELECT e.from_id, e.to_id, `+flagExpr+` FROM edges e
					WHERE e.view_gen = ?1 AND e.from_id IN (?`+strings.Repeat(",?", len(part)-1)+`) AND e.to_id IN (?`+toMarks+`)`+crossFirst, args...)
				if err != nil {
					return err
				}
				var from, to string
				var flags int
				scanErr := func() error {
					defer rows.Close()
					for rows.Next() {
						if err := rows.Scan(&from, &to, &flags); err != nil {
							return err
						}
						edge(from, to, flags)
						accepted++
						if accepted >= maxSelectionEdges {
							return nil
						}
					}
					return rows.Err()
				}()
				if scanErr != nil {
					return scanErr
				}
			}
		}
	}
	// Drop the visible-set table BEFORE the commit: a deferred drop runs after
	// tx.Commit and fails with ErrTxDone, leaking the table onto a pooled
	// fallback connection where the next scoped build would collide with it.
	if visibleRef != `` {
		if _, err := tx.ExecContext(ctx, `DROP TABLE IF EXISTS preview_visible`); err != nil {
			return err
		}
	}
	return tx.Commit()
}
// to the given repositories. It exists for the scoped /v1/graph export: same
// drive-from-nodes shape as the scoped preview, carrying kind/file/line and
// the provenance columns (no meta blob) so the dump keeps its response shape.
func (s *Store) ReadScopedEdgeEndpoints(ctx context.Context, repos []string, visit func(from, to string, kind graph.EdgeKind, filePath string, line int, confidence float64, confidenceLabel, origin, tier string, crossRepo bool) bool) error {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if err := s.readScopedEdgeEndpointsTx(ctx, tx, repos, visit); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Store) readScopedEdgeEndpointsTx(ctx context.Context, tx *sql.Tx, repos []string, visit func(from, to string, kind graph.EdgeKind, filePath string, line int, confidence float64, confidenceLabel, origin, tier string, crossRepo bool) bool) error {
	if len(repos) == 0 || len(repos) > 256 {
		return fmt.Errorf("store: scoped edge read needs 1..256 repositories, got %d", len(repos))
	}
	marks := strings.Repeat(",?", len(repos)-1)
	repoArgs := make([]any, 0, len(repos))
	for _, repo := range repos {
		repoArgs = append(repoArgs, repo)
	}
	scopedNodes := `SELECT id FROM nodes WHERE view_gen = ?1 AND repo_prefix IN (?` + marks + `)`
	args := append([]any{s.viewGen}, repoArgs...)
	args = append(args, repoArgs...)
	rows, err := tx.QueryContext(ctx, `SELECT e.from_id, e.to_id, e.kind, e.file_path, e.line, e.confidence, e.confidence_label, e.origin, e.tier, (e.cross_repo != 0) FROM edges e
		WHERE e.view_gen = ?1 AND e.from_id IN (`+scopedNodes+`) AND e.to_id IN (`+scopedNodes+`)`, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var from, to string
		var kind graph.EdgeKind
		var filePath, confidenceLabel, origin, tier string
		var line int
		var confidence float64
		var cross bool
		if err := rows.Scan(&from, &to, &kind, &filePath, &line, &confidence, &confidenceLabel, &origin, &tier, &cross); err != nil {
			return err
		}
		if !visit(from, to, kind, filePath, line, confidence, confidenceLabel, origin, tier, cross) {
			return nil
		}
	}
	return rows.Err()
}

// ReadScopedNodeSummaries streams summary node rows for the given repositories
// through nodes_by_repo — the dump endpoint's node side. Unlike the scoped
// projection cursors (built for frontier deltas), this is repo-indexed and
// context-aware, so a scoped export never walks the whole generation. While
// cold bulk loading has the index dropped, the INDEXED BY pin is skipped
// rather than failing the read.
func (s *Store) ReadScopedNodeSummaries(ctx context.Context, repos []string, visit func(*graph.Node) bool) error {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if err := s.readScopedNodeSummariesTx(ctx, tx, repos, visit); err != nil {
		return err
	}
	return tx.Commit()
}

// ReadScopedGraphExport streams a scoped dump's nodes and edges from ONE read
// transaction: the two sides can never splice across an intervening commit.
func (s *Store) ReadScopedGraphExport(ctx context.Context, repos []string, nodeVisit func(*graph.Node) bool, edgeVisit func(from, to string, kind graph.EdgeKind, filePath string, line int, confidence float64, confidenceLabel, origin, tier string, crossRepo bool) bool) error {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if err := s.readScopedNodeSummariesTx(ctx, tx, repos, nodeVisit); err != nil {
		return err
	}
	if err := s.readScopedEdgeEndpointsTx(ctx, tx, repos, edgeVisit); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Store) readScopedNodeSummariesTx(ctx context.Context, tx *sql.Tx, repos []string, visit func(*graph.Node) bool) error {
	if len(repos) == 0 || len(repos) > 256 {
		return fmt.Errorf("store: scoped node read needs 1..256 repositories, got %d", len(repos))
	}
	indexed := ` INDEXED BY nodes_by_repo`
	var present int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM sqlite_master WHERE type = 'index' AND name = 'nodes_by_repo'`).Scan(&present); err != nil {
		return err
	}
	if present == 0 {
		indexed = ``
	}
	marks := strings.Repeat(",?", len(repos)-1)
	args := make([]any, 0, len(repos)+1)
	args = append(args, s.viewGen)
	for _, repo := range repos {
		args = append(args, repo)
	}
	rows, err := tx.QueryContext(ctx, `SELECT `+lookupNodeSummaryCols+` FROM nodes`+indexed+`
		WHERE view_gen = ?1 AND repo_prefix IN (?`+marks+`)`, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		n, err := scanNodeSummary(rows)
		if err != nil {
			return err
		}
		if !visit(n) {
			return nil
		}
	}
	return rows.Err()
}
