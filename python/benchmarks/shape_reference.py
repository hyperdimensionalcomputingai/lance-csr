# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The lance-csr Authors

"""Optional LadybugDB 0.24.1 reference for the synthetic shapes only."""

import re
from collections import Counter
from pathlib import Path

import lance
import pyarrow as pa

# Explicit inventory. A new query needs a reviewed translation, even when identical.
NAMES = set(
    """
unnamed_start_inline unnamed_start_where unnamed_end_inline unnamed_end_where
named_start_inline named_start_where named_end_inline named_end_where
rows_fwd rows_rev hop_cheap_first hop_hub_first count_fwd count_rev
match optional optional_where match_where far_filter_ids far_filter_notes
cross_filter_ids cross_filter_notes top_k_ids top_k_notes all_ids all_notes
hop_limit_ids hop_all_ids hop_limit_notes hop_all_notes hop_typed hop_untyped
hop_anonymous two_hop_typed two_hop_untyped three_hop_typed three_hop_untyped
mixed_typed mixed_untyped hop_type_typed hop_type_untyped
sparse_node_10pct sparse_node_01pct sparse_rel_10pct sparse_rel_01pct
tri_cheap_first tri_hub_first chain_cheap_first chain_hub_first
hist_factorizable hist_cross_eq hist_cross_lt hist_rel_base hist_rel_lt
deg_match deg_optional deg_chained_opt
extend_literal extend_param extend_param_where extend_param_uncached
citation_pairs citation_union
path_unread path_length_guard path_alias parallel_return single_loop split_cycle
reverse_only diamond_all shared_target outer_return outer_case outer_filter
optional_rebind optional_chain optional_count mixed_steps type_choice bound_zero
length_only endpoint_notes every_note citation_list citation_exists citation_label
""".split()
)


def translate(spec):
    name, q = spec["name"], spec["cypher"]
    if name not in NAMES and not re.fullmatch(
        r"(cycle|both_hubs|predicate)(_join)?_\d+", name
    ):
        raise ValueError(f"Unmapped shape: {name}")
    if name.startswith("predicate_"):
        # Start nodes have exactly one first edge. Distinct start ids implement
        # the existential predicate without a hub-sized correlated cross product.
        d = name.split("_")[-1]
        return (
            f"MATCH (a:Ring)-[:R{d}]->(b:Ring) WHERE a.role='start' "
            f"WITH a,b MATCH (b)-[:R{d}]->(c:Ring)-[:P{d}]->(z:Ring) "
            "WHERE z.id=a.id RETURN count(DISTINCT a.id)"
        )
    if name == "citation_pairs":
        # Each physical table contributes independently, even for identical keys.
        q = " UNION ALL ".join(
            q.replace(":CITED_IN", ":" + kind).replace("type(r)", "'CITED_IN'")
            for kind in ("entity_citations", "conflict_citations")
        )
    if name in {"citation_exists", "citation_list", "citation_label"}:
        if name == "citation_list":
            # Each source cites exactly one document in this fixture.
            return (
                "MATCH (:Entity {k:0})-[:entity_citations]->(d:Document) "
                "RETURN collect(d.k)"
            )
        return " UNION ALL ".join(
            part.replace(
                "CITED_IN",
                "entity_citations" if ":Entity" in part else "conflict_citations",
            )
            for part in q.split(" UNION ALL ")
        )
    if name in {"reverse_only", "diamond_all", "shared_target"}:
        q = (
            q.replace("allShortestPaths((", "(")
            .replace("shortestPath((", "(")
            .replace(")) RETURN", ") RETURN")
        )
        q = q.replace(
            "*1..3",
            "* ALL SHORTEST 1..3" if name == "diamond_all" else "* SHORTEST 1..3",
        )
    if name == "parallel_return":
        return (
            "MATCH (a:V {id:0})-[r:ARC]->(b)<-[s:ARC]-(z:V) "
            "WHERE a.id=z.id AND id(r)<>id(s) RETURN [a.id,b.id,z.id]"
        )
    if name == "split_cycle":
        # Expand both legal segment splits explicitly. The only cycle has length 3.
        return (
            "MATCH (a:V {id:3})-[:ARC]->(b)-[:ARC]->(c)-[:ARC]->(z:V) "
            "WHERE a.id=z.id UNWIND [b.id,c.id] AS k RETURN k"
        )
    if name in {"path_unread", "path_alias"}:
        token = " WITH " if name == "path_alias" else " RETURN "
        q = q.replace(token, " WHERE is_trail(p)" + token)
    if name == "path_length_guard":
        q = q.replace("WHERE ", "WHERE is_trail(p) AND ")
    if name in {
        "rows_fwd",
        "rows_rev",
        "count_fwd",
        "count_rev",
        "all_ids",
        "all_notes",
        "cross_filter_ids",
        "cross_filter_notes",
        "far_filter_ids",
        "far_filter_notes",
        "top_k_ids",
        "top_k_notes",
        "two_hop_typed",
        "two_hop_untyped",
        "three_hop_typed",
        "three_hop_untyped",
        "sparse_node_10pct",
        "sparse_node_01pct",
        "sparse_rel_10pct",
        "sparse_rel_01pct",
        "hist_rel_base",
        "hist_rel_lt",
    }:
        q = q.replace("MATCH ", "MATCH p = ", 1).replace(
            "WHERE ", "WHERE is_trail(p) AND ", 1
        )
    if name in {"chain_cheap_first", "chain_hub_first"}:
        q = q.replace("MATCH ", "MATCH p = ", 1).replace(
            " RETURN ", " WHERE is_trail(p) RETURN ", 1
        )
    if name in {"tri_cheap_first", "tri_hub_first"}:
        # Avoid Ladybug's triangle intersection collapsing parallel edges.
        return (
            "MATCH (a:Account)-[:S]->(c)-[r:T]->(b) "
            "WITH a.id AS src,b.id AS dst,id(r) AS used "
            "MATCH (x:Account)-[s:T]->(y:Account) "
            "WHERE x.id=src AND y.id=dst AND id(s)<>used RETURN count(*)"
        )
    if name in {"extend_param", "extend_param_uncached"}:
        q = q.replace(" {id: $anchor}", "").replace(
            "WHERE ", "WHERE a.id = $anchor AND ", 1
        )
    if name.startswith("hop_") and name.endswith("_first"):
        # Avoid Ladybug's triangle intersection collapsing parallel edges.
        # Project the open chain before closing on a fresh endpoint by key.
        anchor = re.search(r"name: '([^']+)'", q)[1]
        return (
            f"MATCH (a:Account {{name:'{anchor}'}})-[:S]->(c)-[r:T]->(b) "
            "WITH a.id AS src,b.id AS dst,id(r) AS used "
            "MATCH (x:Account)-[s:T]->(y:Account) "
            "WHERE x.id=src AND y.id=dst AND id(s)<>used RETURN count(*)"
        )
    # The ring's three layers are disjoint. Separate MATCH clauses in optional
    # and mixed queries may reuse edges. Do not apply a global uniqueness filter.
    q = re.sub(r"\*(\d+\.\.\d+)", r"* TRAIL \1", q)
    q = q.replace("[x IN nodes(p) | x.note]", "list_transform(nodes(p), x -> x.note)")
    q = q.replace("nodes(p) AS ids", "list_transform(nodes(p), x -> x.id) AS ids")
    q = q.replace("type(r)", "label(r)")
    # Compare LIMIT against the complete candidate bag. Retain the hidden key
    # for top-k notes, where the projection itself does not contain d.id.
    if name.startswith("top_k"):
        q = q.replace(" ORDER BY d.id LIMIT 10", ", d.id AS sort_key")
    return q.removesuffix(" LIMIT 10")


def load_graph(data: Path, graph, levels):
    import ladybug

    if ladybug.__version__ != "0.24.1":
        raise RuntimeError("Expected ladybug==0.24.1")
    db = ladybug.Database(":memory:", buffer_pool_size=2048 << 20, max_num_threads=2)
    conn = ladybug.Connection(db)
    conn.set_query_timeout(120000)

    def load(name, file, source=None, target=None):
        rows = lance.dataset(str(data / f"{file}.lance")).to_table()
        fields = list(rows.schema)
        if source:
            fields = fields[2:]
        columns = [
            f"`{f.name}` "
            + {pa.int64(): "INT64", pa.float64(): "DOUBLE", pa.string(): "STRING"}[
                f.type
            ]
            for f in fields
        ]
        if source:
            columns.insert(0, f"FROM {source} TO {target}")
            kind = "REL"
        else:
            columns.append(f"PRIMARY KEY({fields[0].name})")
            kind = "NODE"
        conn.execute(f"CREATE {kind} TABLE {name}({','.join(columns)})")
        conn.execute(f"COPY {name} FROM rows")

    if graph == "citations":
        load("Document", "document")
        for label in ("Entity", "Conflict"):
            load(label, label.lower())
            name = label.lower() + "_citations"
            load(name, name, label, "Document")
    else:
        label, file, rels = {
            "account": ("Account", "account", ["T", "S"]),
            "multigraph": ("V", "vertex", ["ARC", "LINK"]),
            "ring": ("Ring", "ring", [f"{r}{d}" for d in levels for r in "RP"]),
        }[graph]
        load(label, file)
        for rel in rels:
            load(rel, rel.lower(), label, label)
    return conn


def validate(conn):
    pattern = "MATCH p=(a:V {id:0})-[:ARC]->(b)<-[:ARC]-(a) "
    for query, n in [
        (pattern, 9),
        (pattern + "WHERE is_trail(p) ", 6),
        ("MATCH (a:V {id:0})-[:ARC]->(b) MATCH (b)<-[:ARC]-(a) ", 9),
        ("MATCH (a:V {id:2})-[:ARC* TRAIL 1..2]->(a) ", 1),
        ("MATCH (a:V {id:2})-[:ARC* TRAIL 0..0]->(b) WHERE a.id=b.id ", 1),
        ("MATCH (a:V {id:6})-[:ARC* SHORTEST 1..1]-(b:V {id:7}) ", 1),
        ("MATCH (a:V {id:8})-[:ARC* ALL SHORTEST 1..3]->(b:V {id:11}) ", 3),
    ]:
        assert conn.execute(query + "RETURN count(*)").get_all() == [[n]], query


def freeze(v):
    return tuple(map(freeze, v)) if isinstance(v, (list, tuple)) else v


def compare(spec, table, reference):
    """Compare projections positionally. Arrow column aliases differ across engines."""
    name = spec["name"]
    rows = list(zip(*(col.to_pylist() for col in table.columns), strict=True))
    if name.startswith("top_k"):
        keys = {freeze(row[:-1]): row[-1] for row in reference}
        assert [keys[freeze(row)] for row in rows] == sorted(
            row[-1] for row in reference
        )[:10]
        reference = [row[:-1] for row in reference]
    limited = " LIMIT " in spec["cypher"]
    got = Counter(map(freeze, rows))
    want = Counter(map(freeze, reference))
    missing = Counter() if limited else want - got
    extra = got - want
    if missing or extra or (limited and len(rows) != min(10, len(reference))):
        raise AssertionError(
            {
                "name": name,
                "actual": len(rows),
                "reference": len(reference),
                "missing": list(missing.items())[:3],
                "extra": list(extra.items())[:3],
            }
        )


def cross_check(data, meta, record):
    """Load each schema once. Reuse each reference across the two storage modes."""
    import shapes

    specs = [s for g in shapes.groups(meta) for s in g["queries"]]
    mappings = {s["name"]: translate(s) for s in specs}
    checked = passed = 0
    for graph in ("multigraph", "account", "ring", "citations"):
        conn = load_graph(data, graph, meta["levels"])
        engines = {}
        try:
            if graph == "multigraph":
                validate(conn)
            for spec in specs:
                if spec["graph"].removesuffix("_reference") != graph:
                    continue
                name = spec["name"]
                query = mappings[name]
                params = spec.get("params") or (
                    {"target": 9} if name == "optional_rebind" else {}
                )
                context = dict(
                    name=name,
                    graph=spec["graph"],
                    csr=spec["csr"],
                    cypher=spec["cypher"],
                    reference=query,
                    params=params,
                )
                try:
                    reference = conn.execute(query, params).get_all()
                except Exception as exc:
                    record(
                        {
                            **context,
                            "mode": "ladybug",
                            "status": "FAIL",
                            "error": repr(exc),
                        },
                        None,
                    )
                    continue
                checked += 1
                success = True
                schema = None
                for mode in ("memory", "lazy"):
                    key = (spec["graph"], mode, spec["csr"])
                    if key not in engines:
                        engines[key] = shapes.engine_for(data, *key)
                    engine = engines[key]
                    try:
                        table = shapes.execute_checked(engine, spec)
                        if "expected" in spec:
                            shapes.check_rows(table, spec["expected"])
                        if schema is not None and table.schema != schema:
                            raise AssertionError((table.schema, schema))
                        schema = table.schema
                        compare(spec, table, reference)
                    except Exception as exc:
                        success = False
                        record(
                            {
                                **context,
                                "mode": mode,
                                "status": "FAIL",
                                "error": repr(exc),
                            },
                            engine,
                        )
                    else:
                        record({**context, "mode": mode, "status": "PASS"}, engine)
                passed += success
        finally:
            conn.close()
    print(f"{checked}/{len(specs)} cross-checked, {passed} passed both modes")
    if checked != len(specs) or passed != checked:
        raise AssertionError(f"{len(specs) - passed} shapes failed")


if __name__ == "__main__":
    import json
    import sys

    root = Path(sys.argv[1])
    cross_check(
        root,
        json.loads((root / "meta.json").read_text()),
        lambda result, _: print(json.dumps(result), flush=True),
    )
