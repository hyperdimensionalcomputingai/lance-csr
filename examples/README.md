# Examples for lance-csr

## How to run the examples

With the released package, from the repository root (uv creates a temporary environment with lance-csr and its
dependencies):

```bash
uv run --with lance-csr python examples/basic_cypher.py
uv run --with lance-csr python examples/kg_traversal.py
uv run --with lance-csr python examples/lance_snapshots.py
```

With a local build, so the examples use your changes, set up `python/.venv` as in
[`python/DEVELOPMENT.md`](../python/DEVELOPMENT.md) and run them from it:

```bash
cd python
uv sync --locked --no-install-project
uv run --no-sync maturin develop
uv run --no-sync python ../examples/basic_cypher.py
```

## Examples

- `basic_cypher.py`: simple node filter and projection.

```bash
uv run --with lance-csr python examples/basic_cypher.py
```

- `kg_traversal.py`: multi-hop traversal on a small synthetic knowledge graph.

```bash
uv run --with lance-csr python examples/kg_traversal.py
```

- `lance_snapshots.py`: lazy Lance datasets, snapshots and `checkout_latest()`.

```bash
uv run --with lance-csr python examples/lance_snapshots.py
```

- `string_id_csr.py`: keep string business IDs in queries and results while building stable integer keys for
  CSR traversal, with Unicode IDs, repeat edges, validation errors, and `explain()` checks.

```bash
uv run --with lance-csr python examples/string_id_csr.py
```

- `namespace_lazy_lance.py`: lazy namespace-opened Lance datasets, managed versioning, pinning across
  `checkout_latest()`, and failing closed when access is revoked.

```bash
uv run --with lance-csr --with pylance python examples/namespace_lazy_lance.py
```

  A matching native Rust example lives in `crates/lance-csr/examples/namespace_lazy_lance.rs`:

```bash
cargo run -p lance-csr --example namespace_lazy_lance
```

- `graph_algorithms.py`: export the graph as CSR arrays, run PageRank and connected components with
  [icebug](https://github.com/Ladybug-Memory/icebug) (on macOS, `brew install libomp` first), and write the
  results back to the Lance node table as columns.

```bash
uv run --with lance-csr --with icebug --with networkx python examples/graph_algorithms.py
```
