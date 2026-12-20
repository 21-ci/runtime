# Documentation

The documentation site (https://21-ci.github.io/runtime/) is built from this directory with [`mkdocs.yml`](../mkdocs.yml)
at the repository root. The pages are Markdown files here; the navigation is in `mkdocs.yml`.

Six pages are read on GitHub as well as on the site. They are the reference, not copies: the site links to them.

| Page | Topic |
|---|---|
| [api.md](api.md) | Control and invoke API: authentication, scopes, every route, error codes, invoke reasons |
| [cli.md](cli.md) | `21ci` command line client: install, contexts, every command, CI usage, exit codes |
| [config.md](config.md) | `rt.toml`: profiles, live vs restart keys, `make menuconfig` and `defconfig` |
| [deploy.md](deploy.md) | Running a node: Compose, Kubernetes, packages, environment, ports, metrics, backup, upgrade, security checklist |
| [handlers.md](handlers.md) | Guest code: Deno handler forms, `ctx`, `std:*` modules, limits, WASM component contract |
| [mcp.md](mcp.md) | MCP server for AI assistants: connecting clients, tools, transport |

Everything else under `docs/` is a site page (concepts, guides, tutorials, reference, FAQ, about). The `docs/assets/`
folder holds the site's logo, stylesheet and the API explorer script; `docs/assets/openapi.json` is generated on every
build from [`openapi/openapi.json`](../openapi/openapi.json) by [`scripts/docs_hooks.py`](../scripts/docs_hooks.py) and
is not committed.

## Start reading

- New operator: [quick start](getting-started/index.md), then [production](guides/production.md).
- Cluster operator: [create, join, fail over and renew certificates](deploy.md#multi-node-cluster).
- Service developer: [first service](getting-started/first-service.md), then [configure](guides/configure.md).
- AI client: [MCP](mcp.md); use scoped keys rather than a root token.

## Focused tests and benchmarks

Run checks on a build machine with enough disk for V8 and wasmtime. Start with the
smallest affected crate or test; a docs-only edit does not need a runtime rebuild.

```bash
scripts/test.sh --fast -- -p rt-config
cargo test -p rt-cluster --test ca_renewal
cargo test -p rt-cluster --test cluster_ops
```

Streaming upload, SSE and WebSocket forwarding checks are in the `rt-server` cluster
unit tests. Use a test-name filter when running that crate. WASM executor tests need
the fixtures built by `make fixtures`; `--fast` only skips rebuilding existing fixtures.

For HTTP load tests, start a release node and deploy the target sample first.
`make bench` lists scenarios; `scripts/bench.sh prf-01 --quick` checks a small WASM
hello setup. Use `oha`: the script's curl fallback is only a smoke check, not a comparable
benchmark. Record profile, reuse settings, concurrency, hardware and errors alongside latency.
Historical figures are not cluster capacity or failover measurements.

## Build

```bash
make docs-build    # strict build into target/site: any warning (broken link or anchor, missing snippet) fails
make docs-serve    # live preview at http://127.0.0.1:8000
make docs-check    # the strict build, plus a check that the site mentions no internal notes
```

Snippets in the pages (`--8<-- "sample/deno/hello/main.ts"`) include the real files of the repository, relative to its
root. A change to a sample, to `wit/rt-host.wit` or to a defconfig shows up in the site on the next build; check the
line ranges of included code after editing those files.

## Editing

- Every page has a level-1 heading, which becomes its title in the navigation.
- Link to other pages with relative `.md` paths. Link to files outside this directory (samples, `SECURITY.md`,
  `deploy/`) with their GitHub URL, because the site only contains `docs/`.
- Do not link to design notes or handoffs: they are not part of this repository.
- The tables in `api.md`, `deploy.md` and `config.md` are parsed by tests in `crates/`. Keep their columns and row
  names when you edit them, and run the crate tests that read them after the change.
