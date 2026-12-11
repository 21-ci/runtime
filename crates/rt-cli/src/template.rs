//! `21ci init` templates. The sources are the repository samples (`sample/…`), embedded at
//! compile time; READMEs and build scripts are written for a standalone project (they mention
//! `21ci push`, not the repo's `deploy.sh`).

use clap::ValueEnum;

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum Template {
    /// Deno handler `export default (req, ctx)` (sample/deno/hello).
    #[value(name = "deno")]
    Deno,
    /// Deno handler with `std:kv` state (sample/deno/kv-counter).
    #[value(name = "deno-kv")]
    DenoKv,
    /// Rust `wasi:http` component (sample/wasm/rust-hello).
    #[value(name = "wasm-rust")]
    WasmRust,
    /// JavaScript component built with `jco componentize` (sample/wasm/js-componentize).
    #[value(name = "wasm-js")]
    WasmJs,
    /// Astro static site plus a Functions handler, deployed with `21ci deploy`.
    #[value(name = "astro-functions")]
    AstroFunctions,
    /// Single-page app with an `/api/*` handler.
    #[value(name = "spa-api")]
    SpaApi,
    /// API with SQL migrations, a cron schedule and a queue consumer.
    #[value(name = "api-sql-cron")]
    ApiSqlCron,
    /// Telegram bot webhook.
    #[value(name = "telegram-bot")]
    TelegramBot,
    /// Handler calling an AI provider.
    #[value(name = "ai")]
    Ai,
    /// WebSocket chat on a durable object.
    #[value(name = "websocket")]
    Websocket,
}

impl Template {
    /// Templates driven by `21ci.toml` and `21ci deploy`.
    pub fn is_project(self) -> bool {
        !matches!(
            self,
            Template::Deno | Template::DenoKv | Template::WasmRust | Template::WasmJs
        )
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Template::Deno => "deno",
            Template::DenoKv => "deno-kv",
            Template::WasmRust => "wasm-rust",
            Template::WasmJs => "wasm-js",
            Template::AstroFunctions => "astro-functions",
            Template::SpaApi => "spa-api",
            Template::ApiSqlCron => "api-sql-cron",
            Template::TelegramBot => "telegram-bot",
            Template::Ai => "ai",
            Template::Websocket => "websocket",
        }
    }
}

pub struct File {
    pub path: String,
    pub content: String,
    pub executable: bool,
}

fn file(path: &str, content: impl Into<String>) -> File {
    File {
        path: path.to_string(),
        content: content.into(),
        executable: false,
    }
}

fn script(path: &str, content: impl Into<String>) -> File {
    File {
        path: path.to_string(),
        content: content.into(),
        executable: true,
    }
}

/// Files of `template` for a project called `name` (a valid service slug).
pub fn files(template: Template, name: &str) -> Vec<File> {
    let mut v = match template {
        Template::Deno => vec![
            file("main.ts", include_str!("../../../sample/deno/hello/main.ts")),
            file(
                "README.md",
                deno_readme(
                    name,
                    "Form A handler (`export default async function (req, ctx)`).",
                    "'/x?name=Ada'",
                ),
            ),
        ],
        Template::DenoKv => vec![
            file("main.ts", include_str!("../../../sample/deno/kv-counter/main.ts")),
            file(
                "README.md",
                deno_readme(
                    name,
                    "A counter that keeps its state in `std:kv` (get / set with TTL / delete / list).",
                    "'/?key=visits&action=increment'",
                ),
            ),
        ],
        Template::WasmRust => wasm_rust(name),
        Template::WasmJs => wasm_js(name),
        t => project(t, name),
    };
    v.sort_by(|a, b| a.path.cmp(&b.path));
    v
}

const GITIGNORE: &str = ".dev.vars*\n!.dev.vars.example\nnode_modules\ndist\n.21ci\n";

const SPA_API_MAIN: &str = r#"// API of the app: only /api/* reaches this handler (run_worker_first); everything else is a static asset.
export default async function (req: Request): Promise<Response> {
  const url = new URL(req.url);
  if (url.pathname === "/api/hello") {
    return Response.json({ message: "Hello from the API", at: new Date().toISOString() });
  }
  return Response.json({ error: "not found" }, { status: 404 });
}
"#;

/// Today as `YYYY-MM-DD` (UTC).
fn today() -> String {
    let ms = crate::fmt::epoch_ms(std::time::SystemTime::now());
    crate::fmt::ts_s(ms)[..10].to_string()
}

fn project(t: Template, name: &str) -> Vec<File> {
    let date = today();
    let head = format!("name = \"{name}\"\ncompatibility_date = \"{date}\"\n");
    let (toml, vars_example, mut extra): (String, &str, Vec<File>) = match t {
        Template::AstroFunctions => (
            format!(
                "{head}main = \"functions/main.ts\"\n\n[build]\ncommand = \"npm run build\"\nwatch_dir = [\"src\", \"functions\"]\n\n\
                 [assets]\ndirectory = \"dist\"\nhtml_handling = \"auto-trailing-slash\"\nnot_found_handling = \"404-page\"\nrun_worker_first = [\"/api/*\"]\n\n\
                 # [[domains]]\n# host = \"www.example.com\"\n"
            ),
            "# Secrets for `21ci dev` (copy to .dev.vars; never commit it)\n",
            vec![
                file("functions/main.ts", SPA_API_MAIN),
                file(
                    "package.json",
                    format!("{{\n  \"name\": \"{name}\",\n  \"private\": true,\n  \"type\": \"module\",\n  \"scripts\": {{\n    \"dev\": \"astro dev\",\n    \"build\": \"astro build\"\n  }},\n  \"dependencies\": {{\n    \"astro\": \"^5.0.0\"\n  }}\n}}\n"),
                ),
                file("astro.config.mjs", "import { defineConfig } from \"astro/config\";\n\nexport default defineConfig({});\n"),
                file(
                    "src/pages/index.astro",
                    format!("---\n---\n<html lang=\"en\">\n  <head><meta charset=\"utf-8\" /><title>{name}</title></head>\n  <body>\n    <h1>{name}</h1>\n    <p>Static page served from assets; <a href=\"/api/hello\">/api/hello</a> runs a function.</p>\n  </body>\n</html>\n"),
                ),
            ],
        ),
        Template::SpaApi => (
            format!(
                "{head}main = \"api/main.ts\"\n\n[build]\ncommand = \"npm run build\"\nwatch_dir = [\"src\", \"api\"]\n\n\
                 [assets]\ndirectory = \"dist\"\nnot_found_handling = \"single-page-application\"\nrun_worker_first = [\"/api/*\"]\n"
            ),
            "# Secrets for `21ci dev` (copy to .dev.vars; never commit it)\n",
            vec![
                file("api/main.ts", SPA_API_MAIN),
                file(
                    "package.json",
                    format!("{{\n  \"name\": \"{name}\",\n  \"private\": true,\n  \"type\": \"module\",\n  \"scripts\": {{\n    \"dev\": \"vite\",\n    \"build\": \"vite build\"\n  }},\n  \"devDependencies\": {{\n    \"vite\": \"^6.0.0\"\n  }}\n}}\n"),
                ),
                file(
                    "index.html",
                    format!("<!doctype html>\n<html lang=\"en\">\n  <head><meta charset=\"utf-8\" /><title>{name}</title></head>\n  <body>\n    <div id=\"app\"></div>\n    <script type=\"module\" src=\"/src/main.js\"></script>\n  </body>\n</html>\n"),
                ),
                file(
                    "src/main.js",
                    "const res = await fetch(\"/api/hello\");\ndocument.querySelector(\"#app\").textContent = (await res.json()).message;\n",
                ),
            ],
        ),
        Template::ApiSqlCron => (
            format!(
                "{head}main = \"main.ts\"\n\n[[migrations]]\ndir = \"migrations\"\n\n[[schedules]]\nid = \"cleanup\"\nevery = \"1h\"\n\n\
                 [queues]\ntopics = [{{ name = \"{name}.created\" }}]\nconsumers = [{{ topic = \"{name}.created\", group = \"worker\", max_retries = 5, dlq = true }}]\n"
            ),
            "# Secrets for `21ci dev` (copy to .dev.vars; never commit it)\n",
            vec![
                file(
                    "main.ts",
                    "import { sql } from \"std:sql\";\n\nexport default {\n  async fetch(req: Request): Promise<Response> {\n    const rows = await sql.query(\"SELECT id, title FROM items ORDER BY id\", []);\n    return Response.json({ items: rows });\n  },\n  async scheduled(): Promise<void> {\n    await sql.execute(\"DELETE FROM items WHERE done = 1\", []);\n  },\n  async queue(batch: { messages: unknown[] }): Promise<void> {\n    for (const _m of batch.messages) {\n      // handle one message\n    }\n  },\n};\n",
                ),
                file(
                    "migrations/0001_init.sql",
                    "CREATE TABLE IF NOT EXISTS items (\n  id INTEGER PRIMARY KEY,\n  title TEXT NOT NULL,\n  done INTEGER NOT NULL DEFAULT 0\n);\n",
                ),
            ],
        ),
        Template::TelegramBot => (
            format!(
                "{head}main = \"main.ts\"\n\n[secrets]\nrequired = [\"TELEGRAM_BOT_TOKEN\", \"TELEGRAM_WEBHOOK_SECRET\"]\n\n[egress]\nallowed_hosts = [\"api.telegram.org\"]\n"
            ),
            "TELEGRAM_BOT_TOKEN=123456:replace-me\nTELEGRAM_WEBHOOK_SECRET=replace-me\n",
            vec![file(
                "main.ts",
                "// Telegram webhook: set it with setWebhook(url = <service URL>, secret_token = TELEGRAM_WEBHOOK_SECRET).\nexport default async function (req: Request): Promise<Response> {\n  if (req.method !== \"POST\") return new Response(\"ok\");\n  if (req.headers.get(\"x-telegram-bot-api-secret-token\") !== Deno.env.get(\"TELEGRAM_WEBHOOK_SECRET\")) {\n    return new Response(\"forbidden\", { status: 403 });\n  }\n  const update = await req.json();\n  const msg = update.message;\n  if (msg?.text) {\n    await fetch(`https://api.telegram.org/bot${Deno.env.get(\"TELEGRAM_BOT_TOKEN\")}/sendMessage`, {\n      method: \"POST\",\n      headers: { \"content-type\": \"application/json\" },\n      body: JSON.stringify({ chat_id: msg.chat.id, text: `you said: ${msg.text}` }),\n    });\n  }\n  return new Response(\"ok\");\n}\n",
            )],
        ),
        Template::Ai => (
            format!(
                "{head}main = \"main.ts\"\n\n[limits]\nwall_time = \"120s\"\n\n[secrets]\nrequired = [\"OPENAI_API_KEY\"]\n\n[egress]\nallowed_hosts = [\"api.openai.com\", \"api.anthropic.com\"]\n"
            ),
            "OPENAI_API_KEY=sk-replace-me\n",
            vec![file(
                "main.ts",
                "export default async function (req: Request): Promise<Response> {\n  const { prompt } = await req.json().catch(() => ({ prompt: \"\" }));\n  if (!prompt) return Response.json({ error: \"send {\\\"prompt\\\": \\\"...\\\"}\" }, { status: 400 });\n  const r = await fetch(\"https://api.openai.com/v1/chat/completions\", {\n    method: \"POST\",\n    headers: {\n      \"content-type\": \"application/json\",\n      authorization: `Bearer ${Deno.env.get(\"OPENAI_API_KEY\")}`,\n    },\n    body: JSON.stringify({ model: \"gpt-4o-mini\", messages: [{ role: \"user\", content: prompt }] }),\n  });\n  return Response.json(await r.json(), { status: r.status });\n}\n",
            )],
        ),
        Template::Websocket => (
            format!(
                "{head}main = \"main.ts\"\ndurable = true\n\n[triggers]\nwebsocket = true\n\n[ws]\nallowed_origins = [\"https://chat.example.com\"]\n"
            ),
            "# Secrets for `21ci dev` (copy to .dev.vars; never commit it)\n",
            vec![file(
                "main.ts",
                "// Chat room: see sample/apps/chat-room in the runtime repository for the full WebSocket handler contract.\nexport default async function (req: Request): Promise<Response> {\n  if (req.headers.get(\"upgrade\") !== \"websocket\") {\n    return new Response(\"connect with a WebSocket\", { status: 426 });\n  }\n  return new Response(null, { status: 101 });\n}\n",
            )],
        ),
        Template::Deno | Template::DenoKv | Template::WasmRust | Template::WasmJs => unreachable!("not a project template"),
    };
    let mut v = vec![
        file("21ci.toml", toml),
        file(".dev.vars.example", vars_example),
        file(".gitignore", GITIGNORE),
        file(
            "README.md",
            format!("# {name}\n\n```bash\n21ci dev                 # local node, watch, redeploy\n21ci deploy --create    # build, upload assets, apply 21ci.toml\n```\n\nConfiguration is in `21ci.toml` (schema: `21ci config schema`; check: `21ci config check`).\n"),
        ),
    ];
    v.append(&mut extra);
    v
}

fn deno_readme(name: &str, what: &str, invoke_path: &str) -> String {
    format!(
        "# {name}\n\n{what}\n\n## Deploy\n\n```bash\n21ci push . --service {name} --create\n```\n\n\
         `--create` makes the service the first time; later pushes upload a new version and make it live.\n\n\
         ## Invoke\n\n```bash\n21ci invoke {name} {invoke_path}\n```\n\n\
         ## Next\n\n```bash\n21ci logs {name} -f              # follow the logs\n\
         21ci versions {name}             # list versions\n21ci rollback {name}             # back to the previous version\n```\n\n\
         The handler contract is in the runtime repository: docs/handlers.md.\n"
    )
}

fn wasm_rust(name: &str) -> Vec<File> {
    let krate = format!("{name}-wasm");
    let lib = krate.replace('-', "_");
    let cargo = include_str!("../../../sample/wasm/rust-hello/Cargo.toml")
        .replace("name = \"rust-hello-wasm\"", &format!("name = \"{krate}\""));
    let out = format!("target/wasm32-wasip2/release/{lib}.wasm");
    let build = format!(
        "#!/usr/bin/env bash\n# Build the Rust WASI P2 `wasi:http` component.\nset -euo pipefail\n\ncd \"$(dirname \"${{BASH_SOURCE[0]}}\")\"\n\n\
         command -v cargo >/dev/null || {{ echo \"error: cargo not found (install Rust: https://rustup.rs)\" >&2; exit 1; }}\n\n\
         if command -v rustup >/dev/null && ! rustup target list --installed 2>/dev/null | grep -qx wasm32-wasip2; then\n  rustup target add wasm32-wasip2\nfi\n\n\
         cargo build --release --target wasm32-wasip2\n\nOUT=\"{out}\"\n\
         [[ -f \"$OUT\" ]] || {{ echo \"error: $OUT was not produced\" >&2; exit 1; }}\n\
         echo \"Built $OUT ($(wc -c <\"$OUT\" | tr -d ' ') bytes)\"\n\n\
         # The runtime rejects (422 invalid_artifact) a component without wasi:http/incoming-handler\n\
         # or with imports outside wasi:http, wasi:io, wasi:clocks, wasi:random,\n\
         # wasi:cli/{{environment,stdout,stderr}} and std:host/*. With wasm-tools installed:\n\
         #   wasm-tools component wit \"$OUT\"\n\n\
         echo\necho \"Deploy with:\"\necho \"  21ci push $OUT --service {name} --create\"\n"
    );
    vec![
        file("Cargo.toml", cargo),
        file("src/lib.rs", include_str!("../../../sample/wasm/rust-hello/src/lib.rs")),
        script("build.sh", build),
        file(
            "README.md",
            format!(
                "# {name}\n\nA WASI Preview 2 HTTP component written in Rust, for a `wasm` service.\n\n\
                 ## Build\n\n```bash\n./build.sh\n```\n\nProduces `{out}`.\n\n\
                 ## Deploy\n\n```bash\n21ci push {out} --service {name} --create\n```\n\n\
                 ## Invoke\n\n```bash\n21ci invoke {name} '/?name=Ferris'\n```\n\n\
                 The component exports `wasi:http/incoming-handler`; the guest sees `/{{rest}}?{{query}}` (the runtime strips `/s/{name}`).\n\
                 Keep the import set inside what the runtime allows (see the header of `src/lib.rs`).\n"
            ),
        ),
    ]
}

fn wasm_js(name: &str) -> Vec<File> {
    let package =
        include_str!("../../../sample/wasm/js-componentize/package.json").replace("js-componentize-example", name);
    let build = format!(
        "#!/usr/bin/env bash\n# Build src/app.js into a WASI P2 `wasi:http` component with `jco componentize`.\nset -euo pipefail\n\n\
         cd \"$(dirname \"${{BASH_SOURCE[0]}}\")\"\n\n\
         command -v node >/dev/null || {{ echo \"error: node not found (need Node.js >= 20)\" >&2; exit 1; }}\n\
         command -v npm  >/dev/null || {{ echo \"error: npm not found\" >&2; exit 1; }}\n\n\
         if [[ ! -d node_modules ]]; then\n  echo \"Installing dependencies (npm install)...\"\n  npm install --no-audit --no-fund\nfi\n\n\
         mkdir -p dist\n\n\
         # --disable stdio: the stdio feature would import wasi:cli/stdin and wasi:cli/terminal-*, which the\n\
         # runtime does not allow (trade-off: console.log output is not captured).\n\
         npx --no-install jco componentize src/app.js \\\n  --wit wit \\\n  --world-name hello \\\n  --disable stdio \\\n  --out dist/app.wasm\n\n\
         OUT=\"dist/app.wasm\"\n[[ -f \"$OUT\" ]] || {{ echo \"error: $OUT was not produced\" >&2; exit 1; }}\n\
         echo \"Built $OUT ($(wc -c <\"$OUT\" | tr -d ' ') bytes)\"\n\n\
         echo\necho \"Deploy with:\"\necho \"  21ci push $OUT --service {name} --create\"\n"
    );
    vec![
        file("src/app.js", include_str!("../../../sample/wasm/js-componentize/src/app.js")),
        file("wit/world.wit", include_str!("../../../sample/wasm/js-componentize/wit/world.wit")),
        file("wit/deps/wasi-clocks/package.wit", include_str!("../../../sample/wasm/js-componentize/wit/deps/wasi-clocks/package.wit")),
        file("wit/deps/wasi-http/package.wit", include_str!("../../../sample/wasm/js-componentize/wit/deps/wasi-http/package.wit")),
        file("wit/deps/wasi-io/package.wit", include_str!("../../../sample/wasm/js-componentize/wit/deps/wasi-io/package.wit")),
        file("package.json", package),
        script("build.sh", build),
        file(
            "README.md",
            format!(
                "# {name}\n\nA JavaScript handler compiled to a WASI Preview 2 HTTP component with\n\
                 [`jco componentize`](https://github.com/bytecodealliance/jco), for a `wasm` service.\n\n\
                 ## Build\n\n```bash\n./build.sh        # needs Node.js >= 20\n```\n\nProduces `dist/app.wasm`.\n\n\
                 ## Deploy\n\n```bash\n21ci push dist/app.wasm --service {name} --create\n```\n\n\
                 ## Invoke\n\n```bash\n21ci invoke {name} '/?name=Ada'\n```\n\n\
                 This is not the Deno contract: the handler listens for the service-worker style `fetch` event; there is no `ctx`,\n\
                 no `std:*` imports and no `Deno.*`.\n"
            ),
        ),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_template_has_files_and_none_mentions_deploy_sh() {
        for t in [
            Template::Deno,
            Template::DenoKv,
            Template::WasmRust,
            Template::WasmJs,
            Template::AstroFunctions,
            Template::SpaApi,
            Template::ApiSqlCron,
            Template::TelegramBot,
            Template::Ai,
            Template::Websocket,
        ] {
            let fs = files(t, "demo");
            assert!(!fs.is_empty());
            for f in &fs {
                assert!(!f.path.starts_with('/') && !f.path.contains(".."), "{}", f.path);
                if f.path != "src/lib.rs" && !f.path.ends_with(".wit") {
                    assert!(!f.content.contains("deploy.sh"), "{}: {}", t.as_str(), f.path);
                }
            }
            assert!(fs.iter().any(|f| f.path == "README.md"));
        }
    }

    #[test]
    fn files_are_sorted() {
        let fs = files(Template::WasmJs, "demo");
        let paths: Vec<_> = fs.iter().map(|f| f.path.as_str()).collect();
        let mut sorted = paths.clone();
        sorted.sort();
        assert_eq!(paths, sorted);
    }

    #[test]
    fn project_templates_write_a_valid_config_and_ignore_dev_vars() {
        for t in [
            Template::AstroFunctions,
            Template::SpaApi,
            Template::ApiSqlCron,
            Template::TelegramBot,
            Template::Ai,
            Template::Websocket,
        ] {
            let fs = files(t, "demo");
            let get = |p: &str| {
                fs.iter()
                    .find(|f| f.path == p)
                    .unwrap_or_else(|| panic!("{} lacks {p}", t.as_str()))
            };
            let eff = crate::project::parse(&get("21ci.toml").content, None, "21ci.toml").unwrap();
            assert_eq!(eff.slug, "demo");
            assert!(get(".gitignore").content.contains(".dev.vars*\n!.dev.vars.example"));
            get(".dev.vars.example");
            let main = eff.p.main.clone().unwrap_or_else(|| "main.ts".into());
            get(&main);
        }
    }
}
