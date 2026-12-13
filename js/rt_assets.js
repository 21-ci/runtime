// `std:assets` -- the service version's own static assets (`[assets]` in `21ci.toml`).
//
//   assets.get(path)      -> { path, contentType, size, bytes: Uint8Array } | null   exact path
//   assets.fetch(request) -> Response   GET/HEAD; `/dir/` -> `/dir/index.html`, `/about` -> `/about.html`;
//                                       404 when absent. With `run_worker_first` the handler decides,
//                                       then serves with `return assets.fetch(request)`.
export const assets = globalThis.__rt.assets;
