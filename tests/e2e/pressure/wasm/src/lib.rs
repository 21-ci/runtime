//! Pressure / abuse handler for the WASM executor.
//!
//! - `GET /mix`            CPU (200k mul-add) + 8 MiB alloc (touched) + 64 KiB response + 1 log line
//! - `GET /cpu?n=N`        N iterations of a dependent mul-add chain
//! - `GET /mem?mb=N`       allocate N MiB, touch every page
//! - `GET /io?kb=N`        drain the request body, log a line, stream an N KiB response
//! - `GET /loop`           infinite loop (must be killed by the CPU / wall limit)
//! - `GET /alloc?mb=1024`  try to allocate and touch 1 GiB (must be capped: 502 oom)
//! - `GET /spawn?n=N`      create N host resources (`fields`) at once: resource-table abuse
//! - `GET /huge?mb=N`      stream an N MiB response

#[allow(dead_code)]
mod http {
    include!("../../../../../fixtures/wasm/_shared/http.rs");
}

use std::hint::black_box;

use wasip2::exports::http::incoming_handler::Guest;
use wasip2::http::types::{Fields, IncomingRequest, OutgoingBody, OutgoingResponse, ResponseOutparam};

struct Component;

wasip2::http::proxy::export!(Component);

#[inline(never)]
fn spin(n: u64) -> u64 {
    let mut x: u64 = 0x9e37_79b9_7f4a_7c15;
    let mut i = 0u64;
    while i < n {
        x = black_box(x.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407));
        i += 1;
    }
    x
}

#[inline(never)]
fn alloc_touch(mb: usize) -> u64 {
    let len = mb * 1024 * 1024;
    let mut v: Vec<u8> = Vec::with_capacity(len);
    // SAFETY: u8 has no invalid bit patterns; every page is written below before it is read.
    unsafe { v.set_len(len) };
    let mut sum = 0u64;
    for i in (0..len).step_by(4096) {
        v[i] = (i & 0xff) as u8;
        sum = sum.wrapping_add(black_box(v[i]) as u64);
    }
    sum
}

fn stream(response_out: ResponseOutparam, total: u64) {
    let headers = Fields::new();
    headers.set("content-type", &[b"application/octet-stream".to_vec()]).expect("content-type");
    let response = OutgoingResponse::new(headers);
    response.set_status_code(200).expect("status");
    let body = response.body().expect("body");
    ResponseOutparam::set(response_out, Ok(response));
    let out = body.write().expect("stream");
    let chunk = [b'x'; 4096];
    let mut left = total;
    while left > 0 {
        let n = left.min(chunk.len() as u64) as usize;
        if out.blocking_write_and_flush(&chunk[..n]).is_err() {
            break; // client went away
        }
        left -= n as u64;
    }
    drop(out);
    let _ = OutgoingBody::finish(body, None);
}

fn log(line: &str) {
    let _ = wasip2::cli::stdout::get_stdout().blocking_write_and_flush(line.as_bytes());
}

impl Guest for Component {
    fn handle(request: IncomingRequest, response_out: ResponseOutparam) {
        let pq = http::path_and_query(&request);
        let (path, query) = http::split_query(&pq);
        let num = |k: &str, d: u64| http::query_param(query, k).and_then(|v| v.parse::<u64>().ok()).unwrap_or(d);
        match path {
            "/mix" => {
                let x = spin(200_000);
                let s = alloc_touch(8);
                log(&format!("mix {x} {s}\n"));
                stream(response_out, 64 * 1024);
            }
            "/cpu" => {
                let x = spin(num("n", 1_000_000));
                http::respond_text(response_out, 200, &format!("cpu {x}"));
            }
            "/mem" | "/alloc" => {
                let s = alloc_touch(num("mb", if path == "/alloc" { 1024 } else { 16 }) as usize);
                http::respond_text(response_out, 200, &format!("mem {s}"));
            }
            "/io" => {
                let kb = num("kb", 64);
                let body = http::read_body(request);
                log(&format!("io in={} out={}KiB\n", body.len(), kb));
                stream(response_out, kb * 1024);
            }
            "/loop" => {
                spin(u64::MAX);
                http::respond_text(response_out, 200, "unreachable");
            }
            "/spawn" => {
                let n = num("n", 1_000_000) as usize;
                let mut held = Vec::new();
                for _ in 0..n {
                    held.push(Fields::new());
                }
                http::respond_text(response_out, 200, &format!("spawned {}", held.len()));
            }
            "/huge" => stream(response_out, num("mb", 512) * 1024 * 1024),
            _ => http::respond_text(response_out, 200, "ok"),
        }
    }
}
