//! `21ci domains add | verify | status` and `21ci dns zone|records ...`.

use reqwest::Method;
use serde_json::{json, Value};

use super::deploy::{print_domains, service_id};
use super::host::normalize_host;
use super::{cell, App};
use crate::cli::{DnsCmd, DnsRecordsCmd, DnsZoneCmd, DomainsCmd};
use crate::error::{CliError, Result};
use crate::fmt;
use crate::project;

pub fn domains(app: &App, cmd: &DomainsCmd) -> Result<()> {
    match cmd {
        DomainsCmd::Add {
            host,
            project: pa,
            no_write,
        } => {
            let host = normalize_host(host)?;
            let eff = project::load(pa.file.as_deref(), pa.env.as_deref())?;
            let c = app.client()?;
            let id = service_id(&c, &eff)?;
            let h = c.put(&format!("/v1/services/{id}/hosts/{}", fmt::enc(&host)), &json!({}))?;
            if app.json {
                fmt::print_json(&h);
            } else {
                let mut h2 = h.clone();
                if h2.get("dns_records").is_none() {
                    if let Some(t) = h.get("verify_token").and_then(Value::as_str) {
                        h2["dns_records"] = json!([{"name": format!("_rt-verify.{host}"), "type": "TXT", "value": t}]);
                    }
                }
                print_domains(&[h2]);
            }
            if !no_write && !eff.p.domains.iter().any(|d| d.host == host) {
                let table = match &eff.env {
                    Some(e) => format!("env.{e}.domains"),
                    None => "domains".into(),
                };
                let mut text = std::fs::read_to_string(&eff.file)
                    .map_err(|e| CliError::usage(format!("{}: {e}", eff.file.display())))?;
                if !text.ends_with('\n') {
                    text.push('\n');
                }
                text.push_str(&format!("\n[[{table}]]\nhost = \"{host}\"\n"));
                std::fs::write(&eff.file, text).map_err(|e| CliError::usage(format!("{}: {e}", eff.file.display())))?;
                fmt::note(&format!("Added {host} to {}", eff.file.display()));
            }
        }
        DomainsCmd::Verify { host, project: pa } => {
            let host = normalize_host(host)?;
            let eff = project::load(pa.file.as_deref(), pa.env.as_deref())?;
            let c = app.client()?;
            let id = service_id(&c, &eff)?;
            let h = c.post(
                &format!("/v1/services/{id}/hosts/{}/verify", fmt::enc(&host)),
                &json!({}),
            )?;
            if app.json {
                fmt::print_json(&h);
            } else {
                print_domains(&[h]);
            }
        }
        DomainsCmd::Status { host, project: pa } => {
            let eff = project::load(pa.file.as_deref(), pa.env.as_deref())?;
            let c = app.client()?;
            let id = service_id(&c, &eff)?;
            let page = c.get(&format!("/v1/services/{id}/hosts"), &[])?;
            let mut items = page
                .get("items")
                .and_then(Value::as_array)
                .cloned()
                .or_else(|| page.as_array().cloned())
                .unwrap_or_default();
            if let Some(h) = host {
                let h = normalize_host(h)?;
                items.retain(|x| x.get("host").and_then(Value::as_str) == Some(h.as_str()));
            }
            if app.json {
                fmt::print_json(&Value::Array(items));
                return Ok(());
            }
            let rows: Vec<Vec<String>> = items
                .iter()
                .map(|h| {
                    let tls = h.get("tls").cloned().unwrap_or(Value::Null);
                    vec![
                        cell(h, "host"),
                        cell(h, "status"),
                        h.get("dns_check").map(fmt::compact).unwrap_or_else(|| "-".into()),
                        cell(&tls, "status"),
                        cell(&tls, "not_after"),
                    ]
                })
                .collect();
            fmt::emit(&fmt::table(&["HOST", "CLAIM", "DNS", "TLS", "EXPIRES"], &rows));
        }
    }
    Ok(())
}

pub fn dns(app: &App, cmd: &DnsCmd) -> Result<()> {
    let c = app.client()?;
    match cmd {
        DnsCmd::Zone { cmd } => match cmd {
            DnsZoneCmd::Add { zone } => {
                let z = c.post("/v1/dns/zones", &json!({"zone": zone}))?;
                if app.json {
                    fmt::print_json(&z);
                } else {
                    fmt::emitln(&format!(
                        "Zone {} ({}). Delegate it to: {}",
                        cell(&z, "zone"),
                        cell(&z, "status"),
                        z.get("nameservers").map(fmt::compact).unwrap_or_default()
                    ));
                }
            }
            DnsZoneCmd::List => {
                let z = c.get("/v1/dns/zones", &[])?;
                if app.json {
                    fmt::print_json(&z);
                } else {
                    let rows: Vec<Vec<String>> = z
                        .get("items")
                        .and_then(Value::as_array)
                        .map(|a| {
                            a.iter()
                                .map(|x| {
                                    vec![
                                        cell(x, "zone"),
                                        cell(x, "status"),
                                        x.get("nameservers").map(fmt::compact).unwrap_or_default(),
                                    ]
                                })
                                .collect()
                        })
                        .unwrap_or_default();
                    fmt::emit(&fmt::table(&["ZONE", "STATUS", "NAMESERVERS"], &rows));
                }
            }
            DnsZoneCmd::Rm { zone } => {
                c.delete(&format!("/v1/dns/zones/{}", fmt::enc(zone)), &[])?;
                if app.json {
                    fmt::print_json(&json!({"zone": zone, "deleted": true}));
                } else {
                    fmt::emitln(&format!("Zone {zone} removed."));
                }
            }
        },
        DnsCmd::Records { cmd } => match cmd {
            DnsRecordsCmd::List { zone } => {
                let r = c.get(&format!("/v1/dns/zones/{}/records", fmt::enc(zone)), &[])?;
                if app.json {
                    fmt::print_json(&r);
                } else {
                    let rows: Vec<Vec<String>> = r
                        .get("items")
                        .and_then(Value::as_array)
                        .map(|a| {
                            a.iter()
                                .map(|x| {
                                    vec![
                                        cell(x, "id"),
                                        cell(x, "name"),
                                        cell(x, "type"),
                                        cell(x, "ttl"),
                                        x.get("value").map(fmt::compact).unwrap_or_default(),
                                    ]
                                })
                                .collect()
                        })
                        .unwrap_or_default();
                    fmt::emit(&fmt::table(&["ID", "NAME", "TYPE", "TTL", "VALUE"], &rows));
                }
            }
            DnsRecordsCmd::Set {
                zone,
                name,
                kind,
                value,
                ttl,
            } => {
                let kind = kind.to_ascii_uppercase();
                let v = if value.trim_start().starts_with('{') {
                    serde_json::from_str::<Value>(value)
                        .map_err(|e| CliError::usage(format!("VALUE is not valid JSON: {e}")))?
                } else {
                    json!(value)
                };
                let mut body = json!({"name": name, "type": kind, "value": v});
                if let Some(t) = ttl {
                    body["ttl"] = json!(t);
                }
                let r = c
                    .send_json(
                        c.req(Method::POST, &format!("/v1/dns/zones/{}/records", fmt::enc(zone)))
                            .json(&body),
                    )?
                    .body;
                if app.json {
                    fmt::print_json(&r);
                } else {
                    fmt::emitln(&format!(
                        "Record {} {} {} set ({}).",
                        cell(&r, "name"),
                        cell(&r, "type"),
                        r.get("value").map(fmt::compact).unwrap_or_default(),
                        cell(&r, "id")
                    ));
                }
            }
            DnsRecordsCmd::Rm { zone, id } => {
                c.delete(
                    &format!("/v1/dns/zones/{}/records/{}", fmt::enc(zone), fmt::enc(id)),
                    &[],
                )?;
                if app.json {
                    fmt::print_json(&json!({"id": id, "deleted": true}));
                } else {
                    fmt::emitln(&format!("Record {id} removed."));
                }
            }
        },
    }
    Ok(())
}
