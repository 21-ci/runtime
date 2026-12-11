//! `21ci cluster create | token | join | status | nodes | leave` and `21ci witness --join`:
//! the multi-node control API (`/v1/cluster*`, operator only).

use serde_json::{json, Value};

use super::App;
use crate::cli::{ClusterCmd, WitnessArgs};
use crate::error::{CliError, Result};
use crate::fmt;

/// Check `HOST`, `HOST:PORT`, `[v6]` or `[v6]:PORT`: no scheme, path, userinfo or whitespace, port 1..=65535.
/// The server does the full normalization; this only fails early on obvious mistakes.
pub fn check_address(flag: &str, addr: &str) -> Result<String> {
    let a = addr.trim();
    let bad = |why: &str| CliError::usage(format!("invalid {flag} `{addr}`: {why}"));
    if a.is_empty() {
        return Err(bad("empty"));
    }
    if a.len() > 253 {
        return Err(bad("too long"));
    }
    if a.contains("://") || a.contains('/') || a.contains('@') || a.contains(char::is_whitespace) {
        return Err(bad("expected HOST[:PORT], without scheme, path or userinfo"));
    }
    let port = if let Some(rest) = a.strip_prefix('[') {
        match rest.split_once(']') {
            Some((_, "")) => None,
            Some((_, p)) => Some(p.strip_prefix(':').ok_or_else(|| bad("expected `]:PORT`"))?),
            None => return Err(bad("unterminated `[`")),
        }
    } else if a.matches(':').count() == 1 {
        a.split_once(':')
            .map(|(h, p)| (h, p))
            .filter(|(h, _)| !h.is_empty())
            .map(|(_, p)| p)
            .or(Some(""))
    } else {
        None
    };
    if let Some(p) = port {
        match p.parse::<u16>() {
            Ok(n) if n > 0 => {}
            _ => return Err(bad("port must be 1-65535")),
        }
    }
    Ok(a.to_string())
}

fn join_body(
    token: &str,
    address: &Option<String>,
    advertise: &str,
    region: &Option<String>,
    zone: &Option<String>,
    priority: Option<u8>,
) -> Result<Value> {
    let mut b = json!({"token": token.trim(), "advertise_addr": check_address("--advertise", advertise)?});
    if let Some(a) = address {
        b["address"] = json!(check_address("--address", a)?);
    }
    if let Some(r) = region {
        b["region"] = json!(r);
    }
    if let Some(z) = zone {
        b["zone"] = json!(z);
    }
    if let Some(p) = priority {
        check_priority(p)?;
        b["priority"] = json!(p);
    }
    Ok(b)
}

fn check_priority(p: u8) -> Result<()> {
    if p > 100 {
        return Err(CliError::usage("--priority must be 0-100"));
    }
    Ok(())
}

fn do_join(app: &App, body: &Value) -> Result<()> {
    let v = app.client()?.post("/v1/cluster/join", body)?;
    if app.json {
        fmt::print_json(&v);
    } else {
        fmt::emitln("Joining the cluster: this node is syncing. Check progress with `cluster status`.");
    }
    Ok(())
}

pub fn witness(app: &App, a: &WitnessArgs) -> Result<()> {
    let body = join_body(&a.join, &a.address, &a.advertise, &a.region, &a.zone, None)?;
    do_join(app, &body)
}

pub fn run(app: &App, cmd: &ClusterCmd) -> Result<()> {
    match cmd {
        ClusterCmd::Create {
            name,
            advertise,
            region,
            zone,
            priority,
        } => {
            let mut b = json!({"name": name, "advertise_addr": check_address("--advertise", advertise)?});
            if let Some(r) = region {
                b["region"] = json!(r);
            }
            if let Some(z) = zone {
                b["zone"] = json!(z);
            }
            if let Some(p) = priority {
                check_priority(*p)?;
                b["priority"] = json!(p);
            }
            let v = app.client()?.post("/v1/cluster", &b)?;
            if app.json {
                fmt::print_json(&v);
            } else {
                fmt::emitln(&format!("Cluster \"{name}\" created. Add nodes with `cluster token`."));
                print_status(&v);
            }
        }
        ClusterCmd::Token { role, ttl } => {
            let v = app
                .client()?
                .post("/v1/cluster/join-tokens", &json!({"role": role, "ttl_secs": ttl}))?;
            if app.json {
                fmt::print_json(&v);
            } else {
                let token = v.get("token").and_then(Value::as_str).unwrap_or("");
                fmt::emitln(token);
                fmt::note(&format!(
                    "Join token ({role}), valid {ttl}s, shown once. On the new node: rt cluster join <token> --advertise <host:port>"
                ));
            }
        }
        ClusterCmd::Join {
            token,
            address,
            advertise,
            region,
            zone,
            priority,
        } => do_join(app, &join_body(token, address, advertise, region, zone, *priority)?)?,
        ClusterCmd::Status => {
            let v = app.client()?.get("/v1/cluster", &[])?;
            if app.json {
                fmt::print_json(&v);
            } else {
                print_status(&v);
            }
        }
        ClusterCmd::Nodes => {
            let v = app.client()?.get("/v1/cluster/nodes", &[])?;
            if app.json {
                fmt::print_json(&v);
                return Ok(());
            }
            let items = v.as_array().or_else(|| v.get("items").and_then(Value::as_array));
            match items {
                Some(n) if !n.is_empty() => {
                    let rows: Vec<Vec<String>> = n
                        .iter()
                        .map(|x| {
                            let leader = x.get("is_leader").and_then(Value::as_bool).unwrap_or(false);
                            vec![
                                fmt::str_field(x, "id"),
                                fmt::str_field(x, "name"),
                                fmt::str_field(x, "role"),
                                fmt::str_field(x, "state"),
                                if leader { "leader".into() } else { "-".into() },
                                fmt::str_field(x, "priority"),
                                fmt::str_field(x, "advertise_addr"),
                                fmt::str_field(x, "repl_lag_secs"),
                            ]
                        })
                        .collect();
                    fmt::emit(&fmt::table(
                        &["ID", "NAME", "ROLE", "STATE", "LEADER", "PRIORITY", "ADDRESS", "LAG(s)"],
                        &rows,
                    ));
                }
                _ => fmt::note("No nodes found."),
            }
        }
        ClusterCmd::Leave => {
            let v = app.client()?.post("/v1/cluster/leave", &json!({}))?;
            if app.json {
                fmt::print_json(&v);
            } else {
                fmt::emitln("This node left the cluster.");
            }
        }
    }
    Ok(())
}

fn print_status(v: &Value) {
    let mut rows = vec![
        ("Mode", fmt::str_field(v, "mode")),
        ("Cluster", fmt::str_field(v, "name")),
        ("Node", fmt::str_field(v, "node_id")),
        ("Leader", fmt::str_field(v, "leader_id")),
        ("Term", fmt::str_field(v, "term")),
        ("Epoch", fmt::str_field(v, "epoch")),
        ("Quorum", fmt::str_field(v, "has_quorum")),
        ("Voters", fmt::str_field(v, "voters")),
    ];
    if let Some(w) = v.get("warning").and_then(Value::as_str) {
        rows.push(("Warning", w.to_string()));
    }
    fmt::emit(&fmt::kv(&rows));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn addresses() {
        for ok in [
            "1.2.3.4",
            "1.2.3.4:7946",
            "[::1]:7946",
            "[::1]",
            "node.example.com",
            "node.example.com:7000",
        ] {
            assert_eq!(check_address("--advertise", ok).unwrap(), ok);
        }
        for bad in [
            "",
            "http://a.b",
            "a.b/x",
            "u@a.b",
            "a.b:0",
            "a.b:99999",
            "a.b:x",
            "[::1",
            "[::1]x",
            ":80",
            "a b",
        ] {
            assert!(check_address("--advertise", bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn join_body_fields() {
        let b = join_body(" tok ", &None, "a.b:1", &Some("eu".into()), &None, Some(70)).unwrap();
        assert_eq!(b["token"], "tok");
        assert_eq!(b["priority"], 70);
        assert!(b.get("address").is_none());
        assert!(join_body("t", &None, "a.b", &None, &None, Some(101)).is_err());
    }
}
