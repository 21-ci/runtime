//! Line-oriented terminal UI: works without raw mode, mouse, color or a terminal dependency.
use crate::client::Client;
use crate::config::{config_path, ConfigFile, Context};
use crate::error::{CliError, Result};
use std::io::{self, IsTerminal, Write};
use std::path::Path;

fn prompt(label: &str) -> Result<String> {
    print!("{label}: ");
    io::stdout()
        .flush()
        .map_err(|_| CliError::failed("terminal write failed"))?;
    let mut line = String::new();
    if io::stdin()
        .read_line(&mut line)
        .map_err(|_| CliError::failed("terminal read failed"))?
        == 0
    {
        return Err(CliError::usage("terminal input closed"));
    }
    Ok(line.trim().to_owned())
}

#[cfg(unix)]
fn credential() -> Result<String> {
    use std::process::{Command, Stdio};
    struct Echo(String);
    impl Drop for Echo {
        fn drop(&mut self) {
            let _ = Command::new("stty").arg(&self.0).stdin(Stdio::inherit()).status();
            println!();
        }
    }
    let state = Command::new("stty")
        .arg("-g")
        .stdin(Stdio::inherit())
        .output()
        .map_err(|_| CliError::failed("cannot hide credential entry"))?;
    if !state.status.success() {
        return Err(CliError::failed("cannot inspect terminal mode"));
    }
    let state = String::from_utf8(state.stdout).map_err(|_| CliError::failed("invalid terminal mode"))?;
    let _restore = Echo(state.trim().into());
    if !Command::new("stty")
        .arg("-echo")
        .stdin(Stdio::inherit())
        .status()
        .map_err(|_| CliError::failed("cannot hide credential entry"))?
        .success()
    {
        return Err(CliError::failed("cannot hide credential entry"));
    }
    prompt("Runtime bearer credential (hidden)")
}
#[cfg(not(unix))]
fn credential() -> Result<String> {
    Err(CliError::usage(
        "hidden credential entry is not supported on this platform",
    ))
}

fn secure_api(api: &str) -> Result<()> {
    let url = reqwest::Url::parse(api).map_err(|_| CliError::usage("invalid API URL"))?;
    let host = url.host_str().unwrap_or("").trim_matches(['[', ']']);
    let local = host == "localhost" || host.parse::<std::net::IpAddr>().is_ok_and(|ip| ip.is_loopback());
    if !(url.scheme() == "https" || (url.scheme() == "http" && local))
        || host.is_empty()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(CliError::usage(
            "API requires HTTPS (HTTP only on loopback), without userinfo, query or fragment",
        ));
    }
    Ok(())
}

fn verify(file: &ConfigFile, name: &str) -> Result<serde_json::Value> {
    // Deliberately ignore RT_* overrides: verification must target the selected profile.
    let settings = file.resolve(Some(name), None, &|_| None)?;
    secure_api(&settings.api)?;
    if settings.token.as_deref().is_none_or(str::is_empty) {
        return Err(CliError::usage("profile requires a runtime bearer credential"));
    }
    let identity = Client::new(&settings, 0)?.get("/v1/me", &[])?;
    if !matches!(identity["principal"].as_str(), Some("operator" | "tenant")) {
        return Err(CliError::failed("unexpected runtime identity response"));
    }
    if let Some(tenant) = &settings.tenant {
        if identity["tenant_id"].as_str() != Some(tenant.as_str()) {
            return Err(CliError::failed("runtime identity does not match selected tenant"));
        }
    }
    Ok(identity)
}

pub fn run(path: Option<&Path>, json: bool) -> Result<()> {
    if json || !io::stdin().is_terminal() || !io::stdout().is_terminal() {
        return Err(CliError::usage("tui requires an interactive terminal and text output"));
    }
    let path = config_path(path)?;
    let mut file = ConfigFile::load(&path)?;
    let mut selected = 0usize;
    println!("Runtime profiles — environment overrides are ignored here, but still apply to ordinary commands.");
    println!("Console email/password login is unavailable: an authorized console-to-runtime credential exchange is required.");
    loop {
        let names: Vec<String> = file.contexts.keys().cloned().collect();
        selected = selected.min(names.len().saturating_sub(1));
        println!("\nProfiles (verification is live, never cached)");
        for (i, name) in names.iter().enumerate() {
            let context = &file.contexts[name];
            println!(
                "{} {} {} | {} | tenant {}",
                if i == selected { ">" } else { " " },
                if file.current_context.as_ref() == Some(name) {
                    "*"
                } else {
                    " "
                },
                name,
                context.api.as_deref().unwrap_or("local default"),
                context.tenant.as_deref().unwrap_or("credential default")
            );
        }
        println!(
            "j/k select · Enter verify + activate · v verify · a add/replace · d remove · q quit (keys then Enter)"
        );
        let action = prompt("Action")?;
        let result = (|| -> Result<()> {
            match action.as_str() {
                "q" => return Ok(()),
                "j" => selected = (selected + 1).min(names.len().saturating_sub(1)),
                "k" => selected = selected.saturating_sub(1),
                "a" => {
                    let name = prompt("Profile name")?;
                    if name.is_empty() || name.chars().any(char::is_control) {
                        return Err(CliError::usage("invalid profile name"));
                    }
                    if file.contexts.contains_key(&name) && prompt("Replace existing profile? type yes")? != "yes" {
                        return Ok(());
                    }
                    let api = prompt("Control API URL")?;
                    secure_api(&api)?;
                    let invoke = prompt("Invoke listener URL (blank for local default)")?;
                    if !invoke.is_empty() {
                        secure_api(&invoke)?;
                    }
                    let tenant = prompt("Operator tenant ID (blank for credential default)")?;
                    let token = credential()?;
                    let mut next = file.clone();
                    next.contexts.insert(
                        name.clone(),
                        Context {
                            api: Some(api.trim_end_matches('/').into()),
                            invoke: (!invoke.is_empty()).then_some(invoke),
                            token: Some(token),
                            tenant: (!tenant.is_empty()).then_some(tenant),
                        },
                    );
                    let identity = verify(&next, &name)?;
                    println!("Verified {}", identity["principal"]);
                    next.save(&path)?;
                    file = next;
                }
                "" | "v" => {
                    let name = names
                        .get(selected)
                        .ok_or_else(|| CliError::usage("add a profile first"))?;
                    let identity = verify(&file, name)?;
                    println!(
                        "Verified principal {} tenant {} key {} scopes {} projects {} environments {}",
                        identity["principal"],
                        identity["tenant_id"],
                        identity["key_id"],
                        identity["scopes"],
                        identity["project_ids"],
                        identity["environments"]
                    );
                    if action.is_empty() {
                        let mut next = file.clone();
                        next.current_context = Some(name.clone());
                        next.save(&path)?;
                        file = next;
                    }
                }
                "d" => {
                    let name = names
                        .get(selected)
                        .ok_or_else(|| CliError::usage("no profile selected"))?;
                    if prompt("Remove local credential only (does not revoke key)? type yes")? == "yes" {
                        let mut next = file.clone();
                        next.contexts.remove(name);
                        if next.current_context.as_ref() == Some(name) {
                            next.current_context = None;
                        }
                        next.save(&path)?;
                        file = next;
                    }
                }
                _ => println!("Unknown action"),
            }
            Ok(())
        })();
        // Remote error bodies may echo credentials; never render them in the profile UI.
        if result.is_err() {
            println!("Action failed; profile was not changed. Check endpoint, credential, tenant and connectivity.");
        }
        if action == "q" {
            return Ok(());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn enrollment_rejects_cleartext_remote_and_embedded_credentials() {
        for api in [
            "http://example.com",
            "https://user:secret@example.com",
            "https://example.com?token=secret",
        ] {
            assert!(secure_api(api).is_err());
        }
        assert!(secure_api("http://127.0.0.1:8081").is_ok());
        assert!(secure_api("https://example.com/runtime").is_ok());
    }
    #[test]
    fn verifies_exact_profile_endpoint_and_tenant() {
        let server = httpmock::MockServer::start();
        let request = server.mock(|when, then| {
            when.method(httpmock::Method::GET)
                .path("/v1/me")
                .header("authorization", "Bearer test-credential")
                .header("x-rt-tenant", "ten_expected");
            then.status(200)
                .json_body(serde_json::json!({"principal":"operator", "tenant_id":"ten_expected"}));
        });
        let mut file = ConfigFile::default();
        file.contexts.insert(
            "test".into(),
            Context {
                api: Some(server.base_url()),
                token: Some("test-credential".into()),
                tenant: Some("ten_expected".into()),
                ..Context::default()
            },
        );
        assert!(verify(&file, "test").is_ok());
        request.assert();
        file.contexts.get_mut("test").unwrap().tenant = Some("ten_other".into());
        assert!(verify(&file, "test").is_err());
    }
}
