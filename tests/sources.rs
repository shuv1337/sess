#![cfg(unix)]

use std::fs;
use std::path::Path;

use serde_json::{Value, json};
use tempfile::TempDir;

fn write(path: &Path, text: &str) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, text).unwrap();
}

#[test]
fn sources_reports_manifest_roots_and_keeps_existing_root_paths() {
    let temp = TempDir::new().unwrap();
    let home = temp.path().join("home");
    let install = temp.path().join("custom-s2code");
    let codex = home.join("configured-codex");
    let codex_alias = home.join("codex-alias");
    let codex_relocated = home.join("relocated-codex");
    let pi_personal = home.join(".pi/agent/sessions");
    let pi_alias = home.join("pi-alias");
    let pi_relocated = home.join("relocated-pi/history");
    let codex_source = codex.join("sessions/rollout-personal.jsonl");
    let codex_active = codex_relocated.join("sessions/rollout-active.jsonl");
    let codex_archived = codex_relocated.join("archived_sessions/rollout-archived.jsonl");
    let pi_source = pi_personal.join("personal_session.jsonl");
    let pi_history = pi_relocated.join("relocated_session.jsonl");
    for path in [
        &codex_source,
        &codex_active,
        &codex_archived,
        &pi_source,
        &pi_history,
    ] {
        write(path, "inventory does not parse transcripts");
    }
    std::os::unix::fs::symlink(&codex, &codex_alias).unwrap();
    std::os::unix::fs::symlink(&pi_personal, &pi_alias).unwrap();
    write(
        &install.join("userdata/agent-homes.json"),
        &json!({
            "schema": "s2code-agent-homes.v1",
            "instances": [
                {"instanceId":"codex", "driver":"codex", "roots":[codex_alias, codex_relocated]},
                {"instanceId":"pi", "driver":"pi", "roots":[pi_alias, pi_relocated]},
            ]
        })
        .to_string(),
    );
    write(&home.join(".hermes/profiles/work/state.db"), "");

    let run = |args: &[&str]| {
        let output = std::process::Command::new(env!("CARGO_BIN_EXE_sess"))
            .env_clear()
            .env("HOME", &home)
            .env("S2CODE_HOME", &install)
            .env("CODEX_HOME", &codex)
            .arg("sources")
            .args(args)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8(output.stdout).unwrap()
    };
    let report: Value = serde_json::from_str(&run(&["--json"])).unwrap();
    let agent = |name: &str| {
        report["agents"]
            .as_array()
            .unwrap()
            .iter()
            .find(|agent| agent["agent"] == name)
            .unwrap()
    };
    let entries = |name: &str| {
        agent(name)["sources"]
            .as_array()
            .unwrap()
            .iter()
            .map(|source| source["path"].as_str().unwrap().to_owned())
            .collect::<Vec<_>>()
    };
    let has_origin = |name: &str, path: &Path, origin: &str| {
        assert!(
            agent(name)["roots"]
                .as_array()
                .unwrap()
                .contains(&json!(path))
        );
        assert!(
            agent(name)["root_origins"]
                .as_array()
                .unwrap()
                .contains(&json!({
                    "path": path,
                    "origin": origin,
                }))
        );
    };
    assert_eq!(
        entries("codex"),
        [&codex_source, &codex_archived, &codex_active].map(|path| path.to_str().unwrap())
    );
    assert_eq!(
        entries("pi_agent"),
        [&pi_source, &pi_history].map(|path| path.to_str().unwrap())
    );
    has_origin("codex", &codex.join("sessions"), "env");
    has_origin(
        "codex",
        &codex_relocated.join("archived_sessions"),
        "s2code-manifest",
    );
    has_origin("pi_agent", &home.join(".pi/agent"), "default");
    has_origin("pi_agent", &pi_relocated, "s2code-manifest");
    let pi_agent = agent("pi_agent");
    assert!(
        !pi_agent["roots"]
            .as_array()
            .unwrap()
            .contains(&json!(pi_alias))
    );
    assert!(
        pi_agent["root_origins"]
            .as_array()
            .unwrap()
            .iter()
            .all(|root| root["path"] != json!(pi_alias))
    );
    has_origin("hermes", &home.join(".hermes/profiles/work"), "glob");
    assert!(run(&[]).contains(&format!("{} (s2code-manifest)", pi_relocated.display())));
}
