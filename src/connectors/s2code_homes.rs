//! Transcript roots of provider instances that s2code relocates.
//!
//! s2code (a T3 Code fork) runs each provider instance with its own home:
//! Claude instances get `CLAUDE_CONFIG_DIR = <homePath>`, and Antigravity runs
//! `agy acp --gemini-dir <userdata>/providers/antigravity/<hash>`, so their
//! transcripts never reach the default `~/.claude` or `~/.gemini` roots.
//!
//! s2code may publish `<userdata>/agent-homes.json`; when valid it is
//! authoritative for that install. Otherwise roots are derived from
//! `settings.json` (`providerInstances.*.config.homePath`) and the managed
//! provider directories.

use std::collections::HashSet;
use std::path::{Path, PathBuf};

use serde_json::Value;

use super::{RootOrigin, SourceRoot};

const MANIFEST: &str = "agent-homes.json";
const MANIFEST_SCHEMA: &str = "s2code-agent-homes.v1";

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct ProviderRoots {
    /// Claude Code `projects` directories.
    pub claude_projects: Vec<SourceRoot>,
    /// Antigravity app-data directories (each holds `conversation_summaries.db`
    /// and `conversations/`).
    pub antigravity: Vec<SourceRoot>,
    /// Codex homes containing `sessions/` and/or `archived_sessions/`.
    pub codex_homes: Vec<SourceRoot>,
    /// Direct Pi session directories.
    pub pi_sessions: Vec<SourceRoot>,
    /// s2code's own transcript export directories.
    pub transcripts: Vec<SourceRoot>,
}

/// Read the production override at connector construction. Discovery itself
/// only uses the homes its caller supplies.
pub(crate) fn env_home() -> Option<PathBuf> {
    std::env::var_os("S2CODE_HOME")
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
}

/// Discover relocated roots from the optional install override and installs under `home`.
pub(crate) fn discover_with(home: Option<&Path>, s2code_home: Option<&Path>) -> ProviderRoots {
    let mut roots = ProviderRoots::default();
    for SourceRoot {
        path: userdata,
        origin,
    } in userdata_dirs(home, s2code_home)
    {
        let transcripts = userdata.join("transcripts");
        if transcripts.is_dir() {
            roots.transcripts.push(SourceRoot::new(transcripts, origin));
        }
        if !read_manifest(&userdata, home, &mut roots) {
            read_settings(&userdata, home, &mut roots);
            glob_antigravity(&userdata, &mut roots);
        }
    }
    for discovered in [
        &mut roots.claude_projects,
        &mut roots.antigravity,
        &mut roots.codex_homes,
        &mut roots.pi_sessions,
        &mut roots.transcripts,
    ] {
        let mut seen = HashSet::new();
        discovered.retain(|root| seen.insert(path_identity(&root.path)));
    }
    roots
}

fn userdata_dirs(home: Option<&Path>, s2code_home: Option<&Path>) -> Vec<SourceRoot> {
    let mut installs: Vec<_> = s2code_home
        .map(|path| (path.to_path_buf(), RootOrigin::Env))
        .into_iter()
        .collect();
    if let Some(home) = home
        && let Ok(entries) = std::fs::read_dir(home)
    {
        let mut found: Vec<PathBuf> = entries
            .flatten()
            .filter(|entry| {
                let name = entry.file_name();
                let name = name.to_string_lossy();
                name.starts_with(".shuv2code") || name == ".t3"
            })
            .map(|entry| entry.path())
            .collect();
        found.sort();
        installs.extend(found.into_iter().map(|path| (path, RootOrigin::Glob)));
    }
    let mut seen = HashSet::new();
    installs
        .into_iter()
        .map(|(install, origin)| SourceRoot::new(install.join("userdata"), origin))
        .filter(|root| root.path.is_dir() && seen.insert(path_identity(&root.path)))
        .collect()
}

fn read_manifest(userdata: &Path, home: Option<&Path>, roots: &mut ProviderRoots) -> bool {
    let Some(manifest) = read_json(&userdata.join(MANIFEST)) else {
        return false;
    };
    let legacy = manifest.get("schema").is_none();
    if !legacy && manifest.get("schema").and_then(Value::as_str) != Some(MANIFEST_SCHEMA) {
        return false;
    }
    let Some(instances) = manifest.get("instances").and_then(Value::as_array) else {
        return false;
    };
    // An invalid manifest must not suppress the settings and directory fallbacks.
    if !instances.iter().all(|instance| {
        (legacy || instance.get("instanceId").is_some_and(Value::is_string))
            && instance.get("driver").is_some_and(Value::is_string)
            && instance
                .get("roots")
                .and_then(Value::as_array)
                .is_some_and(|paths| {
                    paths.iter().all(|path| {
                        path.as_str()
                            .is_some_and(|path| legacy || Path::new(path).is_absolute())
                    })
                })
    }) {
        return false;
    }
    for instance in instances {
        let driver = instance.get("driver").and_then(Value::as_str);
        let paths = instance
            .get("roots")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .filter_map(|path| {
                if legacy {
                    absolute_home_path(path, home)
                } else {
                    Some(PathBuf::from(path))
                }
            })
            .map(|path| SourceRoot::new(path, RootOrigin::S2codeManifest));
        match driver {
            Some("claudeAgent") => roots.claude_projects.extend(paths),
            Some("antigravity") => roots.antigravity.extend(paths),
            Some("codex") if !legacy => roots.codex_homes.extend(paths),
            Some("pi") if !legacy => roots.pi_sessions.extend(paths),
            _ => {}
        }
    }
    true
}

fn read_settings(userdata: &Path, home: Option<&Path>, roots: &mut ProviderRoots) {
    let Some(settings) = read_json(&userdata.join("settings.json")) else {
        return;
    };
    let Some(instances) = settings.get("providerInstances").and_then(Value::as_object) else {
        return;
    };
    for instance in instances.values() {
        let driver = instance.get("driver").and_then(Value::as_str);
        let home_path = instance
            .pointer("/config/homePath")
            .and_then(Value::as_str)
            .and_then(|path| absolute_home_path(path, home));
        if let (Some("claudeAgent"), Some(path)) = (driver, home_path) {
            roots
                .claude_projects
                .push(SourceRoot::new(path.join("projects"), RootOrigin::Glob));
        }
    }
}

fn glob_antigravity(userdata: &Path, roots: &mut ProviderRoots) {
    let Ok(entries) = std::fs::read_dir(userdata.join("providers").join("antigravity")) else {
        return;
    };
    let mut found: Vec<PathBuf> = entries
        .flatten()
        .map(|entry| entry.path().join("antigravity-acp"))
        .filter(|dir| dir.is_dir())
        .collect();
    found.sort();
    roots.antigravity.extend(
        found
            .into_iter()
            .map(|path| SourceRoot::new(path, RootOrigin::Glob)),
    );
}

fn read_json(path: &Path) -> Option<Value> {
    let text = std::fs::read_to_string(path).ok()?;
    serde_json::from_str(&text).ok()
}

fn absolute_home_path(path: &str, home: Option<&Path>) -> Option<PathBuf> {
    let path = match path.trim() {
        "~" => home?.to_path_buf(),
        path if path.starts_with("~/") => home?.join(&path[2..]),
        path => PathBuf::from(path),
    };
    path.is_absolute().then_some(path)
}

pub(crate) fn path_identity(path: &Path) -> PathBuf {
    std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf())
}

/// Append `extra` roots to `roots`, skipping any that resolve to a root already
/// present (s2code links some instance directories back to the defaults).
pub fn merge_roots<R: AsRef<Path>>(roots: &mut Vec<R>, extra: impl IntoIterator<Item = R>) {
    let mut seen: HashSet<PathBuf> = roots
        .iter()
        .map(|root| path_identity(root.as_ref()))
        .collect();
    for root in extra {
        if seen.insert(path_identity(root.as_ref())) {
            roots.push(root);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::connectors::{
        Connector, antigravity::AntigravityConnector, claude_code::ClaudeCodeConnector,
        codex::CodexConnector, pi_agent::PiAgentConnector, root_paths, s2code::S2CodeConnector,
    };
    use std::process::Command;
    use tempfile::TempDir;

    fn write(path: &Path, text: &str) {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, text).unwrap();
    }

    #[test]
    fn explicit_homes_ignore_ambient_s2code_home() {
        const FIXTURE_ENV: &str = "SESS_TEST_EXPLICIT_HOME";
        if let Some(fixture) = std::env::var_os(FIXTURE_ENV) {
            let home = Some(PathBuf::from(fixture));
            let install = env_home().expect("child must have S2CODE_HOME");
            for s2code_home in [None, Some(install.clone())] {
                let connectors: [&dyn Connector; 5] = [
                    &AntigravityConnector::with_homes(home.clone(), s2code_home.clone()),
                    &ClaudeCodeConnector::with_homes(home.clone(), s2code_home.clone(), None),
                    &CodexConnector::with_homes(home.clone(), s2code_home.clone()),
                    &PiAgentConnector::with_homes(home.clone(), s2code_home.clone()),
                    &S2CodeConnector::with_homes(home.clone(), s2code_home.clone()),
                ];
                for connector in connectors {
                    let includes_install = connector
                        .default_roots()
                        .iter()
                        .any(|root| root.starts_with(&install));
                    assert_eq!(
                        includes_install,
                        s2code_home.is_some(),
                        "{} roots should only include this s2code install when explicitly supplied",
                        connector.agent(),
                    );
                }
            }
            return;
        }

        let fixture = TempDir::new().unwrap();
        let home = fixture.path().join("home");
        let install = fixture.path().join("external-s2code");
        let userdata = install.join("userdata");
        std::fs::create_dir(&home).unwrap();
        std::fs::create_dir_all(userdata.join("transcripts")).unwrap();
        write(&userdata.join("antigravity/conversation_summaries.db"), "");
        let instances: Vec<_> = ["antigravity", "claudeAgent", "codex", "pi"]
            .into_iter()
            .map(|driver| {
                serde_json::json!({
                    "instanceId": driver, "driver": driver, "roots": [userdata.join(driver)],
                })
            })
            .collect();
        write(
            &userdata.join(MANIFEST),
            &serde_json::json!({"schema": MANIFEST_SCHEMA, "instances": instances}).to_string(),
        );

        // Set the override in a subprocess so other tests see no env mutation.
        let output = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "connectors::s2code_homes::tests::explicit_homes_ignore_ambient_s2code_home",
            ])
            .env_clear()
            .env(FIXTURE_ENV, home)
            .env("S2CODE_HOME", install)
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && stdout.contains("1 passed"),
            "{stdout}\n{}",
            String::from_utf8_lossy(&output.stderr),
        );
    }

    #[test]
    fn settings_and_managed_dirs_provide_roots() {
        let home = TempDir::new().unwrap();
        let userdata = home.path().join(".shuv2code-v2-nightly/userdata");
        write(
            &userdata.join("settings.json"),
            r#"{"providerInstances":{
                "claudeAgent":{"driver":"claudeAgent"},
                "claude_hc":{"driver":"claudeAgent","config":{"homePath":" ~/.claude2 "}},
                "blank":{"driver":"claudeAgent","config":{"homePath":" "}},
                "relative":{"driver":"claudeAgent","config":{"homePath":"relative"}},
                "cursor_1":{"driver":"cursor","config":{"homePath":"~/.cursor-x"}}
            }}"#,
        );
        std::fs::create_dir_all(userdata.join("providers/antigravity/abc/antigravity-acp"))
            .unwrap();
        std::fs::create_dir_all(userdata.join("providers/antigravity/def/config")).unwrap();

        let roots = discover_with(Some(home.path()), None);
        assert_eq!(
            roots.claude_projects,
            vec![SourceRoot::new(
                home.path().join(".claude2/projects"),
                RootOrigin::Glob
            )]
        );
        assert_eq!(
            roots.antigravity,
            vec![SourceRoot::new(
                userdata.join("providers/antigravity/abc/antigravity-acp"),
                RootOrigin::Glob
            )]
        );
        assert!(roots.codex_homes.is_empty());
        assert!(roots.pi_sessions.is_empty());
    }

    #[test]
    fn manifest_is_authoritative_and_env_home_is_read_once() {
        let home = TempDir::new().unwrap();
        let install = home.path().join(".shuv2code");
        write(
            &install.join("userdata/agent-homes.json"),
            r#"{"instances":[
                {"driver":"claudeAgent","roots":[" ~/.claude-work/projects ","","relative"]},
                {"driver":"antigravity","roots":[" /data/agy/antigravity-acp "," ","relative"]}
            ]}"#,
        );
        write(
            &install.join("userdata/settings.json"),
            r#"{"providerInstances":{"x":{"driver":"claudeAgent","config":{"homePath":"~/.ignored"}}}}"#,
        );

        let roots = discover_with(Some(home.path()), Some(&install));
        assert_eq!(
            root_paths(roots.claude_projects),
            vec![home.path().join(".claude-work/projects")]
        );
        assert_eq!(
            root_paths(roots.antigravity),
            vec![PathBuf::from("/data/agy/antigravity-acp")]
        );
    }

    #[test]
    fn merge_skips_roots_that_resolve_to_existing_ones() {
        let home = TempDir::new().unwrap();
        let real = home.path().join("real");
        std::fs::create_dir_all(&real).unwrap();
        let link = home.path().join("link");
        std::os::unix::fs::symlink(&real, &link).unwrap();
        let other = home.path().join("other");

        let mut roots = vec![real.clone()];
        merge_roots(&mut roots, [link, other.clone(), other.clone()]);
        assert_eq!(roots, [real, other]);
    }

    #[test]
    fn versioned_manifest_discovers_provider_roots_and_sibling_transcripts() {
        let home = TempDir::new().unwrap();
        let userdata = home.path().join(".t3/userdata");
        let transcripts = userdata.join("transcripts");
        let codex = home.path().join("codex");
        let alias = home.path().join("codex-alias");
        let pi = home.path().join("pi sessions ");
        let claude = home.path().join("claude/projects");
        std::fs::create_dir_all(&transcripts).unwrap();
        std::fs::create_dir_all(&codex).unwrap();
        std::os::unix::fs::symlink(&codex, &alias).unwrap();
        write(
            &userdata.join(MANIFEST),
            &serde_json::json!({
                "schema": MANIFEST_SCHEMA,
                "instances": [
                    {"instanceId": "codex", "driver": "codex", "roots": [codex, alias, codex]},
                    {"instanceId": "pi", "driver": "pi", "roots": [pi]},
                    {"instanceId": "claude", "driver": "claudeAgent", "roots": [claude]},
                ]
            })
            .to_string(),
        );

        let roots = discover_with(Some(home.path()), None);
        assert_eq!(
            roots.codex_homes,
            [SourceRoot::new(codex, RootOrigin::S2codeManifest)]
        );
        assert_eq!(root_paths(roots.pi_sessions), [pi]);
        assert_eq!(root_paths(roots.claude_projects), [claude]);
        assert_eq!(
            roots.transcripts,
            [SourceRoot::new(transcripts, RootOrigin::Glob)]
        );
    }

    #[test]
    fn invalid_manifests_do_not_hide_fallback_roots() {
        let home = TempDir::new().unwrap();
        let userdata = home.path().join(".t3/userdata");
        write(
            &userdata.join("settings.json"),
            r#"{"providerInstances":{"x":{"driver":"claudeAgent","config":{"homePath":"~/.fallback"}}}}"#,
        );

        for invalid in [
            "{",
            r#"{"instances":[null]}"#,
            r#"{"schema":"s2code-agent-homes.v2","instances":[]}"#,
            r#"{"schema":"s2code-agent-homes.v1","instances":[{"driver":"codex","roots":[]}]}"#,
            r#"{"schema":"s2code-agent-homes.v1","instances":[
                {"instanceId":"claude","driver":"claudeAgent","roots":["/valid/projects"]},
                {"instanceId":"codex","driver":"codex","roots":["relative/home"]}
            ]}"#,
        ] {
            write(&userdata.join(MANIFEST), invalid);
            let roots = discover_with(Some(home.path()), None);
            assert_eq!(
                roots.claude_projects,
                [SourceRoot::new(
                    home.path().join(".fallback/projects"),
                    RootOrigin::Glob
                )]
            );
            assert!(roots.codex_homes.is_empty());
        }
    }
}
