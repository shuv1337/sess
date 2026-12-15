//! Transcript roots of provider instances that s2code relocates.
//!
//! s2code (a T3 Code fork) runs each provider instance with its own home:
//! Claude instances get `CLAUDE_CONFIG_DIR = <homePath>`, and Antigravity runs
//! `agy acp --gemini-dir <userdata>/providers/antigravity/<hash>`, so their
//! transcripts never reach the default `~/.claude` or `~/.gemini` roots.
//!
//! s2code may publish `<userdata>/agent-homes.json`; when it is present it is
//! authoritative for that install. Otherwise roots are derived from
//! `settings.json` (`providerInstances.*.config.homePath`) and the managed
//! provider directories.

use std::collections::HashSet;
use std::path::{Path, PathBuf};

use serde_json::Value;

const MANIFEST: &str = "agent-homes.json";

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct ProviderRoots {
    /// Claude Code `projects` directories.
    pub claude_projects: Vec<PathBuf>,
    /// Antigravity app-data directories (each holds `conversation_summaries.db`
    /// and `conversations/`).
    pub antigravity: Vec<PathBuf>,
}

impl ProviderRoots {
    fn push_claude_home(&mut self, home: PathBuf) {
        self.claude_projects.push(home.join("projects"));
    }
}

pub(crate) fn env_home() -> Option<PathBuf> {
    std::env::var_os("S2CODE_HOME")
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
}

/// Discover relocated provider roots for every s2code install under `home`.
pub(crate) fn discover_with(home: &Path, s2code_home: Option<&Path>) -> ProviderRoots {
    let mut roots = ProviderRoots::default();
    for userdata in userdata_dirs(home, s2code_home) {
        if !read_manifest(&userdata, home, &mut roots) {
            read_settings(&userdata, home, &mut roots);
            glob_antigravity(&userdata, &mut roots);
        }
    }
    roots
}

fn userdata_dirs(home: &Path, s2code_home: Option<&Path>) -> Vec<PathBuf> {
    let mut installs: Vec<PathBuf> = s2code_home.map(Path::to_path_buf).into_iter().collect();
    if let Ok(entries) = std::fs::read_dir(home) {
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
        installs.extend(found);
    }
    let mut seen = HashSet::new();
    installs
        .into_iter()
        .map(|install| install.join("userdata"))
        .filter(|userdata| userdata.is_dir())
        .filter(|userdata| seen.insert(canonical(userdata)))
        .collect()
}

/// `{"instances": [{"driver": "claudeAgent", "roots": ["/home/u/.claude2/projects"]}]}`
fn read_manifest(userdata: &Path, home: &Path, roots: &mut ProviderRoots) -> bool {
    let Some(manifest) = read_json(&userdata.join(MANIFEST)) else {
        return false;
    };
    let Some(instances) = manifest.get("instances").and_then(Value::as_array) else {
        return false;
    };
    for instance in instances {
        let driver = instance.get("driver").and_then(Value::as_str);
        let paths = instance
            .get("roots")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .filter_map(|path| absolute_home_path(path, home));
        match driver {
            Some("claudeAgent") => roots.claude_projects.extend(paths),
            Some("antigravity") => roots.antigravity.extend(paths),
            _ => {}
        }
    }
    true
}

fn read_settings(userdata: &Path, home: &Path, roots: &mut ProviderRoots) {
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
            roots.push_claude_home(path);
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
    roots.antigravity.extend(found);
}

fn read_json(path: &Path) -> Option<Value> {
    let text = std::fs::read_to_string(path).ok()?;
    serde_json::from_str(&text).ok()
}

fn expand_home(path: &str, home: &Path) -> PathBuf {
    match path.strip_prefix("~/") {
        Some(rest) => home.join(rest),
        None if path == "~" => home.to_path_buf(),
        None => PathBuf::from(path),
    }
}

fn absolute_home_path(path: &str, home: &Path) -> Option<PathBuf> {
    let path = expand_home(path.trim(), home);
    path.is_absolute().then_some(path)
}

fn canonical(path: &Path) -> PathBuf {
    std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf())
}

/// Append `extra` roots to `roots`, skipping any that resolve to a root already
/// present (s2code links some instance directories back to the defaults).
pub fn merge_roots(roots: &mut Vec<PathBuf>, extra: impl IntoIterator<Item = PathBuf>) {
    let mut seen: HashSet<PathBuf> = roots.iter().map(|root| canonical(root)).collect();
    for root in extra {
        if seen.insert(canonical(&root)) {
            roots.push(root);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    fn write(path: &Path, text: &str) {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, text).unwrap();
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

        let roots = discover_with(home.path(), None);
        assert_eq!(
            roots.claude_projects,
            vec![home.path().join(".claude2/projects")]
        );
        assert_eq!(
            roots.antigravity,
            vec![userdata.join("providers/antigravity/abc/antigravity-acp")]
        );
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

        let roots = discover_with(home.path(), Some(&install));
        assert_eq!(
            roots.claude_projects,
            vec![home.path().join(".claude-work/projects")]
        );
        assert_eq!(
            roots.antigravity,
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
        assert_eq!(roots, vec![real, other]);
    }
}
