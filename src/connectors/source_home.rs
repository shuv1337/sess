//! Indexing another host's archived home ("source home").
//!
//! A central index reads each host's sessions from a view directory
//! (`view/<host>/`) whose `home/` mirrors the sender's home and whose
//! `ext/<id>/` directories hold roots that lived outside it. View entries may
//! be symlinks into backing directories (the raw archive and SQLite
//! replicas). `.sess-meta/roots.json` (`sess-roots.v1`) records the sender's
//! home and those extra roots.
//!
//! Every connector built here is pointed at the view and never consults the
//! hub's environment. Every path read must stay inside the view or a backing
//! root, both lexically and after resolving symlinks. Rows are keyed by an
//! archive-relative logical source key (`home/<rel>` or `ext/<id>/<rel>`), so
//! the same session reached through the view or a backing path, or as a
//! compressed Codex rollout, keeps one identity.

use std::collections::{HashMap, HashSet};
use std::io::Read;
use std::path::{Component, Path, PathBuf};

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use walkdir::WalkDir;

use super::{
    Connector, antigravity::AntigravityConnector, claude_code::ClaudeCodeConnector,
    codex::CodexConnector, cursor::CursorConnector, opencode::OpenCodeConnector,
    pi_agent::PiAgentConnector, pi_agent::PiFamilyConnector, s2code::S2CodeConnector, s2code_homes,
};
use crate::model::{Agent, Conversation, SourceDigest, validate_host};

pub const ROOTS_SCHEMA: &str = "sess-roots.v1";
/// Where a host's root metadata lives, relative to its view or backing root.
pub const ROOTS_FILE: &str = ".sess-meta/roots.json";

/// A root that lived outside the sender's home, as recorded in `roots.json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExtraRoot {
    pub id: String,
    pub agent: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin: Option<String>,
    pub sender_path: String,
    pub view_rel: String,
}

/// `raw/<host>/.sess-meta/roots.json`.
#[derive(Debug, Clone, Deserialize)]
pub struct RootsManifest {
    pub schema: String,
    pub host: String,
    #[serde(default)]
    pub sender_home: Option<String>,
    #[serde(default)]
    pub extra_roots: Vec<ExtraRoot>,
}

/// One host's source home, persisted in the data directory.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceHomeConfig {
    pub host: String,
    pub view_dir: PathBuf,
    #[serde(default)]
    pub backing_roots: Vec<PathBuf>,
    /// Learned from `roots.json` at index time.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sender_home: Option<String>,
    /// Learned from `roots.json` at index time.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub extra_roots: Vec<ExtraRoot>,
}

impl SourceHomeConfig {
    pub fn new(host: &str, view_dir: PathBuf) -> Result<Self> {
        validate_host(host)?;
        Ok(Self {
            host: host.to_string(),
            view_dir: absolute(&view_dir)?,
            backing_roots: Vec::new(),
            sender_home: None,
            extra_roots: Vec::new(),
        })
    }

    /// Source keys a `sess view --host <host> --source <path>` request may
    /// name: the path itself, the archive-relative key of a sender-side
    /// absolute path, and a Codex rollout's uncompressed key.
    pub fn source_candidates(&self, requested: &str) -> Vec<String> {
        let mut candidates = vec![requested.to_string()];
        let path = Path::new(requested);
        if path.is_absolute() && !has_parent_dir(path) {
            let mut extras: Vec<&ExtraRoot> = self.extra_roots.iter().collect();
            extras.sort_by_key(|root| std::cmp::Reverse(root.sender_path.len()));
            let rebased = extras
                .iter()
                .find_map(|root| {
                    let rel = path.strip_prefix(&root.sender_path).ok()?;
                    Some(join_logical(&root.view_rel, rel))
                })
                .or_else(|| {
                    let rel = path.strip_prefix(self.sender_home.as_deref()?).ok()?;
                    Some(join_logical("home", rel))
                });
            candidates.extend(rebased);
        }
        let uncompressed: Vec<String> = candidates
            .iter()
            .filter_map(|candidate| candidate.strip_suffix(".jsonl.zst"))
            .map(|stem| format!("{stem}.jsonl"))
            .collect();
        candidates.extend(uncompressed);
        let mut seen = HashSet::new();
        candidates.retain(|candidate| seen.insert(candidate.clone()));
        candidates
    }
}

/// Parse a `HOST=DIR` command-line value.
pub fn parse_host_dir(value: &str) -> Result<(String, PathBuf)> {
    let (host, dir) = value
        .split_once('=')
        .with_context(|| format!("Expected HOST=DIR, got {value:?}"))?;
    validate_host(host)?;
    if dir.is_empty() {
        bail!("Expected HOST=DIR, got an empty directory for {host}");
    }
    Ok((host.to_string(), absolute(Path::new(dir))?))
}

/// Apply `--source-home` and `--backing-root` values to persisted homes.
/// A new view directory for a host replaces its backing roots; backing roots
/// given for a host add to it. Homes stay sorted by host.
pub fn merge_source_homes(
    homes: &mut Vec<SourceHomeConfig>,
    source_homes: &[(String, PathBuf)],
    backing_roots: &[(String, PathBuf)],
) -> Result<()> {
    for (host, view_dir) in source_homes {
        match homes.iter_mut().find(|home| &home.host == host) {
            Some(home) if &home.view_dir == view_dir => {}
            Some(home) => *home = SourceHomeConfig::new(host, view_dir.clone())?,
            None => homes.push(SourceHomeConfig::new(host, view_dir.clone())?),
        }
    }
    for (host, root) in backing_roots {
        let home = homes
            .iter_mut()
            .find(|home| &home.host == host)
            .with_context(|| format!("--backing-root {host}=... needs a source home for {host}"))?;
        if !home.backing_roots.contains(root) {
            home.backing_roots.push(root.clone());
        }
    }
    homes.sort_by(|left, right| left.host.cmp(&right.host));
    Ok(())
}

/// An extra root resolved inside the view.
#[derive(Debug, Clone)]
pub struct ResolvedExtraRoot {
    pub id: String,
    pub agent: Agent,
    pub origin: Option<String>,
    pub sender_path: PathBuf,
    pub view_rel: String,
    pub view_path: PathBuf,
}

/// Why a path may not be read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContainmentError {
    pub path: PathBuf,
    /// `parent_dir`, `outside_view`, `symlink_escape`, or `unresolvable`.
    pub error: &'static str,
    pub detail: Option<String>,
}

impl std::fmt::Display for ContainmentError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{} ({})", self.path.display(), self.error)?;
        if let Some(detail) = &self.detail {
            write!(formatter, ": {detail}")?;
        }
        Ok(())
    }
}

/// What normalization decided for one scanned conversation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Normalized {
    Keep,
    /// A `.jsonl` Codex rollout whose compressed `.jsonl.zst` copy exists;
    /// the compressed copy supersedes it under the same key.
    Superseded,
}

/// A source home opened for one scan.
#[derive(Debug, Clone)]
pub struct SourceHomeContext {
    pub host: String,
    pub view_root: PathBuf,
    /// `view_root/home` when present, else `view_root` itself.
    pub home_root: PathBuf,
    pub backing_roots: Vec<PathBuf>,
    pub sender_home: Option<PathBuf>,
    pub extra_roots: Vec<ResolvedExtraRoot>,
    /// Canonical view and backing roots every read must resolve inside.
    allowed: Vec<PathBuf>,
    /// `(path prefix, logical prefix)`, longest prefix first.
    prefixes: Vec<(PathBuf, String)>,
}

impl SourceHomeContext {
    /// Open a configured source home, reading its `roots.json` when present.
    /// A missing view directory still opens; see [`Self::is_available`].
    pub fn open(config: &SourceHomeConfig) -> Result<Self> {
        validate_host(&config.host)?;
        let view_root = absolute(&config.view_dir)?;
        let backing_roots = config
            .backing_roots
            .iter()
            .map(|root| absolute(root))
            .collect::<Result<Vec<_>>>()?;
        let allowed: Vec<PathBuf> = std::iter::once(&view_root)
            .chain(&backing_roots)
            .filter_map(|root| root.canonicalize().ok())
            .collect();
        let home_root = if view_root.join("home").is_dir() {
            view_root.join("home")
        } else {
            view_root.clone()
        };
        let mut context = Self {
            host: config.host.clone(),
            view_root,
            home_root,
            backing_roots,
            sender_home: None,
            extra_roots: Vec::new(),
            allowed,
            prefixes: Vec::new(),
        };

        let (sender_home, extra_roots) = match context.read_roots_manifest()? {
            Some(manifest) => (manifest.sender_home, manifest.extra_roots),
            None => (config.sender_home.clone(), config.extra_roots.clone()),
        };
        context.sender_home = sender_home
            .filter(|home| !home.is_empty())
            .map(PathBuf::from)
            .filter(|home| home.is_absolute() && !has_parent_dir(home));
        context.extra_roots = extra_roots
            .iter()
            .filter_map(|root| match context.resolve_extra_root(root) {
                Ok(resolved) => resolved,
                Err(error) => {
                    tracing::warn!(
                        host = context.host,
                        root_id = root.id,
                        error = %format!("{error:#}"),
                        "Ignoring an invalid extra root in roots.json"
                    );
                    None
                }
            })
            .collect();
        context.prefixes = context.logical_prefixes();
        Ok(context)
    }

    /// The configuration to persist, including what `roots.json` taught.
    pub fn to_config(&self, base: &SourceHomeConfig) -> SourceHomeConfig {
        SourceHomeConfig {
            sender_home: self
                .sender_home
                .as_ref()
                .map(|home| home.to_string_lossy().into_owned()),
            extra_roots: self
                .extra_roots
                .iter()
                .map(|root| ExtraRoot {
                    id: root.id.clone(),
                    agent: root.agent.slug().to_string(),
                    origin: root.origin.clone(),
                    sender_path: root.sender_path.to_string_lossy().into_owned(),
                    view_rel: root.view_rel.clone(),
                })
                .collect(),
            ..base.clone()
        }
    }

    /// Whether the host's view can be read right now. An unavailable host
    /// (unmounted archive, host never pushed) keeps all its rows.
    pub fn is_available(&self) -> bool {
        self.view_root.is_dir() && !self.allowed.is_empty()
    }

    fn read_roots_manifest(&self) -> Result<Option<RootsManifest>> {
        let candidates = std::iter::once(&self.view_root)
            .chain(&self.backing_roots)
            .map(|root| root.join(ROOTS_FILE));
        for path in candidates {
            if !path.is_file() {
                continue;
            }
            self.check_contained(&path)
                .map_err(|error| anyhow::anyhow!("Refusing to read roots.json: {error}"))?;
            let text = std::fs::read_to_string(&path)
                .with_context(|| format!("Could not read {}", path.display()))?;
            let manifest: RootsManifest = serde_json::from_str(&text)
                .with_context(|| format!("Invalid {}", path.display()))?;
            if manifest.schema != ROOTS_SCHEMA {
                bail!(
                    "{} has schema {:?}, expected {ROOTS_SCHEMA}",
                    path.display(),
                    manifest.schema
                );
            }
            if manifest.host != self.host {
                bail!(
                    "{} belongs to host {:?}, not {:?}",
                    path.display(),
                    manifest.host,
                    self.host
                );
            }
            return Ok(Some(manifest));
        }
        Ok(None)
    }

    fn resolve_extra_root(&self, root: &ExtraRoot) -> Result<Option<ResolvedExtraRoot>> {
        if root.id.is_empty()
            || !root
                .id
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
        {
            bail!(
                "Extra root id must be letters, digits, '-' or '_': {:?}",
                root.id
            );
        }
        let agent: Agent = root.agent.parse()?;
        if agent == Agent::Hermes {
            // Hermes is not archived.
            return Ok(None);
        }
        let sender_path = PathBuf::from(&root.sender_path);
        if !sender_path.is_absolute() || has_parent_dir(&sender_path) {
            bail!(
                "Extra root sender_path must be absolute: {:?}",
                root.sender_path
            );
        }
        let view_rel = Path::new(&root.view_rel);
        let mut parts = view_rel.components();
        let first_ok = matches!(parts.next(), Some(Component::Normal(first)) if first == "home" || first == "ext");
        if !first_ok
            || !view_rel
                .components()
                .all(|part| matches!(part, Component::Normal(_)))
        {
            bail!(
                "Extra root view_rel must be a relative path under home/ or ext/: {:?}",
                root.view_rel
            );
        }
        let view_rel = join_logical("", view_rel);
        Ok(Some(ResolvedExtraRoot {
            id: root.id.clone(),
            agent,
            origin: root.origin.clone(),
            sender_path,
            view_path: self.view_root.join(&view_rel),
            view_rel,
        }))
    }

    fn logical_prefixes(&self) -> Vec<(PathBuf, String)> {
        let flat = self.home_root == self.view_root;
        let view_prefix = if flat { "home" } else { "" };
        let mut prefixes = Vec::new();
        let mut add = |path: &Path, logical: &str| {
            prefixes.push((path.to_path_buf(), logical.to_string()));
            if let Ok(canonical) = path.canonicalize() {
                prefixes.push((canonical, logical.to_string()));
            }
        };
        for root in &self.extra_roots {
            add(&root.view_path, &root.view_rel);
        }
        add(&self.view_root, view_prefix);
        for root in &self.backing_roots {
            add(root, "");
        }
        prefixes.sort_by_key(|(path, _)| std::cmp::Reverse(path.components().count()));
        prefixes
    }

    /// Explicit roots `roots.json` registers for an agent.
    pub fn extra_roots_for(&self, agent: Agent) -> Vec<PathBuf> {
        self.extra_roots
            .iter()
            .filter(|root| root.agent == agent)
            .map(|root| root.view_path.clone())
            .collect()
    }

    fn lexically_inside(&self, path: &Path) -> bool {
        !has_parent_dir(path)
            && std::iter::once(&self.view_root)
                .chain(&self.backing_roots)
                .any(|root| path.starts_with(root))
    }

    /// Whether `path` may be read: no `..`, lexically inside the view (or a
    /// backing root), and resolving inside a canonical view or backing root.
    pub fn check_contained(&self, path: &Path) -> Result<(), ContainmentError> {
        let refuse = |error, detail| ContainmentError {
            path: path.to_path_buf(),
            error,
            detail,
        };
        if has_parent_dir(path) {
            return Err(refuse("parent_dir", None));
        }
        if !self.lexically_inside(path) {
            return Err(refuse("outside_view", None));
        }
        let canonical = path
            .canonicalize()
            .map_err(|error| refuse("unresolvable", Some(error.to_string())))?;
        if self.allowed.iter().any(|root| canonical.starts_with(root)) {
            Ok(())
        } else {
            Err(refuse(
                "symlink_escape",
                Some(format!("resolves to {}", canonical.display())),
            ))
        }
    }

    /// Check every symlink reachable under `roots` before a connector reads
    /// them. Returns each refused path; an empty list means the roots are
    /// safe to scan. Contained directory symlinks are followed (once each).
    pub fn audit_roots(&self, roots: &[PathBuf]) -> Vec<ContainmentError> {
        let mut findings = Vec::new();
        let mut visited = HashSet::new();
        let mut pending: Vec<PathBuf> = Vec::new();
        for root in roots {
            match std::fs::symlink_metadata(root) {
                Ok(_) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(error) => {
                    findings.push(ContainmentError {
                        path: root.clone(),
                        error: "unresolvable",
                        detail: Some(error.to_string()),
                    });
                    continue;
                }
            }
            match self.check_contained(root) {
                Ok(()) => pending.push(root.clone()),
                Err(error) => findings.push(error),
            }
        }
        while let Some(start) = pending.pop() {
            if let Ok(canonical) = start.canonicalize()
                && !visited.insert(canonical)
            {
                continue;
            }
            for entry in WalkDir::new(&start).follow_links(false) {
                let entry = match entry {
                    Ok(entry) => entry,
                    Err(error) => {
                        findings.push(ContainmentError {
                            path: error.path().unwrap_or(&start).to_path_buf(),
                            error: "unresolvable",
                            detail: Some(error.to_string()),
                        });
                        continue;
                    }
                };
                if entry.depth() == 0 || !entry.path_is_symlink() {
                    continue;
                }
                match self.check_contained(entry.path()) {
                    Ok(()) if entry.path().is_dir() => pending.push(entry.into_path()),
                    Ok(()) => {}
                    Err(error) => findings.push(error),
                }
            }
        }
        findings
    }

    /// [`Self::audit_roots`] over `roots` plus whatever else the connector
    /// reads while scanning them (Cursor chat metadata, the standard Pi
    /// roots Oh My Pi deduplicates against).
    pub fn audit_connector(
        &self,
        connector: &dyn Connector,
        roots: &[PathBuf],
        scan_roots: &[PathBuf],
    ) -> Vec<ContainmentError> {
        let mut audited = roots.to_vec();
        audited.extend(connector.auxiliary_read_roots(scan_roots));
        self.audit_roots(&audited)
    }

    /// Validate a receipt's archive-relative path and map it into the view.
    pub fn view_path(&self, logical_path: &str) -> Result<PathBuf> {
        let rel = Path::new(logical_path);
        let mut parts = rel.components();
        let first_ok = matches!(parts.next(), Some(Component::Normal(first)) if first == "home" || first == "ext");
        if !first_ok
            || !rel
                .components()
                .all(|part| matches!(part, Component::Normal(_)))
        {
            bail!("Receipt path must be relative and under home/ or ext/: {logical_path:?}");
        }
        // A flat view is the home directory itself.
        if self.home_root == self.view_root
            && let Ok(rel) = rel.strip_prefix("home")
        {
            return Ok(self.home_root.join(rel));
        }
        Ok(self.view_root.join(rel))
    }

    /// Archive-relative path (`home/...` or `ext/<id>/...`) of a path read
    /// through the view or a backing root, with forward slashes.
    pub fn logical_path(&self, path: &Path) -> Option<String> {
        if has_parent_dir(path) {
            return None;
        }
        self.prefixes.iter().find_map(|(prefix, logical)| {
            let rel = path.strip_prefix(prefix).ok()?;
            let joined = join_logical(logical, rel);
            (!joined.is_empty()).then_some(joined)
        })
    }

    /// The host-stable key a conversation read from `source_path` is stored
    /// under. Codex `.jsonl.zst` rollouts share their `.jsonl` key.
    pub fn logical_source_key(&self, agent: Agent, source_path: &Path) -> Option<String> {
        let key = self.logical_path(source_path)?;
        Some(match (agent, key.strip_suffix(".jsonl.zst")) {
            (Agent::Codex, Some(stem)) => format!("{stem}.jsonl"),
            _ => key,
        })
    }

    /// Re-key a scanned conversation for this host. Errors when any source
    /// it was read from is outside the view, so nothing outside is indexed.
    pub fn normalize(&self, conversation: &mut Conversation) -> Result<Normalized> {
        let physical = conversation.source_path.clone();
        let key = self
            .logical_source_key(conversation.agent, &physical)
            .with_context(|| {
                format!(
                    "{} source {} is outside the source home view for {}",
                    conversation.agent,
                    physical.display(),
                    self.host
                )
            })?;
        for file in &conversation.source_files {
            if self.logical_path(&file.path).is_none() {
                bail!(
                    "{} source file {} is outside the source home view for {}",
                    conversation.agent,
                    file.path.display(),
                    self.host
                );
            }
        }
        if conversation.agent == Agent::Codex
            && physical
                .file_name()
                .is_some_and(|name| name.to_string_lossy().ends_with(".jsonl"))
        {
            let mut compressed = physical.clone().into_os_string();
            compressed.push(".zst");
            if Path::new(&compressed).is_file() {
                return Ok(Normalized::Superseded);
            }
        }
        conversation.host.clone_from(&self.host);
        conversation.source_path = PathBuf::from(&key);
        conversation.logical_source_key = Some(key);
        Ok(Normalized::Keep)
    }

    /// Physical path in the view for a stored source key, for existence checks.
    pub fn physical_source_path(&self, logical_key: &Path) -> Option<PathBuf> {
        self.view_path(logical_key.to_str()?).ok()
    }

    /// Connectors over this view. Hermes is never archived. None of them
    /// reads the hub's environment or home directory.
    pub fn connectors(&self) -> Vec<Box<dyn Connector>> {
        let mapped: Vec<(PathBuf, PathBuf)> = self
            .extra_roots
            .iter()
            .map(|root| (root.sender_path.clone(), root.view_path.clone()))
            .collect();
        let relocated = s2code_homes::discover_in_view(
            &self.home_root,
            self.sender_home.as_deref(),
            &mapped,
            &|path| match self.check_contained(path) {
                Ok(()) => true,
                Err(error) => {
                    warn_containment(&self.host, None, &error);
                    false
                }
            },
        );
        let home = || self.home_root.clone();
        vec![
            Box::new(AntigravityConnector::for_view(home(), relocated.clone())),
            Box::new(ClaudeCodeConnector::for_view(home(), relocated.clone())),
            Box::new(CodexConnector::for_view(home(), relocated.clone())),
            Box::new(CursorConnector::with_homes(Some(home()))),
            Box::new(PiFamilyConnector::factory().for_view(home(), relocated.clone())),
            Box::new(PiFamilyConnector::oh_my_pi().for_view(home(), relocated.clone())),
            Box::new(OpenCodeConnector::with_homes(Some(home()))),
            Box::new(
                PiAgentConnector::for_view(home(), relocated.clone())
                    .with_extra_session_roots(self.extra_roots_for(Agent::PiAgent)),
            ),
            Box::new(PiFamilyConnector::prime_agent().for_view(home(), relocated.clone())),
            Box::new(S2CodeConnector::for_view(home(), relocated.clone())),
            Box::new(PiFamilyConnector::shuvlr().for_view(home(), relocated)),
        ]
    }

    /// Roots a connector scans in this view: its own discovery plus explicit
    /// extra roots (Pi registers its own). Roots outside the view are dropped.
    pub fn scan_roots(&self, connector: &dyn Connector) -> Vec<PathBuf> {
        let agent = connector.agent();
        let mut roots = connector.default_roots();
        if agent != Agent::PiAgent {
            s2code_homes::merge_roots(&mut roots, self.extra_roots_for(agent));
        }
        roots.retain(|root| {
            let inside = self.lexically_inside(root);
            if !inside {
                tracing::warn!(
                    host = self.host,
                    agent = agent.slug(),
                    root = %root.display(),
                    error = "outside_view",
                    "Dropping a connector root outside the source home view"
                );
            }
            inside
        });
        roots
    }
}

/// Structured warning for a refused read.
pub fn warn_containment(host: &str, agent: Option<Agent>, error: &ContainmentError) {
    tracing::warn!(
        host,
        agent = agent.as_ref().map(Agent::slug).unwrap_or("-"),
        walked_path = %error.path.display(),
        error = error.error,
        detail = error.detail.as_deref().unwrap_or(""),
        "Refusing to read a source outside the source home view"
    );
}

/// Per-run cache of file SHA-256 digests, keyed by archive-relative path so
/// a file reached through the view and through a backing root (connectors
/// that canonicalize) shares one digest.
#[derive(Debug, Default)]
pub struct DigestCache {
    digests: HashMap<String, String>,
}

impl DigestCache {
    /// Use a digest a receipt already verified.
    pub fn insert(&mut self, logical_path: String, sha256: String) {
        self.digests.insert(logical_path, sha256);
    }

    pub fn sha256(&mut self, logical_path: &str, physical: &Path) -> Result<String> {
        if let Some(digest) = self.digests.get(logical_path) {
            return Ok(digest.clone());
        }
        let digest = sha256_file(physical)?;
        self.digests
            .insert(logical_path.to_string(), digest.clone());
        Ok(digest)
    }
}

pub fn sha256_file(path: &Path) -> Result<String> {
    let mut file =
        std::fs::File::open(path).with_context(|| format!("Could not open {}", path.display()))?;
    let mut hasher = Sha256::new();
    let mut buffer = vec![0; 64 * 1024];
    loop {
        let read = file
            .read(&mut buffer)
            .with_context(|| format!("Could not read {}", path.display()))?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
    }
    Ok(format!("{:x}", hasher.finalize()))
}

/// SQLite stores and their sidecars. Conversations read from a shared store
/// carry content fingerprints; per-conversation digests of the whole store
/// would only churn, so they are not recorded.
pub fn is_sqlite_store(path: &Path) -> bool {
    let name = path
        .file_name()
        .map(|name| name.to_string_lossy())
        .unwrap_or_default();
    [".db", ".sqlite", ".sqlite3", "-wal", "-shm", "-journal"]
        .iter()
        .any(|suffix| name.ends_with(suffix))
}

/// Record the SHA-256 of each file a conversation was read from and fold
/// them into its fingerprint, so changed bytes re-index even when a file's
/// size and mtime are unchanged. SQLite stores are skipped.
pub fn apply_source_digests(
    context: &SourceHomeContext,
    conversation: &mut Conversation,
    digests: &mut DigestCache,
) -> Result<()> {
    let mut recorded = Vec::new();
    for file in &conversation.source_files {
        if is_sqlite_store(&file.path) {
            continue;
        }
        let Some(logical_path) = context.logical_path(&file.path) else {
            bail!("{} is outside the source home view", file.path.display());
        };
        let sha256 = digests.sha256(&logical_path, &file.path)?;
        recorded.push(SourceDigest {
            logical_path,
            sha256,
        });
    }
    recorded.sort_by(|left, right| left.logical_path.cmp(&right.logical_path));
    recorded.dedup_by(|left, right| left.logical_path == right.logical_path);
    if !recorded.is_empty() {
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"sess-source-digests-v1\0");
        for digest in &recorded {
            hasher.update(digest.logical_path.as_bytes());
            hasher.update(b"\0");
            hasher.update(digest.sha256.as_bytes());
            hasher.update(b"\0");
        }
        conversation.source_fingerprint = format!(
            "{}|sha256:{}",
            conversation.source_fingerprint,
            hasher.finalize().to_hex()
        );
    }
    conversation.source_digests = recorded;
    Ok(())
}

fn has_parent_dir(path: &Path) -> bool {
    path.components()
        .any(|part| matches!(part, Component::ParentDir))
}

fn join_logical(prefix: &str, rel: &Path) -> String {
    let mut parts: Vec<String> = Vec::new();
    if !prefix.is_empty() {
        parts.push(prefix.trim_end_matches('/').to_string());
    }
    parts.extend(rel.components().filter_map(|part| match part {
        Component::Normal(part) => Some(part.to_string_lossy().into_owned()),
        _ => None,
    }));
    parts.join("/")
}

fn absolute(path: &Path) -> Result<PathBuf> {
    std::path::absolute(path).with_context(|| format!("Could not resolve {}", path.display()))
}
