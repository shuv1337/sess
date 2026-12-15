//! `sess sources`: the files and databases each connector would read, for
//! building archive transfer lists that cannot drift from what sess indexes.

use std::path::{Path, PathBuf};

use serde::Serialize;

use crate::connectors::{Connector, SourceKind, SourceRole, SourceRoot};
use crate::model::Agent;

#[derive(Debug, Serialize)]
pub struct SourcesReport {
    pub home: Option<PathBuf>,
    /// False when any connector could not fully enumerate its roots.
    pub complete: bool,
    pub agents: Vec<AgentSources>,
}

#[derive(Debug, Serialize)]
pub struct AgentSources {
    pub agent: String,
    pub roots: Vec<PathBuf>,
    pub root_origins: Vec<SourceRoot>,
    pub complete: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    pub sources: Vec<SourceEntryOutput>,
}

#[derive(Debug, Serialize)]
pub struct SourceEntryOutput {
    pub path: PathBuf,
    /// Path relative to `$HOME`, when the source lives under it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub home_relative: Option<PathBuf>,
    pub kind: SourceKind,
    pub role: SourceRole,
    pub size: u64,
    pub mtime_ms: i64,
    /// For SQLite sources: mtime of the `-wal` file, which changes without
    /// touching the main database file.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub wal_mtime_ms: Option<i64>,
}

pub fn collect(connectors: &[Box<dyn Connector>], excluded: &[Agent]) -> SourcesReport {
    collect_with_home(connectors, excluded, dirs::home_dir())
}

fn collect_with_home(
    connectors: &[Box<dyn Connector>],
    excluded: &[Agent],
    home: Option<PathBuf>,
) -> SourcesReport {
    let mut agents = Vec::new();
    for connector in connectors {
        if excluded.contains(&connector.agent()) {
            continue;
        }
        let root_origins = connector.roots_with_origin();
        let roots: Vec<_> = root_origins.iter().map(|root| root.path.clone()).collect();
        let (inventory, error) = match connector.inventory(&roots) {
            Ok(inventory) => (inventory, None),
            Err(error) => (Default::default(), Some(format!("{error:#}"))),
        };
        let mut sources: Vec<SourceEntryOutput> = inventory
            .entries
            .into_iter()
            .filter_map(|entry| {
                let metadata = std::fs::metadata(&entry.path).ok()?;
                Some(SourceEntryOutput {
                    home_relative: home
                        .as_deref()
                        .and_then(|home| entry.path.strip_prefix(home).ok())
                        .map(Path::to_path_buf),
                    size: metadata.len(),
                    mtime_ms: mtime_ms(&metadata),
                    wal_mtime_ms: (entry.kind == SourceKind::Sqlite)
                        .then(|| std::fs::metadata(wal_path(&entry.path)).ok())
                        .flatten()
                        .map(|metadata| mtime_ms(&metadata)),
                    path: entry.path,
                    kind: entry.kind,
                    role: entry.role,
                })
            })
            .collect();
        sources.sort_by(|left, right| left.path.cmp(&right.path));
        sources.dedup_by(|left, right| left.path == right.path);
        agents.push(AgentSources {
            agent: connector.agent().slug().to_string(),
            roots,
            root_origins,
            complete: error.is_none() && inventory.complete,
            error,
            sources,
        });
    }
    SourcesReport {
        home,
        complete: agents.iter().all(|agent| agent.complete),
        agents,
    }
}

fn wal_path(database: &Path) -> PathBuf {
    let mut name = database.as_os_str().to_owned();
    name.push("-wal");
    PathBuf::from(name)
}

fn mtime_ms(metadata: &std::fs::Metadata) -> i64 {
    metadata
        .modified()
        .ok()
        .and_then(|time| time.duration_since(std::time::UNIX_EPOCH).ok())
        .map_or(0, |duration| duration.as_millis() as i64)
}

pub fn print_summary(report: &SourcesReport) {
    println!(
        "{:<14} {:>8} {:>8} {:>8} {:>10}  complete",
        "agent", "files", "sqlite", "other", "size"
    );
    for agent in &report.agents {
        let count = |pred: &dyn Fn(&SourceEntryOutput) -> bool| {
            agent.sources.iter().filter(|source| pred(source)).count()
        };
        let bytes: u64 = agent.sources.iter().map(|source| source.size).sum();
        println!(
            "{:<14} {:>8} {:>8} {:>8} {:>10}  {}",
            agent.agent,
            count(&|source| source.kind == SourceKind::File && source.role == SourceRole::Indexable),
            count(
                &|source| source.kind == SourceKind::Sqlite && source.role == SourceRole::Indexable
            ),
            count(&|source| source.role != SourceRole::Indexable),
            human_bytes(bytes),
            if agent.complete { "yes" } else { "NO" },
        );
        if let Some(error) = &agent.error {
            println!("  error: {error}");
        }
        for root in &agent.root_origins {
            println!("  {} ({})", root.path.display(), root.origin.as_str());
        }
    }
}

fn human_bytes(bytes: u64) -> String {
    const UNITS: [&str; 5] = ["B", "K", "M", "G", "T"];
    let mut value = bytes as f64;
    let mut unit = 0;
    while value >= 1024.0 && unit + 1 < UNITS.len() {
        value /= 1024.0;
        unit += 1;
    }
    format!("{value:.1}{}", UNITS[unit])
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::connectors::{ConnectorScan, SourceInventory};
    use anyhow::Result;
    use tempfile::TempDir;

    struct Fake {
        agent: Agent,
        paths: Vec<(PathBuf, SourceKind)>,
        fail: bool,
    }

    impl Connector for Fake {
        fn agent(&self) -> Agent {
            self.agent
        }
        fn detect(&self) -> bool {
            true
        }
        fn default_roots(&self) -> Vec<PathBuf> {
            Vec::new()
        }
        fn scan(&self, _roots: &[PathBuf], _since: Option<i64>) -> Result<ConnectorScan> {
            unreachable!("sources must never parse")
        }
        fn inventory(&self, _roots: &[PathBuf]) -> Result<SourceInventory> {
            if self.fail {
                anyhow::bail!("unreadable root");
            }
            let mut inventory = SourceInventory {
                complete: true,
                ..Default::default()
            };
            for (path, kind) in &self.paths {
                inventory.push(path.clone(), *kind, SourceRole::Indexable);
            }
            Ok(inventory)
        }
    }

    #[test]
    fn reports_home_relative_paths_wal_times_exclusions_and_errors() {
        let home = TempDir::new().unwrap();
        let file = home.path().join("a/b.jsonl");
        let db = home.path().join("c.db");
        std::fs::create_dir_all(file.parent().unwrap()).unwrap();
        std::fs::write(&file, "x").unwrap();
        std::fs::write(&db, "db").unwrap();
        std::fs::write(home.path().join("c.db-wal"), "wal").unwrap();

        let connectors: Vec<Box<dyn Connector>> = vec![
            Box::new(Fake {
                agent: Agent::ClaudeCode,
                paths: vec![
                    (file.clone(), SourceKind::File),
                    (file.clone(), SourceKind::File),
                    (home.path().join("vanished.jsonl"), SourceKind::File),
                ],
                fail: false,
            }),
            Box::new(Fake {
                agent: Agent::OpenCode,
                paths: vec![(db.clone(), SourceKind::Sqlite)],
                fail: false,
            }),
            Box::new(Fake {
                agent: Agent::Hermes,
                paths: vec![(db.clone(), SourceKind::Sqlite)],
                fail: false,
            }),
            Box::new(Fake {
                agent: Agent::Codex,
                paths: Vec::new(),
                fail: true,
            }),
        ];
        let report = collect_with_home(
            &connectors,
            &[Agent::Hermes],
            Some(home.path().to_path_buf()),
        );

        assert_eq!(report.agents.len(), 3);
        assert!(!report.complete);
        let claude = &report.agents[0];
        assert_eq!(claude.sources.len(), 1);
        assert_eq!(
            claude.sources[0].home_relative,
            Some(PathBuf::from("a/b.jsonl"))
        );
        assert!(claude.sources[0].wal_mtime_ms.is_none());
        let opencode = &report.agents[1];
        assert!(opencode.sources[0].wal_mtime_ms.is_some());
        let codex = &report.agents[2];
        assert!(!codex.complete);
        assert!(codex.error.as_deref().unwrap().contains("unreadable root"));
    }
}
