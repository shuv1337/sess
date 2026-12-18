use anyhow::{Result, bail};
use serde::Deserialize;
use session_search::archive::{
    Layout,
    guard::{FindmntNasGuard, NasGuard},
    import_recovery::{self, ImportSummary, LegacyOptions, RecoveryOptions},
    receive, reconcile, ssh_cmd,
};
use std::{
    env,
    path::{Path, PathBuf},
};
#[derive(Default, Deserialize)]
struct Config {
    nas_mount: Option<PathBuf>,
    nas_root: Option<PathBuf>,
    state_dir: Option<PathBuf>,
    expected_source: Option<String>,
    expected_fstype: Option<String>,
    expected_marker: Option<String>,
}
fn main() {
    if let Err(e) = run() {
        eprintln!("sess-archive-receive: {e:#}");
        std::process::exit(
            if e.to_string().contains("not allowed")
                || e.to_string().contains("invalid")
                || e.to_string().contains("rejected")
            {
                126
            } else {
                1
            },
        );
    }
}
fn load_config(path: &Path, required: bool) -> Result<Config> {
    match std::fs::read_to_string(path) {
        Ok(text) => Ok(toml::from_str(&text)?),
        Err(e) if !required && e.kind() == std::io::ErrorKind::NotFound => Ok(Config::default()),
        Err(e) => Err(e.into()),
    }
}
fn run() -> Result<()> {
    let all: Vec<_> = env::args().skip(1).collect();
    let (config_path, args, required) = if all.first().is_some_and(|s| s == "--config") {
        if all.len() < 3 {
            bail!("invalid --config invocation");
        }
        (PathBuf::from(&all[1]), &all[2..], true)
    } else {
        (
            PathBuf::from("/etc/sess-archive/receiver.toml"),
            all.as_slice(),
            false,
        )
    };
    let cfg = load_config(&config_path, required)?;
    let ssh = env::var_os("SSH_CONNECTION").is_some() || env::var_os("SSH_CLIENT").is_some();
    let value = |key: &str, configured: Option<String>, default: &str| -> String {
        if ssh {
            configured.unwrap_or_else(|| default.into())
        } else {
            env::var(key)
                .ok()
                .or(configured)
                .unwrap_or_else(|| default.into())
        }
    };
    let mount = PathBuf::from(value(
        "SESS_ARCHIVE_NAS_MOUNT",
        cfg.nas_mount.map(|v| v.to_string_lossy().into_owned()),
        "/mnt/nas/Backups",
    ));
    let archive = PathBuf::from(value(
        "SESS_ARCHIVE_NAS_ROOT",
        cfg.nas_root.map(|v| v.to_string_lossy().into_owned()),
        &mount.join("sess-archive").to_string_lossy(),
    ));
    let state = PathBuf::from(value(
        "SESS_ARCHIVE_STATE_DIR",
        cfg.state_dir.map(|v| v.to_string_lossy().into_owned()),
        "/var/lib/sess-archive",
    ));
    let layout = Layout {
        nas_mount: mount.clone(),
        nas_root: archive.clone(),
        state,
    };
    let mut guard = FindmntNasGuard::new(&mount, &archive);
    guard.source = value(
        "SESS_ARCHIVE_EXPECTED_SOURCE",
        cfg.expected_source,
        &guard.source,
    );
    guard.fstype = value(
        "SESS_ARCHIVE_EXPECTED_FSTYPE",
        cfg.expected_fstype,
        &guard.fstype,
    );
    guard.marker = value(
        "SESS_ARCHIVE_EXPECTED_MARKER",
        cfg.expected_marker,
        &guard.marker,
    );
    match args {
        [cmd] if cmd == "check-nas-guard" => guard.check(),
        [cmd, host] if cmd == "reconcile" => {
            reconcile::run(&layout, &guard, host)?;
            Ok(())
        }
        [cmd, host] if cmd == "receive" => {
            let original = env::var("SSH_ORIGINAL_COMMAND")?;
            ssh_cmd::parse(&original).map_err(|_| anyhow::anyhow!("rejected command"))?;
            receive::dispatch(&layout, &guard, host, &original)
        }
        [cmd, rest @ ..] if cmd == "import-recovery" || cmd == "import-legacy-dir" => {
            if ssh {
                bail!("import rejected under SSH");
            }
            let mut flags = Flags::parse(rest)?;
            let summary = if cmd == "import-recovery" {
                let manifest = PathBuf::from(flags.take("--manifest")?);
                let staging = PathBuf::from(flags.take("--staging-root")?);
                let host = flags.take("--host")?;
                let sender_home = flags.take("--sender-home")?;
                flags.finish()?;
                import_recovery::import_recovery(
                    &layout,
                    &guard,
                    &RecoveryOptions {
                        manifest: &manifest,
                        staging_root: &staging,
                        host: &host,
                        sender_home: &sender_home,
                        dry_run: flags.dry_run,
                    },
                )?
            } else {
                let host = flags.take("--host")?;
                let source_dir = PathBuf::from(flags.take("--source-dir")?);
                let prefix = flags.take("--logical-prefix")?;
                let agent = flags.take("--agent")?;
                let sender_home = flags.optional("--sender-home");
                flags.finish()?;
                import_recovery::import_legacy_dir(
                    &layout,
                    &guard,
                    &LegacyOptions {
                        host: &host,
                        source_dir: &source_dir,
                        logical_prefix: &prefix,
                        agent: &agent,
                        sender_home: sender_home.as_deref(),
                        dry_run: flags.dry_run,
                    },
                )?
            };
            report(&summary, flags.json)?;
            if summary.errors > 0 {
                bail!(
                    "{} record(s) failed verification; nothing was written",
                    summary.errors
                );
            }
            Ok(())
        }
        [cmd, host, tail @ ..] if cmd == "--local-rsh" => {
            if ssh {
                bail!("local-rsh rejected under SSH");
            }
            let tail = if tail.len() >= 4 && tail[0] == "-e" && tail[1] == "none" && tail[2] == "--"
            {
                &tail[3..]
            } else {
                tail
            };
            let Some((_dummy, original)) = tail.split_first() else {
                bail!("invalid local-rsh invocation");
            };
            let original = original.join(" ");
            ssh_cmd::parse(&original).map_err(|_| anyhow::anyhow!("rejected command"))?;
            receive::dispatch(&layout, &guard, host, &original)
        }
        _ => bail!("command not allowed"),
    }
}

/// `--name value` flags for the import subcommands; each may appear once.
struct Flags {
    values: Vec<(String, String)>,
    dry_run: bool,
    json: bool,
}
impl Flags {
    fn parse(args: &[String]) -> Result<Self> {
        let mut flags = Self {
            values: Vec::new(),
            dry_run: false,
            json: false,
        };
        let mut i = 0;
        while i < args.len() {
            let arg = &args[i];
            match arg.as_str() {
                "--dry-run" => flags.dry_run = true,
                "--json" => flags.json = true,
                "--manifest" | "--staging-root" | "--host" | "--sender-home" | "--source-dir"
                | "--logical-prefix" | "--agent" => {
                    let value = args
                        .get(i + 1)
                        .ok_or_else(|| anyhow::anyhow!("missing value for {arg}"))?;
                    if flags.values.iter().any(|(k, _)| k == arg) {
                        bail!("duplicate {arg}");
                    }
                    flags.values.push((arg.clone(), value.clone()));
                    i += 1;
                }
                _ => bail!("unknown argument {arg:?}"),
            }
            i += 1;
        }
        Ok(flags)
    }
    fn optional(&mut self, name: &str) -> Option<String> {
        let index = self.values.iter().position(|(k, _)| k == name)?;
        Some(self.values.remove(index).1)
    }
    fn take(&mut self, name: &str) -> Result<String> {
        self.optional(name)
            .ok_or_else(|| anyhow::anyhow!("missing {name}"))
    }
    fn finish(&self) -> Result<()> {
        match self.values.first() {
            Some((name, _)) => bail!("{name} not allowed here"),
            None => Ok(()),
        }
    }
}
fn report(summary: &ImportSummary, json: bool) -> Result<()> {
    if json {
        println!("{}", serde_json::to_string_pretty(summary)?);
        return Ok(());
    }
    let mode = if summary.dry_run { "dry run" } else { "import" };
    println!(
        "{mode} {}: total={} would_import={} imported={} already_present={} collisions={} skipped={} errors={} nas_guard_ok={}",
        summary.host,
        summary.total,
        summary.would_import,
        summary.imported,
        summary.already_present,
        summary.collisions,
        summary.skipped,
        summary.errors,
        summary.nas_guard_ok,
    );
    for c in &summary.collision_details {
        println!(
            "collision {} live={} recovered={} -> {}",
            c.logical_path, c.live_sha256, c.recovered_sha256, c.physical_rel
        );
    }
    for e in &summary.error_details {
        println!("error {e}");
    }
    Ok(())
}
