use super::valid_rel;
use anyhow::{Result, bail};
#[derive(Debug, PartialEq, Eq)]
pub enum Transfer {
    Rsync {
        args: Vec<String>,
    },
    Sqlite {
        flags: Vec<String>,
        origin: String,
        path: String,
    },
}

pub fn parse(command: &str) -> Result<Transfer> {
    const STOCK_PREFIX: &str =
        "PATH=$HOME/bin:/usr/local/bin:/opt/homebrew/bin:/opt/local/bin:$PATH ";
    let (command, stock) = if let Some(rest) = command.strip_prefix(STOCK_PREFIX) {
        (rest, true)
    } else {
        (command, false)
    };
    if stock && !command.starts_with("sqlite3_rsync --replica ") {
        bail!("command not allowed");
    }
    if command.is_empty()
        || command.bytes().any(|b| {
            b < 32
                || b == 127
                || b == b'\\'
                || b == b'\''
                || b == b'"'
                || b == b';'
                || b == b'|'
                || b == b'&'
                || b == b'$'
                || b == b'`'
                || b == b'>'
                || b == b'<'
        })
    {
        bail!("invalid command syntax");
    }
    let words: Vec<_> = command.split_ascii_whitespace().collect();
    match words.as_slice() {
        ["rsync", "--server", rest @ ..] => parse_rsync(rest),
        ["sqlite3_rsync", "--replica", rest @ ..] => parse_sqlite(rest),
        _ => bail!("command not allowed"),
    }
}
fn parse_rsync(words: &[&str]) -> Result<Transfer> {
    let mut args: Vec<String> = Vec::new();
    let mut saw_dot = false;
    let mut saw_backup = false;
    let mut saw_files = false;
    let mut saw_from0 = false;
    let mut dest_count = 0;
    let mut saw_backup_flag = false;
    let mut i = 0;
    while i < words.len() {
        let w = words[i];
        if !saw_dot {
            if w == "." {
                saw_dot = true;
                args.push(w.into());
                i += 1;
                continue;
            }
            if w == "--backup-dir" {
                if saw_backup {
                    bail!("duplicate backup-dir");
                }
                i += 1;
                let val = words
                    .get(i)
                    .ok_or_else(|| anyhow::anyhow!("missing backup dir"))?;
                check_backup(val)?;
                saw_backup = true;
                args.push(w.into());
                args.push((*val).into());
                i += 1;
                continue;
            }
            if let Some(val) = w.strip_prefix("--backup-dir=") {
                if saw_backup {
                    bail!("duplicate backup-dir");
                }
                check_backup(val)?;
                saw_backup = true;
            } else if w == "--files-from=-" {
                saw_files = true;
            } else if w == "--from0" {
                saw_from0 = true;
            } else if w.starts_with("--") {
                // The sender may use these protocol-neutral receiver options.
                if !matches!(
                    w,
                    "--numeric-ids"
                        | "--relative"
                        | "--no-implied-dirs"
                        | "--mkpath"
                        | "--no-perms"
                        | "--no-owner"
                        | "--no-group"
                        | "--no-times"
                        | "--no-links"
                        | "--no-devices"
                        | "--no-specials"
                        | "--whole-file"
                        | "--checksum"
                        | "--backup"
                ) {
                    bail!("rsync option not allowed: {w}");
                }
            } else if w == "-" {
                bail!("bare rsync dash rejected");
            } else if let Some(cluster) = w.strip_prefix('-') {
                let chars: Vec<_> = cluster.chars().collect();
                let mut j = 0;
                while j < chars.len() {
                    let c = chars[j];
                    if c == 'e' {
                        // rsync's server capability blob, e.g. -e.iLsfxC. It is not a shell command.
                        let tail: String = chars[j + 1..].iter().collect();
                        if !tail.starts_with('.')
                            || !tail[1..]
                                .chars()
                                .all(|x| x.is_ascii_alphanumeric() || x == '.')
                        {
                            bail!("invalid rsync capability");
                        }
                        break;
                    }
                    if c == 'b' {
                        saw_backup_flag = true;
                    }
                    if !"rtcbivzRd".contains(c) {
                        bail!("rsync short option not allowed: {c}");
                    }
                    j += 1;
                }
            } else {
                bail!("invalid rsync option");
            }
            args.push(w.into());
        } else {
            if w != "." {
                bail!("invalid rsync destination");
            }
            args.push(w.into());
            dest_count += 1;
        }
        i += 1;
    }
    if !saw_dot || dest_count != 1 {
        bail!("missing rsync destination");
    }
    if saw_from0 && !saw_files {
        bail!("--from0 needs --files-from=-");
    }
    if saw_backup && !saw_backup_flag && !args.iter().any(|a| a == "--backup") {
        bail!("backup-dir needs backup");
    }
    Ok(Transfer::Rsync { args })
}
pub(crate) fn check_backup(s: &str) -> Result<()> {
    let Some(ts) = s.strip_prefix("versions/") else {
        bail!("invalid backup dir");
    };
    let b = ts.as_bytes();
    if b.len() != 16
        || b[8] != b'T'
        || b[15] != b'Z'
        || !b[..8].iter().chain(&b[9..15]).all(u8::is_ascii_digit)
    {
        bail!("invalid backup dir");
    }
    Ok(())
}
fn parse_sqlite(words: &[&str]) -> Result<Transfer> {
    let mut flags = Vec::new();
    let mut paths = Vec::new();
    let mut i = 0;
    while i < words.len() {
        let w = words[i];
        match w {
            "--protocol" => {
                i += 1;
                let val = words
                    .get(i)
                    .ok_or_else(|| anyhow::anyhow!("missing protocol"))?;
                if val.is_empty() || !val.bytes().all(|c| c.is_ascii_digit()) {
                    bail!("invalid protocol");
                }
                flags.extend([w.to_owned(), (*val).to_owned()]);
            }
            "--wal-only" | "-v" => flags.push(w.into()),
            _ => {
                if w.starts_with('-') || paths.len() >= 2 {
                    bail!("invalid replica path");
                }
                paths.push(w.to_owned());
            }
        }
        i += 1;
    }
    let path = paths
        .pop()
        .ok_or_else(|| anyhow::anyhow!("missing replica path"))?;
    if !valid_rel(&path) || !path.ends_with(".db") {
        bail!("invalid replica path");
    }
    let origin = paths.pop().unwrap_or_else(|| "origin".into());
    if origin == "."
        || origin == ".."
        || origin.contains("..")
        || !origin
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'.' || b == b'_' || b == b'-')
    {
        bail!("invalid origin token");
    }
    Ok(Transfer::Sqlite {
        flags,
        origin,
        path,
    })
}
