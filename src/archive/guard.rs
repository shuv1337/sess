use anyhow::{Result, bail};
use std::{
    fs::{self, OpenOptions},
    io::Read,
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
    process::Command,
};

pub trait NasGuard {
    fn check(&self) -> Result<()>;
}
pub struct FakeNasGuard {
    pub allowed: bool,
}
impl NasGuard for FakeNasGuard {
    fn check(&self) -> Result<()> {
        if self.allowed {
            Ok(())
        } else {
            bail!("NAS guard rejected")
        }
    }
}
pub struct FindmntNasGuard {
    pub mount: PathBuf,
    pub archive: PathBuf,
    pub source: String,
    pub fstype: String,
    pub marker: String,
}
impl NasGuard for FindmntNasGuard {
    fn check(&self) -> Result<()> {
        if self.marker.is_empty() {
            bail!("empty NAS marker");
        }
        fs::metadata(&self.mount)?;
        if fs::symlink_metadata(&self.mount)?.file_type().is_symlink() {
            bail!("NAS mount symlink rejected");
        }
        let mount_root = self.mount.canonicalize()?;
        let archive_root = self.archive.canonicalize()?;
        if !archive_root.starts_with(&mount_root) || archive_root == mount_root {
            bail!("NAS archive escapes mount");
        }
        if fs::symlink_metadata(&self.archive)?
            .file_type()
            .is_symlink()
        {
            bail!("NAS archive symlink rejected");
        }
        let out = Command::new("/usr/bin/findmnt")
            .args([
                "--noheadings",
                "--raw",
                "--direction",
                "backward",
                "--first-only",
                "-o",
                "SOURCE,FSTYPE",
                "--target",
            ])
            .arg(&archive_root)
            .output()?;
        if !out.status.success() {
            bail!("NAS mount check failed");
        }
        let output = String::from_utf8(out.stdout)?;
        if !mount_matches(&output, &self.source, &self.fstype) {
            bail!("NAS mount mismatch");
        }
        let f = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(self.archive.join(".archive-marker"))?;
        if !f.metadata()?.is_file() || f.metadata()?.dev() != fs::metadata(&archive_root)?.dev() {
            bail!("NAS marker not regular");
        }
        let mut actual = Vec::new();
        f.take(257).read_to_end(&mut actual)?;
        if actual.len() > 256 {
            bail!("NAS marker too large");
        }
        if actual.last() == Some(&b'\n') {
            actual.pop();
        }
        let expected = self.marker.as_bytes();
        let mut diff = actual.len() ^ expected.len();
        for (a, b) in actual.iter().zip(expected) {
            diff |= usize::from(a ^ b);
        }
        if diff != 0 {
            bail!("NAS marker mismatch");
        }
        Ok(())
    }
}
impl FindmntNasGuard {
    pub fn new(mount: &Path, archive: &Path) -> Self {
        Self {
            mount: mount.to_owned(),
            archive: archive.to_owned(),
            source: "10.0.2.10:/var/nfs/shared/Backups".into(),
            fstype: "nfs".into(),
            marker: "sess-archive ef935060-a806-400b-bf7b-17fbc174d6ee".into(),
        }
    }
}

fn mount_matches(output: &str, source: &str, fstype: &str) -> bool {
    let mut fields = output.split_whitespace();
    fields.next() == Some(source) && fields.next() == Some(fstype) && fields.next().is_none()
}
#[cfg(test)]
mod tests {
    use super::mount_matches;
    #[test]
    fn stacked_mount_and_overmount_fixtures() {
        // --direction backward --first-only selects the final NFS layer, not autofs.
        assert!(mount_matches(
            "10.0.2.10:/var/nfs/shared/Backups nfs\n",
            "10.0.2.10:/var/nfs/shared/Backups",
            "nfs"
        ));
        assert!(!mount_matches(
            "systemd-1 autofs\n",
            "10.0.2.10:/var/nfs/shared/Backups",
            "nfs"
        ));
        assert!(!mount_matches(
            "tmpfs tmpfs\n",
            "10.0.2.10:/var/nfs/shared/Backups",
            "nfs"
        ));
    }
}
