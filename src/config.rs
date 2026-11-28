use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use croner::Cron;
use serde::Deserialize;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// Extra job files: a path to a `.toml` file, or a directory whose `*.toml` files are
    /// read in name order. Relative paths are resolved against this config's directory.
    #[serde(default)]
    pub include: Vec<PathBuf>,
    #[serde(default)]
    pub global: Global,
    #[serde(default)]
    pub encryption: Encryption,
    #[serde(rename = "job", default)]
    pub jobs: Vec<Job>,
}

/// An included file: jobs only, so a drop-in can't change `[global]` or `[encryption]`.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct JobsFile {
    #[serde(rename = "job", default)]
    jobs: Vec<Job>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum EncryptionType {
    #[default]
    None,
    Age,
}

/// Client-side encryption, applied to every job unless it sets `encrypt = false`.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Encryption {
    #[serde(rename = "type", default)]
    pub kind: EncryptionType,
    /// Public keys to encrypt to: `age1...`, `ssh-ed25519 ...`/`ssh-rsa ...`, or paths to
    /// files holding such keys (e.g. `~/.ssh/id_ed25519.pub`).
    #[serde(default)]
    pub recipients: Vec<String>,
    /// Private key for `s3ync restore` (age identity file or SSH private key). When
    /// `recipients` is empty, new objects are encrypted to this key's public key.
    pub identity: Option<PathBuf>,
}

impl Encryption {
    pub fn enabled(&self) -> bool {
        self.kind != EncryptionType::None
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct Global {
    pub state_dir: PathBuf,
    pub log_level: String,
    /// Max concurrent uploads/deletes across all jobs.
    pub concurrency: usize,
    /// Full reconcile interval, catches anything the watcher missed. 0 disables.
    pub rescan_interval_secs: u64,
    /// Files at or above this size use multipart upload.
    pub multipart_threshold_mb: u64,
    pub part_size_mb: u64,
    /// Needed for most S3-compatible stores (MinIO etc). Endpoint comes from AWS_ENDPOINT_URL.
    pub force_path_style: bool,
}

impl Default for Global {
    fn default() -> Self {
        Self {
            state_dir: PathBuf::from("/var/lib/s3ync"),
            log_level: "info".into(),
            concurrency: 4,
            rescan_interval_secs: 3600,
            multipart_threshold_mb: 16,
            part_size_mb: 16,
            force_path_style: false,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Mode {
    Sync,
    Backup,
}

/// How backup archives are named in the bucket.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Naming {
    /// `<prefix><name>.tar.zst`, overwritten each run; history comes from bucket versioning.
    #[default]
    Fixed,
    /// `<prefix><name>/<name>-<UTC time>.tar.zst`, for buckets without versioning (e.g. R2).
    Timestamp,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Job {
    pub name: String,
    pub mode: Mode,
    pub bucket: String,
    pub source: PathBuf,
    #[serde(default)]
    pub prefix: String,
    #[serde(default)]
    pub delete: bool,
    #[serde(default)]
    pub exclude: Vec<String>,
    #[serde(default = "default_debounce_ms")]
    pub debounce_ms: u64,
    #[serde(default)]
    pub follow_symlinks: bool,
    #[serde(default)]
    pub naming: Naming,
    /// Timestamped backups to keep, oldest are deleted after a run. 0 keeps all.
    #[serde(default)]
    pub keep_last: u32,
    /// Cron expression (local time) for backups taken by the daemon, e.g. "0 2 * * *".
    /// Without it the job only runs via `s3ync backup`.
    pub schedule: Option<String>,
    #[serde(skip)]
    pub cron: Option<Cron>,
    /// Set to false to opt this job out of `[encryption]`.
    #[serde(default = "yes")]
    pub encrypt: bool,
    /// Whether new objects of this job are encrypted (`[encryption]` on and `encrypt`).
    #[serde(skip)]
    pub encrypted: bool,
}

fn yes() -> bool {
    true
}

pub const ENCRYPTED_SUFFIX: &str = ".age";

fn default_debounce_ms() -> u64 {
    3000
}

impl Job {
    pub fn debounce(&self) -> Duration {
        Duration::from_millis(self.debounce_ms)
    }

    /// S3 key for a path relative to `source` (always `/`-separated).
    pub fn key_for(&self, rel: &str) -> String {
        format!("{}{}", self.prefix, rel)
    }

    /// S3 key of a synced file: `key_for(rel)`, plus `.age` when encrypted.
    pub fn object_key(&self, rel: &str) -> String {
        let key = self.key_for(rel);
        if self.encrypted {
            key + ENCRYPTED_SUFFIX
        } else {
            key
        }
    }
}

impl Config {
    /// `check_sources`: require every job's `source` to exist. Off for commands that
    /// don't read them (restore on a fresh machine, keygen, status).
    pub fn load(path: &Path, check_sources: bool) -> Result<Self> {
        let raw = std::fs::read_to_string(path)
            .with_context(|| format!("reading config {}", path.display()))?;
        let mut cfg: Config =
            toml::from_str(&raw).with_context(|| format!("parsing config {}", path.display()))?;
        let base = path.parent().unwrap_or(Path::new("."));
        for inc in cfg.include.clone() {
            for file in include_files(&base.join(inc))? {
                let raw = std::fs::read_to_string(&file)
                    .with_context(|| format!("reading include {}", file.display()))?;
                let part: JobsFile = toml::from_str(&raw)
                    .with_context(|| format!("parsing include {}", file.display()))?;
                cfg.jobs.extend(part.jobs);
            }
        }
        cfg.validate(check_sources)?;
        Ok(cfg)
    }

    fn validate(&mut self, check_sources: bool) -> Result<()> {
        if self.jobs.is_empty() {
            bail!("no [[job]] entries in config");
        }
        if self.global.concurrency == 0 {
            bail!("global.concurrency must be at least 1");
        }
        // S3 minimum part size is 5 MiB (except the last part).
        if self.global.part_size_mb < 5 {
            bail!("global.part_size_mb must be at least 5");
        }

        let enc = &mut self.encryption;
        if enc.enabled() && enc.recipients.is_empty() && enc.identity.is_none() {
            bail!("encryption: set recipients (public keys), or identity (see `s3ync keygen`)");
        }
        if !enc.enabled() && (!enc.recipients.is_empty() || enc.identity.is_some()) {
            bail!("encryption: recipients/identity set but type is not \"age\"");
        }
        enc.identity = enc
            .identity
            .take()
            .map(|p| crate::crypto::expand_tilde(&p.to_string_lossy()));
        let encryption_on = enc.enabled();

        let mut names = HashSet::new();
        for job in &mut self.jobs {
            let name = job.name.clone();
            if name.is_empty()
                || !name
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
            {
                bail!("job name {name:?} must be non-empty and only contain [A-Za-z0-9_-]");
            }
            if !names.insert(name.clone()) {
                bail!("duplicate job name {name:?}");
            }
            if job.mode == Mode::Backup && job.delete {
                bail!("job {name:?}: delete is not supported for mode = \"backup\"");
            }
            if job.mode != Mode::Backup && (job.naming != Naming::Fixed || job.keep_last > 0) {
                bail!("job {name:?}: naming and keep_last only apply to mode = \"backup\"");
            }
            if let Some(expr) = &job.schedule {
                if job.mode != Mode::Backup {
                    bail!("job {name:?}: schedule only applies to mode = \"backup\"");
                }
                let cron = expr
                    .parse::<Cron>()
                    .with_context(|| format!("job {name:?}: invalid schedule {expr:?}"))?;
                if cron
                    .find_next_occurrence(&chrono::Local::now(), false)
                    .is_err()
                {
                    bail!("job {name:?}: schedule {expr:?} never fires");
                }
                job.cron = Some(cron);
            }
            if job.naming == Naming::Fixed && job.keep_last > 0 {
                bail!(
                    "job {name:?}: keep_last needs naming = \"timestamp\" \
                     (fixed naming keeps history through bucket versioning)"
                );
            }
            if job.bucket.is_empty() {
                bail!("job {name:?}: bucket is empty");
            }
            if !job.source.is_absolute() {
                bail!("job {name:?}: source must be an absolute path");
            }
            job.encrypted = encryption_on && job.encrypt;
            if check_sources && !job.source.is_dir() {
                bail!(
                    "job {name:?}: source {} is not a directory",
                    job.source.display()
                );
            }
            job.prefix = normalize_prefix(&job.prefix);
        }
        Ok(())
    }
}

/// A file as is, or a directory's `*.toml` files sorted by name.
fn include_files(path: &Path) -> Result<Vec<PathBuf>> {
    if !path.is_dir() {
        if !path.is_file() {
            bail!("include {} does not exist", path.display());
        }
        return Ok(vec![path.to_path_buf()]);
    }
    let mut files = Vec::new();
    for entry in
        std::fs::read_dir(path).with_context(|| format!("reading include {}", path.display()))?
    {
        let p = entry?.path();
        if p.is_file() && p.extension().is_some_and(|e| e == "toml") {
            files.push(p);
        }
    }
    files.sort();
    Ok(files)
}

/// "/a/b" -> "a/b/", "" -> "".
fn normalize_prefix(p: &str) -> String {
    let p = p.trim_matches('/');
    if p.is_empty() {
        String::new()
    } else {
        format!("{p}/")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prefix_normalization() {
        assert_eq!(normalize_prefix(""), "");
        assert_eq!(normalize_prefix("/"), "");
        assert_eq!(normalize_prefix("photos"), "photos/");
        assert_eq!(normalize_prefix("/a/b/"), "a/b/");
    }

    #[test]
    fn parses_example() {
        let dir = tempfile::tempdir().unwrap();
        let toml = format!(
            r#"
            [global]
            state_dir = "/tmp/x"

            [[job]]
            name = "photos"
            mode = "sync"
            bucket = "b"
            source = "{}"
            prefix = "/photos"
            exclude = ["*.tmp"]
            "#,
            dir.path().display()
        );
        let mut cfg: Config = toml::from_str(&toml).unwrap();
        cfg.validate(true).unwrap();
        assert_eq!(cfg.jobs[0].prefix, "photos/");
        assert_eq!(cfg.jobs[0].key_for("a/b.jpg"), "photos/a/b.jpg");
        assert_eq!(cfg.global.concurrency, 4);
    }

    #[test]
    fn backup_rejects_delete() {
        let dir = tempfile::tempdir().unwrap();
        let toml = |delete| {
            format!(
                "[[job]]\nname = \"x\"\nmode = \"backup\"\nbucket = \"b\"\nsource = \"{}\"\ndelete = {delete}\n",
                dir.path().display()
            )
        };
        let mut cfg: Config = toml::from_str(&toml(false)).unwrap();
        cfg.validate(true).unwrap();
        let mut cfg: Config = toml::from_str(&toml(true)).unwrap();
        assert!(cfg.validate(true).is_err());
    }

    #[test]
    fn keep_last_needs_timestamp_naming() {
        let dir = tempfile::tempdir().unwrap();
        let toml = |mode, extra| {
            format!(
                "[[job]]\nname = \"x\"\nmode = \"{mode}\"\nbucket = \"b\"\nsource = \"{}\"\n{extra}\n",
                dir.path().display()
            )
        };
        let ok = |mode, extra| {
            let mut cfg: Config = toml::from_str(&toml(mode, extra)).unwrap();
            cfg.validate(true).is_ok()
        };
        assert!(ok("backup", "naming = \"timestamp\"\nkeep_last = 7"));
        assert!(ok("backup", "naming = \"timestamp\""));
        assert!(!ok("backup", "keep_last = 7"));
        assert!(!ok("sync", "naming = \"timestamp\""));
        assert!(ok("backup", "schedule = \"0 2 * * *\""));
        assert!(!ok("backup", "schedule = \"0 25 * * *\""));
        assert!(!ok("backup", "schedule = \"0 0 30 2 *\""));
        assert!(!ok("sync", "schedule = \"0 2 * * *\""));
    }

    #[test]
    fn encryption_per_job() {
        let dir = tempfile::tempdir().unwrap();
        let toml = format!(
            r#"
            [encryption]
            type = "age"
            identity = "/nonexistent/age.key"

            [[job]]
            name = "a"
            mode = "sync"
            bucket = "b"
            source = "{0}"

            [[job]]
            name = "b"
            mode = "sync"
            bucket = "b"
            source = "{0}"
            encrypt = false
            "#,
            dir.path().display()
        );
        let mut cfg: Config = toml::from_str(&toml).unwrap();
        cfg.validate(true).unwrap();
        assert_eq!(cfg.jobs[0].object_key("x/y.txt"), "x/y.txt.age");
        assert_eq!(cfg.jobs[1].object_key("x/y.txt"), "x/y.txt");

        let mut cfg: Config =
            toml::from_str(&toml.replace("identity = \"/nonexistent/age.key\"", "")).unwrap();
        assert!(cfg.validate(true).is_err(), "age without keys");
    }

    #[test]
    fn includes_jobs_from_files_and_dirs() {
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().display();
        let job = |name: &str| {
            format!(
                "[[job]]\nname = \"{name}\"\nmode = \"backup\"\nbucket = \"b\"\nsource = \"{src}\"\n"
            )
        };
        std::fs::create_dir(dir.path().join("jobs.d")).unwrap();
        std::fs::write(dir.path().join("jobs.d/b.toml"), job("b")).unwrap();
        std::fs::write(dir.path().join("jobs.d/a.toml"), job("a")).unwrap();
        std::fs::write(dir.path().join("jobs.d/notes.txt"), "ignored").unwrap();
        std::fs::write(dir.path().join("extra.toml"), job("c")).unwrap();
        let main = dir.path().join("config.toml");
        std::fs::write(
            &main,
            format!("include = [\"jobs.d\", \"extra.toml\"]\n{}", job("main")),
        )
        .unwrap();

        let cfg = Config::load(&main, true).unwrap();
        let names: Vec<_> = cfg.jobs.iter().map(|j| j.name.as_str()).collect();
        assert_eq!(names, ["main", "a", "b", "c"]);

        // Included files hold jobs only, and job names stay unique across files.
        std::fs::write(
            dir.path().join("jobs.d/c.toml"),
            "[encryption]\ntype = \"none\"\n",
        )
        .unwrap();
        assert!(Config::load(&main, true).is_err());
        std::fs::write(dir.path().join("jobs.d/c.toml"), job("a")).unwrap();
        assert!(Config::load(&main, true).is_err());
        std::fs::remove_file(dir.path().join("jobs.d/c.toml")).unwrap();

        std::fs::write(&main, "include = [\"missing.d\"]\n").unwrap();
        assert!(Config::load(&main, true).is_err());
    }

    #[test]
    fn sources_optional_for_restore() {
        let toml = "[[job]]\nname = \"x\"\nmode = \"sync\"\nbucket = \"b\"\nsource = \"/nonexistent/dir\"\n";
        let mut cfg: Config = toml::from_str(toml).unwrap();
        assert!(cfg.validate(true).is_err());
        let mut cfg: Config = toml::from_str(toml).unwrap();
        cfg.validate(false).unwrap();
    }
}
