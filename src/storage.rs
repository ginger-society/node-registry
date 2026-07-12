// src/storage.rs
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs;
use std::path::PathBuf;
use flate2::read::GzDecoder;
use tar::Archive;

pub fn packages_dir() -> PathBuf {
    PathBuf::from(std::env::var("PACKAGES_DIR").unwrap_or_else(|_| "/data/packages".to_string()))
}

#[derive(Debug, Serialize, Deserialize, Clone, Default)]
pub struct DistInfo {
    pub shasum: Option<String>,
    pub integrity: Option<String>,
    pub tarball: Option<String>,
    #[serde(rename = "fileCount")]
    pub file_count: Option<u64>,
    #[serde(rename = "unpackedSize")]
    pub unpacked_size: Option<u64>,
}

#[derive(Debug, Serialize, Deserialize, Clone, Default)]
pub struct VersionInfo {
    pub name: String,
    pub version: String,
    pub description: Option<String>,
    pub license: Option<String>,
    pub main: Option<String>,
    pub engines: Option<serde_json::Value>,
    pub dependencies: Option<BTreeMap<String, String>>,
    #[serde(rename = "devDependencies")]
    pub dev_dependencies: Option<BTreeMap<String, String>>,
    pub dist: DistInfo,
    pub readme: Option<String>,
    #[serde(rename = "readmeFilename")]
    pub readme_filename: Option<String>,
    pub deprecated: Option<String>,
    #[serde(flatten)]
    pub extra: BTreeMap<String, serde_json::Value>,
}

#[derive(Debug, Serialize, Deserialize, Clone, Default)]
pub struct Manifest {
    pub name: String,
    pub description: Option<String>,
    pub readme: Option<String>,
    #[serde(rename = "dist-tags")]
    pub dist_tags: BTreeMap<String, String>,
    pub versions: BTreeMap<String, VersionInfo>,
    pub time: BTreeMap<String, String>,
    #[serde(default)]
    pub maintainers: Vec<serde_json::Value>,
    #[serde(rename = "_attachments", default)]
    pub attachments: BTreeMap<String, serde_json::Value>,
    #[serde(rename = "_rev", default)]
    pub rev: String,
}

/// Maps a package name to its on-disk directory, matching Verdaccio's layout:
/// unscoped packages get a flat dir (PACKAGES_DIR/<name>/), scoped packages
/// nest under the scope (PACKAGES_DIR/@scope/<name>/) — same as local-fs.ts's
/// getPackageStorage() path construction.
pub fn package_dir(name: &str) -> PathBuf {
    packages_dir().join(name)
}

pub fn manifest_path(name: &str) -> PathBuf {
    package_dir(name).join("package.json")
}

/// Tarball filenames drop the scope prefix (matches composeTarballFromPackage
/// in tarball-utils.ts: "@scope/name" + "1.0.0" -> "name-1.0.0.tgz"), even
/// though the file lives inside the scoped directory.
pub fn tarball_basename(name: &str, version: &str) -> String {
    let short_name = name.rsplit('/').next().unwrap_or(name);
    format!("{}-{}.tgz", short_name, version)
}

pub fn tarball_path(name: &str, filename: &str) -> PathBuf {
    package_dir(name).join(filename)
}

pub fn read_manifest(name: &str) -> Option<Manifest> {
    let content = fs::read_to_string(manifest_path(name)).ok()?;
    serde_json::from_str(&content).ok()
}

pub fn write_manifest(manifest: &Manifest) -> std::io::Result<()> {
    let dir = package_dir(&manifest.name);
    fs::create_dir_all(&dir)?;
    let content = serde_json::to_string_pretty(manifest)?;
    fs::write(manifest_path(&manifest.name), content)
}

/// Lists every package name found on disk. Scoped packages are discovered
/// by descending one extra level into any directory starting with '@',
/// mirroring dir-utils.ts's getFolders()/searchOnStorage() scope handling.
pub fn list_packages() -> Vec<String> {
    let mut names = Vec::new();
    let root = packages_dir();

    let entries = match fs::read_dir(&root) {
        Ok(e) => e,
        Err(_) => return names,
    };

    for entry in entries.flatten() {
        let path = entry.path();
        if !path.is_dir() {
            continue;
        }
        let dirname = match path.file_name().and_then(|f| f.to_str()) {
            Some(d) => d.to_string(),
            None => continue,
        };

        if dirname.starts_with('@') {
            if let Ok(scoped_entries) = fs::read_dir(&path) {
                for scoped in scoped_entries.flatten() {
                    let scoped_path = scoped.path();
                    if scoped_path.is_dir() {
                        if let Some(pkg) = scoped_path.file_name().and_then(|f| f.to_str()) {
                            names.push(format!("{}/{}", dirname, pkg));
                        }
                    }
                }
            }
        } else if path.join("package.json").exists() {
            names.push(dirname);
        }
    }

    names.sort();
    names
}



pub fn compute_tarball_stats(bytes: &[u8]) -> (u64, u64) {
    let gz = GzDecoder::new(bytes);
    let mut archive = Archive::new(gz);
    let mut file_count = 0u64;
    let mut unpacked_size = 0u64;

    if let Ok(entries) = archive.entries() {
        for entry in entries.flatten() {
            if let Ok(size) = entry.header().size() {
                file_count += 1;
                unpacked_size += size;
            }
        }
    }

    (file_count, unpacked_size)
}

pub fn write_tarball(name: &str, filename: &str, bytes: &[u8]) -> std::io::Result<()> {
    let path = storage_root().join(name).join(filename);
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    std::fs::write(path, bytes)
}

pub fn read_tarball(name: &str, filename: &str) -> Option<Vec<u8>> {
    fs::read(tarball_path(name, filename)).ok()
}

pub fn now_iso() -> String {
    chrono::Utc::now().to_rfc3339()
}