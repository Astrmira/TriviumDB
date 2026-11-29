//! 不可变数据库代际的发布、解析与 Reader 租约管理。
//!
//! Writer 在独立 generation 目录完成构建和 manifest 校验后，才通过临时文件、
//! fsync 与原子 rename 发布 `current.json`。Reader 使用运行时目录中的租约保护
//! 正在读取的旧代际，使发布新版本与回收旧版本解耦；Immutable 数据目录本身始终
//! 保持零写。所有 generation/file 名称都按单一路径组件校验，避免目录穿越。

use crate::VectorType;
use crate::database::DatabaseReader;
use crate::error::{Result, TriviumError};
use crate::storage::fs::{rename_publication_entry, sync_parent_directory};
use fs2::FileExt;
use serde::{Deserialize, Serialize};
use std::ops::Deref;
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

const CURRENT_VERSION: u16 = 1;
static CURRENT_NONCE: AtomicU64 = AtomicU64::new(1);
// 使用已有的管理保留前缀，避免与已发布的合法代际名冲突。
const MANAGEMENT_LOCK: &str = ".tdb-reclaim-management.lock";

fn lease_error(id: &str, error: std::io::Error) -> TriviumError {
    if super::fs::lock_contended(&error) {
        TriviumError::GenerationBusy {
            generation_id: id.to_owned(),
        }
    } else {
        TriviumError::Io(error)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CurrentGeneration {
    pub format_version: u16,
    pub generation_id: String,
    pub database_file: String,
}

const RECLAIM_PREFIX: &str = ".tdb-reclaim-";

#[derive(Serialize, Deserialize, PartialEq, Eq)]
struct ReclaimRecord {
    generation: String,
    database_file: String,
    files: Vec<String>,
}

#[derive(Debug, Clone)]
enum RuntimePath {
    Explicit(PathBuf),
    DefaultBase(PathBuf),
}

#[derive(Debug, Clone)]
pub struct GenerationStore {
    root: PathBuf,
    runtime_root: RuntimePath,
    path_error: Option<(std::io::ErrorKind, String)>,
}

impl GenerationStore {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self::from_paths(root.into(), None)
    }

    pub fn with_runtime_dir(root: impl Into<PathBuf>, runtime_root: impl Into<PathBuf>) -> Self {
        Self::from_paths(root.into(), Some(runtime_root.into()))
    }

    fn from_paths(root: PathBuf, runtime_root: Option<PathBuf>) -> Self {
        let mut path_error = None;
        let mut anchor = |path: PathBuf| match std::path::absolute(&path) {
            Ok(absolute) => absolute,
            Err(error) => {
                path_error = Some((
                    error.kind(),
                    format!("代际路径解析失败 (Generation path resolution failed): {error}"),
                ));
                path
            }
        };
        let root = anchor(root);
        let runtime_root = match runtime_root {
            Some(path) => RuntimePath::Explicit(anchor(path)),
            None => {
                RuntimePath::DefaultBase(anchor(std::env::temp_dir().join("triviumdb-runtime")))
            }
        };
        Self {
            root,
            runtime_root,
            path_error,
        }
    }

    fn ensure_path(&self) -> Result<()> {
        if let Some((kind, reason)) = &self.path_error {
            return Err(std::io::Error::new(*kind, reason.clone()).into());
        }
        Ok(())
    }

    fn runtime_directory(&self) -> Result<PathBuf> {
        self.ensure_path()?;
        let base = match &self.runtime_root {
            RuntimePath::Explicit(directory) => return Ok(directory.clone()),
            RuntimePath::DefaultBase(base) => base,
        };
        // 根目录存在后按规范路径确定身份，构造时机和常规路径别名共享锁空间。
        let mut hasher = crc32fast::Hasher::new();
        hasher.update(self.root.canonicalize()?.to_string_lossy().as_bytes());
        Ok(base.join(format!("store-{:08x}", hasher.finalize())))
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn generation_dir(&self, generation_id: &str) -> Result<PathBuf> {
        self.ensure_path()?;
        validate_generation_name(generation_id)?;
        Ok(self.root.join(generation_id))
    }

    pub fn database_path(&self, generation_id: &str, database_file: &str) -> Result<PathBuf> {
        validate_new_database_name(database_file)?;
        Ok(self.generation_dir(generation_id)?.join(database_file))
    }

    pub fn prepare_generation(&self, generation_id: &str, database_file: &str) -> Result<PathBuf> {
        let path = self.database_path(generation_id, database_file)?;
        let directory = path
            .parent()
            .ok_or_else(|| TriviumError::InvalidInput("generation 数据库路径缺少父目录".into()))?;
        std::fs::create_dir_all(&self.root)?;
        let _management = self.lock_management_exclusive()?;
        self.ensure_not_reclaiming(generation_id)?;
        match std::fs::create_dir(directory) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                return Err(TriviumError::GenerationBusy {
                    generation_id: generation_id.into(),
                });
            }
            Err(error) => return Err(error.into()),
        }
        Ok(path)
    }

    pub fn publish_current(
        &self,
        generation_id: &str,
        database_file: &str,
    ) -> Result<CurrentGeneration> {
        self.ensure_path()?;
        std::fs::create_dir_all(&self.root)?;
        let _management = self.lock_management_exclusive()?;
        validate_new_database_name(database_file)?;
        let database_path = self
            .canonical_generation_dir(generation_id)?
            .join(database_file);
        self.ensure_not_reclaiming(
            database_path
                .parent()
                .and_then(Path::file_name)
                .and_then(|s| s.to_str())
                .unwrap_or(generation_id),
        )?;
        validate_generation_database(&database_path, generation_id)?;
        let current = CurrentGeneration {
            format_version: CURRENT_VERSION,
            generation_id: generation_id.to_string(),
            database_file: database_file.to_string(),
        };
        let target = self.root.join("current.json");
        let temporary = self.root.join(format!(
            ".current.{}.{}.tmp",
            std::process::id(),
            CURRENT_NONCE.fetch_add(1, Ordering::Relaxed)
        ));
        let bytes = serde_json::to_vec_pretty(&current).map_err(|error| {
            TriviumError::ImmutableArtifactInvalid {
                reason: error.to_string(),
            }
        })?;
        let result = crate::error::WriteErrorInfo::capture(|write| {
            use std::io::Write;
            write.phase = crate::error::WritePhase::Publish;
            let mut file = std::fs::File::create(&temporary)?;
            file.write_all(&bytes)?;
            file.sync_all()?;
            drop(file);
            rename_publication_entry(&temporary, &target)?;
            // 指针已对读者可见，后续同步失败需由调用方核对发布结果。
            write.outcome = crate::error::WriteOutcome::Unknown;
            #[cfg(feature = "test-hooks")]
            crate::test_hooks::io_result(
                crate::test_hooks::IoPoint::GenerationPointerDirectorySync,
            )?;
            sync_parent_directory(&target)?;
            Ok(())
        });
        if result.is_err() {
            std::fs::remove_file(&temporary).ok();
        }
        result?;
        Ok(current)
    }

    pub fn resolve_current(&self) -> Result<CurrentGeneration> {
        self.ensure_path()?;
        let path = self.root.join("current.json");
        let bytes = super::snapshot::read_bounded_metadata(&path).map_err(|error| {
            TriviumError::ImmutableArtifactInvalid {
                reason: format!("无法读取 {}: {error}", path.display()),
            }
        })?;
        let current: CurrentGeneration = serde_json::from_slice(&bytes).map_err(|error| {
            TriviumError::ImmutableArtifactInvalid {
                reason: format!("current.json 无效: {error}"),
            }
        })?;
        if current.format_version != CURRENT_VERSION {
            return Err(TriviumError::ImmutableArtifactInvalid {
                reason: "current.json 版本不受支持".into(),
            });
        }
        validate_generation_name(&current.generation_id)?;
        validate_component(&current.database_file, "database_file")?;
        Ok(current)
    }

    pub fn open_current<T>(&self, dim: usize) -> Result<GenerationReader<T>>
    where
        T: VectorType + serde::Serialize + serde::de::DeserializeOwned,
    {
        let (physical_management, _runtime_management) = self.lock_management_shared()?;
        let current = self.resolve_current()?;
        let directory = self.canonical_generation_dir(&current.generation_id)?;
        let lease_path = self.reader_lock_path(&directory)?;
        std::fs::create_dir_all(self.runtime_directory()?)?;
        let lease = std::fs::OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .open(&lease_path)?;
        FileExt::try_lock_shared(&lease)
            .map_err(|error| lease_error(&current.generation_id, error))?;
        let path = directory.join(&current.database_file);
        // 清单属于不可变代际。同一物理文件在不同 runtime 和挂载别名下共享系统锁。
        let manifest_path = super::snapshot::manifest_path(&path.to_string_lossy());
        let manifest_lease = std::fs::File::open(&manifest_path)
            .map_err(|e| super::snapshot::manifest_io_error(&manifest_path, e))?;
        FileExt::try_lock_shared(&manifest_lease)
            .map_err(|e| lease_error(&current.generation_id, e))?;
        // 旧根目录可能尚无管理锁；同时检查指针和文件身份，覆盖退役后同名重建。
        if physical_management.is_none()
            && (self.resolve_current()? != current
                || same_file::Handle::from_file(manifest_lease.try_clone()?)?
                    != same_file::Handle::from_path(&manifest_path)?)
        {
            return Err(TriviumError::GenerationBusy {
                generation_id: current.generation_id,
            });
        }
        let manifest = crate::storage::snapshot::read_generation_manifest(
            &path.to_string_lossy(),
            &current.generation_id,
        )?;
        let expected_count = manifest.node_count;
        let reader =
            DatabaseReader::open_declared_generation(&path.to_string_lossy(), dim, manifest)?;
        let node_count = reader.node_count()?;
        if node_count != expected_count {
            return Err(TriviumError::ImmutableArtifactInvalid {
                reason: format!(
                    "manifest node_count {} 与数据库 {} 不一致",
                    expected_count, node_count
                ),
            });
        }
        Ok(GenerationReader {
            reader,
            current,
            _lease: lease,
            _manifest_lease: manifest_lease,
        })
    }

    pub fn reclaim_generation(&self, generation_id: &str) -> Result<()> {
        validate_generation_name(generation_id)?;
        let _management = self.lock_management_exclusive()?;
        let current = self.resolve_current()?;
        if current.generation_id == generation_id {
            return Err(TriviumError::GenerationBusy {
                generation_id: generation_id.to_string(),
            });
        }
        let directory = match self.canonical_generation_dir(generation_id) {
            Err(TriviumError::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => {
                let marker = self.reclaim_marker(generation_id);
                if marker.try_exists()? {
                    let current_directory =
                        self.canonical_generation_dir(&current.generation_id)?;
                    validate_generation_database(
                        &current_directory.join(&current.database_file),
                        &current.generation_id,
                    )?;
                    let record = Self::read_reclaim_record(&marker, generation_id)?;
                    Self::finish_reclaim(&marker, &record)?;
                }
                return Ok(());
            }
            result => result?,
        };
        let current_directory = self.canonical_generation_dir(&current.generation_id)?;
        if directory == current_directory
            || same_file::is_same_file(&directory, &current_directory)?
        {
            return Err(TriviumError::GenerationBusy {
                generation_id: generation_id.to_string(),
            });
        }
        let lease_path = self.reader_lock_path(&directory)?;
        std::fs::create_dir_all(self.runtime_directory()?)?;
        let lease = std::fs::OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .open(&lease_path)?;
        FileExt::try_lock_exclusive(&lease).map_err(|error| lease_error(generation_id, error))?;
        validate_generation_database(
            &current_directory.join(&current.database_file),
            &current.generation_id,
        )?;
        let name = directory
            .file_name()
            .and_then(|name| name.to_str())
            .ok_or_else(|| {
                TriviumError::InvalidInput("代际名称无效 (Invalid generation name)".into())
            })?;
        let marker = self.reclaim_marker(name);
        // 只有完整校验过的原目录可以进入回收区。残留记录不能授权删除同名替代目录。
        let record = validate_reclaim_target(&directory)?;
        let manifest =
            std::fs::File::open(directory.join(format!("{}.manifest.json", record.database_file)))?;
        FileExt::try_lock_exclusive(&manifest).map_err(|e| lease_error(generation_id, e))?;
        if marker.try_exists()? {
            if Self::read_reclaim_record(&marker, name)? != record {
                return Err(TriviumError::GenerationBusy {
                    generation_id: name.to_owned(),
                });
            }
        } else {
            let mut temporary = tempfile::NamedTempFile::new_in(&self.root)?;
            serde_json::to_writer(temporary.as_file_mut(), &record)
                .map_err(std::io::Error::other)?;
            temporary.as_file().sync_all()?;
            let temporary = temporary.into_temp_path();
            super::fs::rename_new(&temporary, &marker)?;
            sync_parent_directory(&marker)?;
        }
        let retired = marker.with_extension("retired");
        // 管理排他锁覆盖余下回收过程；Windows 移动目录前先释放内部文件。
        drop(manifest);
        super::fs::rename_new(&directory, &retired)?;
        sync_parent_directory(&retired)?;
        Self::finish_reclaim(&marker, &record)
    }

    fn finish_reclaim(marker: &Path, record: &ReclaimRecord) -> Result<()> {
        let directory = marker.with_extension("retired");
        match directory.symlink_metadata() {
            Ok(metadata) if !metadata.is_dir() => {
                return Err(TriviumError::ImmutableArtifactInvalid {
                    reason: "回收区须为实际目录 (Retired generation must be a physical directory)"
                        .into(),
                });
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                std::fs::remove_file(marker)?;
                sync_parent_directory(marker)?;
                return Ok(());
            }
            result => {
                result?;
            }
        }
        // 只删除初次校验过的普通文件，重试时允许其中部分文件已经移除。
        // 使用物理目录的扩展路径，保留旧版 Windows 主文件名末尾的点和空格。
        let directory = directory.canonicalize()?;
        let mut remaining = Vec::new();
        for entry in std::fs::read_dir(&directory)? {
            let entry = entry?;
            if !entry.file_type()?.is_file()
                || !record
                    .files
                    .iter()
                    .any(|name| entry.file_name() == name.as_str())
            {
                return Err(TriviumError::ImmutableArtifactInvalid {
                    reason: "回收目录含未登记制品 (Unregistered reclamation artifact)".into(),
                });
            }
            remaining.push(entry.path());
        }
        for file in remaining {
            std::fs::remove_file(file)?;
            #[cfg(feature = "test-hooks")]
            crate::test_hooks::io_result(crate::test_hooks::IoPoint::GenerationArtifactRemoved)?;
        }
        std::fs::remove_dir(&directory)?;
        sync_parent_directory(&directory)?;
        std::fs::remove_file(marker)?;
        sync_parent_directory(marker)?;
        Ok(())
    }

    fn reclaim_marker(&self, generation: &str) -> PathBuf {
        self.root.join(format!("{RECLAIM_PREFIX}{generation}.json"))
    }

    fn ensure_not_reclaiming(&self, generation: &str) -> Result<()> {
        if self.reclaim_marker(generation).try_exists()? {
            return Err(TriviumError::GenerationBusy {
                generation_id: generation.to_owned(),
            });
        }
        Ok(())
    }

    fn read_reclaim_record(path: &Path, generation: &str) -> Result<ReclaimRecord> {
        let invalid = || TriviumError::ImmutableArtifactInvalid {
            reason: "代际回收记录无效 (Invalid generation reclamation record)".into(),
        };
        if !path.symlink_metadata()?.is_file() {
            return Err(invalid());
        }
        let record: ReclaimRecord =
            serde_json::from_slice(&super::snapshot::read_bounded_metadata(path)?)
                .map_err(|_| invalid())?;
        if !super::artifacts::names_equal(&record.generation, generation) {
            return Err(invalid());
        }
        validate_component(&record.database_file, "database_file")?;
        if !record.files.contains(&record.database_file)
            || record.files.iter().any(|name| {
                if name == &record.database_file {
                    return false;
                }
                super::artifacts::reserved_suffix(name, &record.database_file).is_none_or(
                    |suffix| {
                        !super::artifacts::CHECKPOINT_SUFFIXES
                            .iter()
                            .chain(&[".manifest.json", ".lock", ".wal"])
                            .any(|expected| super::artifacts::names_equal(expected, suffix))
                            && !suffix.rsplit_once('.').is_some_and(|(prefix, n)| {
                                super::artifacts::names_equal(prefix, ".pld")
                                    && n.parse::<u64>().is_ok()
                            })
                    },
                )
            })
        {
            return Err(invalid());
        }
        Ok(record)
    }

    fn lock_management_shared(&self) -> Result<(Option<std::fs::File>, std::fs::File)> {
        // 只读打开旧版本根目录时不创建任何库内文件；清单租约仍保护已取得的读者。
        self.ensure_path()?;
        let physical = match std::fs::File::open(self.root.join(MANAGEMENT_LOCK)) {
            Ok(file) => {
                FileExt::lock_shared(&file)?;
                Some(file)
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
            Err(error) => return Err(error.into()),
        };
        let runtime_root = self.runtime_directory()?;
        std::fs::create_dir_all(&runtime_root)?;
        let file = std::fs::OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .open(runtime_root.join("generation.lock"))?;
        file.lock_shared()?;
        Ok((physical, file))
    }

    fn lock_management_exclusive(&self) -> Result<(std::fs::File, std::fs::File)> {
        self.ensure_path()?;
        let physical = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(self.root.join(MANAGEMENT_LOCK))?;
        FileExt::lock_exclusive(&physical)?;
        let runtime_root = self.runtime_directory()?;
        std::fs::create_dir_all(&runtime_root)?;
        let file = std::fs::OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .open(runtime_root.join("generation.lock"))?;
        file.lock_exclusive()?;
        Ok((physical, file))
    }

    fn canonical_generation_dir(&self, generation_id: &str) -> Result<PathBuf> {
        let directory = self.generation_dir(generation_id)?;
        // symlink_metadata 保留符号链接和 Windows 目录联接的入口类型。
        if !std::fs::symlink_metadata(&directory)?.is_dir() {
            return Err(TriviumError::InvalidInput(
                "代际路径必须是实际目录 (Generation path must be a physical directory)".into(),
            ));
        }
        let canonical = directory.canonicalize()?;
        let root = self.root.canonicalize()?;
        if canonical.parent() != Some(root.as_path()) {
            return Err(TriviumError::InvalidInput(
                "代际目录必须位于库根目录下 (Generation directory must be a direct child of the store root)".into(),
            ));
        }
        Ok(canonical)
    }

    fn reader_lock_path(&self, directory: &Path) -> Result<PathBuf> {
        let name = directory
            .file_name()
            .and_then(|name| name.to_str())
            .ok_or_else(|| {
                TriviumError::InvalidInput(
                    "代际目录名称无效 (Invalid generation directory name)".into(),
                )
            })?;
        // 规范目录名让同一目录的不同拼写共享租约，也沿用常规目录名的租约键。
        let mut hasher = crc32fast::Hasher::new();
        hasher.update(self.root.canonicalize()?.to_string_lossy().as_bytes());
        hasher.update(&[0]);
        hasher.update(name.as_bytes());
        Ok(self
            .runtime_directory()?
            .join(format!("reader-{:08x}.lock", hasher.finalize())))
    }
}

fn validate_generation_database(path: &Path, generation_id: &str) -> Result<()> {
    if !path.symlink_metadata()?.file_type().is_file() {
        return Err(TriviumError::ImmutableArtifactInvalid {
            reason: "代际主文件须是普通文件 (Generation database must be a regular file)".into(),
        });
    }
    let path = path.to_str().ok_or_else(|| {
        TriviumError::InvalidInput(
            "代际数据库路径须为 UTF-8 (Generation database path must be UTF-8)".into(),
        )
    })?;
    let manifest = crate::storage::snapshot::read_generation_manifest(path, generation_id)?;
    let expected_count = manifest.node_count;
    let count = match manifest.dtype.as_str() {
        "f32" => DatabaseReader::<f32>::open_declared_generation(path, manifest.dim, manifest)?
            .node_count(),
        "half::binary16::f16" => {
            DatabaseReader::<half::f16>::open_declared_generation(path, manifest.dim, manifest)?
                .node_count()
        }
        "u64" => DatabaseReader::<u64>::open_declared_generation(path, manifest.dim, manifest)?
            .node_count(),
        dtype => Err(TriviumError::ImmutableArtifactInvalid {
            reason: format!("代际类型不受支持 (Unsupported generation dtype): {dtype}"),
        }),
    }?;
    if count != expected_count {
        return Err(TriviumError::ImmutableArtifactInvalid {
            reason: format!(
                "代际节点数与清单不匹配 (Generation node count does not match manifest): {count} != {}",
                expected_count
            ),
        });
    }
    Ok(())
}

fn validate_reclaim_target(directory: &Path) -> Result<ReclaimRecord> {
    let invalid = || {
        TriviumError::ImmutableArtifactInvalid {
        reason: "回收目标须只包含一个代际的数据库制品 (Reclamation target must contain artifacts for exactly one generation database)".into(),
    }
    };
    let generation_id = directory
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or_else(invalid)?;
    let mut names = Vec::new();
    for entry in std::fs::read_dir(directory)? {
        let entry = entry?;
        if !entry.file_type()?.is_file() {
            return Err(invalid());
        }
        let name = entry.file_name().into_string().map_err(|_| invalid())?;
        names.push(name);
    }
    names.sort_unstable();
    // 主文件也可以以清单后缀结尾；只有主文件与对应清单成对出现才是候选。
    let mut main_file = None;
    for name in &names {
        let Some((prefix, suffix)) =
            name.split_at_checked(name.len().saturating_sub(".manifest.json".len()))
        else {
            continue;
        };
        if prefix.is_empty() || !super::artifacts::names_equal(suffix, ".manifest.json") {
            continue;
        }
        validate_component(prefix, "database_file").map_err(|_| invalid())?;
        let candidate = directory.join(prefix);
        if !candidate.try_exists()? {
            continue;
        }
        let physical = candidate.canonicalize()?;
        let file = physical
            .file_name()
            .and_then(|name| name.to_str())
            .ok_or_else(invalid)?;
        if !names.iter().any(|name| name == file) || main_file.replace(file.to_owned()).is_some() {
            return Err(invalid());
        }
    }
    let database_file = main_file.ok_or_else(invalid)?;
    validate_component(&database_file, "database_file")?;
    let database_path = directory.join(&database_file);
    let suffixes =
        super::snapshot::generation_suffixes(database_path.to_str().ok_or_else(invalid)?);
    // 让文件系统解析每个已知制品名称，按实际目录项验证，兼容区分大小写的卷。
    let mut allowed = std::collections::BTreeSet::new();
    for suffix in suffixes
        .iter()
        .map(String::as_str)
        .chain([".manifest.json", ".lock", ".wal"])
    {
        let path = directory.join(format!("{database_file}{suffix}"));
        if path.try_exists()? {
            let physical = path.canonicalize()?;
            allowed.insert(physical.file_name().ok_or_else(invalid)?.to_owned());
        }
    }
    if names
        .iter()
        .any(|name| !allowed.contains(std::ffi::OsStr::new(name)))
    {
        return Err(invalid());
    }
    validate_generation_database(&database_path, generation_id)?;
    Ok(ReclaimRecord {
        generation: generation_id.to_owned(),
        database_file,
        files: names,
    })
}

pub struct GenerationReader<T: VectorType> {
    reader: DatabaseReader<T>,
    current: CurrentGeneration,
    _lease: std::fs::File,
    _manifest_lease: std::fs::File,
}

impl<T: VectorType> GenerationReader<T> {
    pub fn generation_id(&self) -> &str {
        &self.current.generation_id
    }

    pub fn database_file(&self) -> &str {
        &self.current.database_file
    }
}

impl<T: VectorType> Deref for GenerationReader<T> {
    type Target = DatabaseReader<T>;

    fn deref(&self) -> &Self::Target {
        &self.reader
    }
}

fn validate_component(value: &str, field: &str) -> Result<()> {
    let path = Path::new(value);
    let mut components = path.components();
    let valid = !value.is_empty()
        && !value.contains(['/', '\\'])
        && components
            .next()
            .is_some_and(|component| matches!(component, Component::Normal(_)))
        && components.next().is_none()
        && value != "."
        && value != "..";
    if !valid {
        return Err(TriviumError::InvalidInput(format!(
            "{field} 必须是不含路径分隔符的单一安全名称"
        )));
    }
    Ok(())
}

fn validate_new_database_name(value: &str) -> Result<()> {
    validate_component(value, "database_file")?;
    #[cfg(windows)]
    if value.ends_with(['.', ' ']) {
        return Err(TriviumError::InvalidInput(
            "数据库文件名不得以点或空格结尾 (Database filenames cannot end in a dot or space)"
                .into(),
        )
        .at_field("database_file"));
    }
    Ok(())
}

fn validate_generation_name(value: &str) -> Result<()> {
    validate_component(value, "generation_id")?;
    super::snapshot::validate_generation_id(value).map_err(|err| err.at_field("generation_id"))?;
    #[cfg(windows)]
    if value.ends_with(['.', ' ']) {
        return Err(TriviumError::InvalidInput(
            "代际名不得以点或空格结尾 (Generation names cannot end in a dot or space)".into(),
        )
        .at_field("generation_id"));
    }
    if super::artifacts::names_equal(value, "current.json")
        || value.to_ascii_lowercase().starts_with(RECLAIM_PREFIX)
    {
        return Err(TriviumError::InvalidInput(
            "代际名称占用管理路径 (Generation name conflicts with a management path)".into(),
        )
        .at_field("generation_id"));
    }
    Ok(())
}

#[cfg(test)]
mod lease_errors {
    use super::*;
    #[test]
    fn 租约竞争与底层权限错误分别报告() {
        assert!(
            matches!(lease_error("g",fs2::lock_contended_error()),TriviumError::GenerationBusy{generation_id} if generation_id=="g")
        );
        assert!(
            matches!(lease_error("g",std::io::Error::from(std::io::ErrorKind::PermissionDenied)),TriviumError::Io(e) if e.kind()==std::io::ErrorKind::PermissionDenied)
        );
    }
}
