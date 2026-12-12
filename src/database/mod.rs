//! 数据库核心模块
//!
//! 按职责划分为以下模块：
//! - `config.rs`: 配置类型（StorageMode, Config, SearchConfig）
//! - `sdk::facade`: Reader / Writer 公共门面（保留原导入路径）
//! - `lifecycle.rs`: 可观测关闭、排空与超时等待
//! - `pipeline.rs`: 混合检索管线（L0-L9 + 6 个 Hook 调用点）
//! - `transaction.rs`: 轻量级事务（Dry-Run + WAL-first 语义）+ WAL 回放
//! - `mod.rs`（本文件）: Database 结构体 + CRUD + 生命周期管理

pub mod config;
pub mod console;
mod document_ingestion;
pub(crate) mod document_query;
mod documents;
pub(crate) mod editing;
mod named_graphs;
mod pelorus;
pub(crate) mod quiver_runtime;
pub use crate::sdk::facade;
/// 离线工具使用的内核检查边界；应用侧 SDK 支持范围见正式接口清单。
#[doc(hidden)]
pub mod inspection;
mod lifecycle;
mod migration;
pub use lifecycle::{InstanceMemoryStats, InstanceStats, ShutdownPhase, ShutdownStatus};
pub(crate) mod pipeline;
pub mod transaction;

// 从子模块重导出公开类型，保持对外 API 不变
pub use config::{
    AccessMode, BatchSearchConfig, Config, EdgeDirection, MissingIndexPolicy, RowOverflowPolicy,
    SearchConfig, StorageMode,
};
pub use facade::{DatabaseReader, DatabaseWriter};
pub use transaction::{Transaction, TxBuilder};

use crate::VectorType;
use crate::error::{Result, TriviumError, WriteErrorInfo, WriteOutcome, WritePhase};
use crate::hook::{HookContext, NoopHook, SearchHook};

use crate::node::{NodeId, SearchHit};
use crate::storage::compaction::CompactionThread;
use crate::storage::file_format;
use crate::storage::memtable::MemTable;
use crate::storage::wal::{SyncMode, Wal, WalEntry, WalStats};
use fs2::FileExt;
use rayon::prelude::*;

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, RwLock, RwLockReadGuard, RwLockWriteGuard};
use std::time::Duration;

type HookSlot = Arc<RwLock<Arc<dyn SearchHook>>>;

fn clear_hook_slot(slot: &HookSlot) {
    let previous = {
        let mut hook = write_or_recover(slot);
        std::mem::replace(&mut *hook, Arc::new(NoopHook))
    };
    // 用户 Hook 的析构可重入诊断接口，析构时不持有 Hook 槽锁。
    drop(previous);
}

/// 持久化完成后的 Hook 清理失败不能跳过文件租约释放，也不能再次执行检查点。
fn clear_hook_for_close(slot: &HookSlot) -> Result<()> {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| clear_hook_slot(slot)))
        .map_err(|_| TriviumError::ShutdownFailed {
            reason: "数据已持久化并关闭，但 Hook 析构发生异常 (Data persisted and closed, but hook destruction panicked)".into(),
        })
}

/// 安全获取 Mutex 锁：如果锁中毒（某个线程 panic 持有锁），
/// 则恢复内部数据继续运行，而不是 panic 整个进程。
pub(crate) fn lock_or_recover<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|poisoned| {
        tracing::warn!("互斥锁中毒，正在恢复 (Mutex was poisoned, recovering...)");
        poisoned.into_inner()
    })
}

pub(crate) fn read_or_recover<T>(lock: &RwLock<T>) -> RwLockReadGuard<'_, T> {
    lock.read().unwrap_or_else(|poisoned| {
        tracing::warn!("读写锁中毒，正在恢复只读访问 (RwLock was poisoned, recovering read...)");
        poisoned.into_inner()
    })
}

pub(crate) fn write_or_recover<T>(lock: &RwLock<T>) -> RwLockWriteGuard<'_, T> {
    lock.write().unwrap_or_else(|poisoned| {
        tracing::warn!("读写锁中毒，正在恢复写访问 (RwLock was poisoned, recovering write...)");
        poisoned.into_inner()
    })
}

fn push_property_match<T: VectorType>(
    mt: &MemTable<T>,
    workspace: &mut crate::resources::RequestWorkspace,
    result: &mut Vec<NodeId>,
    id: NodeId,
    max_results: usize,
) -> Result<()> {
    if result.len() == max_results {
        return Err(TriviumError::QueryRowBudgetExceeded {
            budget: max_results,
        });
    }
    if result.len() == result.capacity() {
        let growth = result.capacity().max(4).min(max_results - result.len());
        let next = workspace
            .bytes()
            .saturating_add(growth.saturating_mul(size_of::<NodeId>()));
        // 扩容复制期间旧缓冲和新缓冲可能同时存活。
        let old_bytes = result.capacity().saturating_mul(size_of::<NodeId>());
        mt.resize_instance_workspace(workspace, next.saturating_add(old_bytes))?;
        result
            .try_reserve_exact(growth)
            .map_err(|e| TriviumError::CapacityAllocationFailed {
                reason: e.to_string(),
            })?;
        mt.resize_instance_workspace(workspace, next)?;
    }
    result.push(id);
    Ok(())
}

fn verified_property_matches<T: VectorType>(
    mt: &MemTable<T>,
    candidates: impl IntoIterator<Item = NodeId>,
    max_results: usize,
    matches: impl Fn(&serde_json::Value) -> bool,
) -> Result<Vec<NodeId>> {
    let mut ids = Vec::new();
    let mut workspace = mt.reserve_instance_workspace(0)?;
    for id in candidates {
        crate::request::check_current()?;
        if mt.payload_matches(id, &matches)? {
            push_property_match(mt, &mut workspace, &mut ids, id, max_results)?;
        }
    }
    ids.sort_unstable();
    Ok(ids)
}

fn edge_clone_bytes(edges: &[crate::node::Edge]) -> usize {
    edges
        .iter()
        .fold(std::mem::size_of_val(edges), |total, edge| {
            total.saturating_add(edge.clone_heap_bytes())
        })
}

fn normalized_database_path(path: &str) -> Result<PathBuf> {
    let requested = Path::new(path);
    if requested.try_exists()? {
        #[cfg(feature = "test-hooks")]
        crate::test_hooks::hit_for_path(
            crate::test_hooks::ConcurrencyPoint::BeforeDatabasePathMetadata,
            path,
        );
        let metadata = requested.metadata().map_err(TriviumError::Io)?;
        reject_hard_link_alias(path, &metadata)?;
        let normalized = requested.canonicalize()?;
        #[cfg(feature = "test-hooks")]
        crate::test_hooks::hit_for_path(
            crate::test_hooks::ConcurrencyPoint::BeforeDatabasePathIdentity,
            path,
        );
        // Windows 发布期间句柄可能已指向 NTFS 已删除文件，不能据此派生协调文件路径。
        if !same_file::is_same_file(requested, &normalized)? {
            return Err(std::io::Error::new(
                std::io::ErrorKind::NotFound,
                "数据库路径在解析期间变化 (Database path changed while resolving)",
            )
            .into());
        }
        return Ok(normalized);
    }
    normalized_database_parent_path(path)
}

fn cas_value_matches(actual: &serde_json::Value, expected: &serde_json::Value) -> bool {
    use serde_json::Value;
    match (actual, expected) {
        // JS 读出的 number 不携带 JSON 整数与浮点的编码区别。
        (Value::Number(actual), Value::Number(expected)) => {
            crate::filter::numeric_ordering(actual, expected).is_eq()
        }
        (Value::Array(actual), Value::Array(expected)) => {
            actual.len() == expected.len()
                && actual
                    .iter()
                    .zip(expected)
                    .all(|(a, b)| cas_value_matches(a, b))
        }
        (Value::Object(actual), Value::Object(expected)) => {
            actual.len() == expected.len()
                && actual.iter().all(|(key, value)| {
                    expected
                        .get(key)
                        .is_some_and(|expected| cas_value_matches(value, expected))
                })
        }
        _ => actual == expected,
    }
}

fn normalized_database_parent_path(path: &str) -> Result<PathBuf> {
    let requested = Path::new(path);
    let file_name = requested.file_name().ok_or_else(|| {
        TriviumError::InvalidInput(format!(
            "数据库路径缺少文件名 (Database path has no file name): {path}"
        ))
    })?;
    let parent = requested
        .parent()
        .filter(|value| !value.as_os_str().is_empty());
    let parent = match parent {
        Some(parent) => parent.canonicalize().map_err(TriviumError::Io)?,
        None => std::env::current_dir().map_err(TriviumError::Io)?,
    };
    Ok(parent.join(file_name))
}

/// 主文件发布可与锁外路径预检交错；只有实际租约冲突才转换为数据库锁错误。
fn resolve_database_path(
    path: &str,
    mode: AccessMode,
    reserved_lock: Option<std::fs::File>,
) -> Result<(PathBuf, Option<std::fs::File>)> {
    let original = match normalized_database_path(path) {
        Ok(normalized) => return Ok((normalized, reserved_lock)),
        Err(error) => error,
    };
    #[cfg(feature = "test-hooks")]
    crate::test_hooks::hit_for_path(
        crate::test_hooks::ConcurrencyPoint::DatabasePathResolutionFailed,
        path,
    );
    if !matches!(original, TriviumError::Io(_))
        || mode == AccessMode::Immutable
        || reserved_lock.is_some()
    {
        return Err(original);
    }

    let Ok(candidate) = normalized_database_parent_path(path) else {
        return Err(original);
    };
    let mut lock_path = candidate.into_os_string();
    lock_path.push(".lock");
    // 仅打开已有协调文件，不在失败路径上创建文件或改变只读访问的物理事实。
    let Ok(lock) = std::fs::OpenOptions::new()
        .read(true)
        .write(mode == AccessMode::ReadWrite)
        .open(&lock_path)
    else {
        return Err(original);
    };
    let locked = match mode {
        AccessMode::ReadWrite => FileExt::try_lock_exclusive(&lock),
        AccessMode::ReadOnly => FileExt::try_lock_shared(&lock),
        AccessMode::Immutable => return Err(original),
    };
    if let Err(error) = locked {
        return Err(if crate::storage::fs::lock_contended(&error) {
            crate::storage::fs::database_lock_error(error, path)
        } else {
            original
        });
    }

    // 发布方可能已在预检失败后完成关闭；取得租约后重新解析，并把该租约移交打开过程。
    // 主文件仍缺失时保留原错误，禁止把预检失败改成创建新库或恢复其他文件组。
    if Path::new(path).metadata().is_err() {
        return Err(original);
    }
    let normalized = normalized_database_path(path)?;
    let mut normalized_lock = normalized.as_os_str().to_owned();
    normalized_lock.push(".lock");
    // 符号链接可能指向其他数据库；未经同一协调文件身份验证，不得复用猜测路径的租约。
    if !same_file::is_same_file(&lock_path, &normalized_lock).unwrap_or(false) {
        return Err(original);
    }
    Ok((normalized, Some(lock)))
}

fn lock_database(file: &std::fs::File, mode: AccessMode, path: &str) -> Result<()> {
    let result = match mode {
        AccessMode::ReadWrite => FileExt::try_lock_exclusive(file),
        AccessMode::ReadOnly => FileExt::try_lock_shared(file),
        AccessMode::Immutable => return Ok(()),
    };
    result.map_err(|error| crate::storage::fs::database_lock_error(error, path))
}

fn existing_database_lock(path: &str, mode: AccessMode) -> Result<Option<std::fs::File>> {
    if mode == AccessMode::Immutable {
        return Ok(None);
    }
    let file = match std::fs::OpenOptions::new()
        .read(true)
        .write(mode == AccessMode::ReadWrite)
        .open(format!("{path}.lock"))
    {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    lock_database(&file, mode, path)?;
    Ok(Some(file))
}

#[cfg(unix)]
fn reject_hard_link_alias(path: &str, metadata: &std::fs::Metadata) -> Result<()> {
    use std::os::unix::fs::MetadataExt;

    if metadata.nlink() > 1 {
        return Err(TriviumError::InvalidInput(format!(
            "数据库主文件不能是硬链接 (Database file must not have hard links): {path}"
        )));
    }
    Ok(())
}

#[cfg(windows)]
fn reject_hard_link_alias(path: &str, _metadata: &std::fs::Metadata) -> Result<()> {
    use std::os::windows::io::AsRawHandle;
    use windows_sys::Win32::Storage::FileSystem::{
        BY_HANDLE_FILE_INFORMATION, GetFileInformationByHandle,
    };

    let file = std::fs::File::open(path)?;
    let mut information = BY_HANDLE_FILE_INFORMATION::default();
    // SAFETY：file 持有有效文件句柄直至调用结束；information 是大小、对齐均符合
    // Windows ABI 的独占可写结构体。同步调用不保存指针、不转移句柄所有权。
    if unsafe { GetFileInformationByHandle(file.as_raw_handle(), &mut information) } == 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    if information.nNumberOfLinks > 1 {
        return Err(TriviumError::InvalidInput(format!(
            "数据库主文件不能是硬链接 (Database file must not have hard links): {path}"
        )));
    }
    Ok(())
}

#[cfg(not(any(unix, windows)))]
fn reject_hard_link_alias(_path: &str, _metadata: &std::fs::Metadata) -> Result<()> {
    Ok(())
}

thread_local! {
    static HOOK_INSTANCES: std::cell::RefCell<Vec<usize>> = const { std::cell::RefCell::new(Vec::new()) };
}

pub(crate) struct HookReadScope;

impl HookReadScope {
    pub(crate) fn enter<T: VectorType>(memtable: &Arc<RwLock<MemTable<T>>>) -> Result<Self> {
        HOOK_INSTANCES.with(|instances| {
            let mut instances = instances.borrow_mut();
            instances
                .try_reserve(1)
                .map_err(|error| TriviumError::CapacityAllocationFailed {
                    reason: format!("Hook 作用域分配失败 (Hook scope allocation failed): {error}"),
                })?;
            instances.push(Arc::as_ptr(memtable) as usize);
            Ok(Self)
        })
    }
}

impl Drop for HookReadScope {
    fn drop(&mut self) {
        HOOK_INSTANCES.with(|instances| {
            instances.borrow_mut().pop();
        });
    }
}

pub(crate) fn reject_hook_reentrant_access<T: VectorType>(
    memtable: &Arc<RwLock<MemTable<T>>>,
) -> Result<()> {
    if HOOK_INSTANCES.with(|instances| {
        instances
            .borrow()
            .contains(&(Arc::as_ptr(memtable) as usize))
    }) {
        return Err(TriviumError::ReentrantAccess {
            operation: "hook_callback",
        });
    }
    Ok(())
}

// 锁顺序不变量：
// 1. 有状态查询：stateful_search → MemTable read；
// 2. 持久化写入：MemTable write → WAL Mutex；
// 3. QuIVer 构建注册表不得在持有 MemTable guard 时等待 Condvar。
// 禁止反向获取，避免 stateful/MemTable/WAL 之间形成 ABBA 死锁。

pub(crate) type QuiverBuilds = Arc<(
    Mutex<std::collections::HashMap<u64, Arc<QuiverFlight>>>,
    Condvar,
)>;

pub(crate) struct QuiverFlight {
    config: crate::index::quiver::QuIVerConfig,
    published: AtomicBool,
}

pub(crate) struct QuiverBuildGuard {
    flight: Arc<QuiverFlight>,
    generation: u64,
    state: QuiverBuilds,
}

impl Drop for QuiverBuildGuard {
    fn drop(&mut self) {
        let (building, changed) = &*self.state;
        lock_or_recover(building).remove(&self.generation);
        changed.notify_all();
    }
}

pub(crate) fn try_start_quiver_build(
    state: &QuiverBuilds,
    generation: u64,
    config: &crate::index::quiver::QuIVerConfig,
) -> std::result::Result<QuiverBuildGuard, Arc<QuiverFlight>> {
    let mut building = lock_or_recover(&state.0);
    if let Some(flight) = building.get(&generation) {
        return Err(Arc::clone(flight));
    }
    let flight = Arc::new(QuiverFlight {
        config: *config,
        published: AtomicBool::new(false),
    });
    building.insert(generation, Arc::clone(&flight));
    Ok(QuiverBuildGuard {
        flight,
        generation,
        state: Arc::clone(state),
    })
}

/// 已完成资格检查和快照捕获、可在线程间移动的 QuIVer 后台构建任务。
pub struct PreparedQuiverBuild<T: VectorType> {
    snapshot: crate::storage::memtable::QuiverBuildSnapshot,
    config: crate::index::quiver::QuIVerConfig,
    memtable: Arc<RwLock<MemTable<T>>>,
    wal: Arc<Mutex<Wal>>,
    _workspace: crate::resources::RequestWorkspace,
    build_guard: QuiverBuildGuard,
    _operation_guard: OperationGuard,
    resource_runtime: crate::resources::ResourceRuntime,
    /// 必须晚于存储、操作与工作区析构，防止原 Database 丢弃后提前释放文件锁。
    _file_lock: Arc<Mutex<Option<std::fs::File>>>,
}

impl<T: VectorType> PreparedQuiverBuild<T> {
    /// 在不持有调用方 Database guard 的情况下构建，并仅在向量代际未变化时发布。
    pub fn execute(self) -> Result<bool> {
        WriteErrorInfo::capture(|write| {
            reject_hook_reentrant_access(&self.memtable)?;
            {
                let mt = read_or_recover(&self.memtable);
                mt.ensure_readable()?;
                lock_or_recover(&self.wal).ensure_writable()?;
            }
            write.phase = WritePhase::Validation;
            let source_generation = self.snapshot.generation;
            let pool = self
                .resource_runtime
                .pool(self.resource_runtime.parallelism())?;
            let control = crate::request::control().unwrap_or_default();
            let index = pool
                .install_task(Some(self._operation_guard.resource_task.id()), || {
                    MemTable::<T>::build_quiver_snapshot(self.snapshot, &self.config, &control)
                })?;
            #[cfg(feature = "test-hooks")]
            crate::test_hooks::hit(crate::test_hooks::ConcurrencyPoint::BeforeQuiverPublish);
            let mut mt = write_or_recover(&self.memtable);
            mt.ensure_readable()?;
            let wal = lock_or_recover(&self.wal);
            wal.ensure_writable()?;
            control.check()?;
            let published = mt.publish_quiver_if_current(source_generation, index);
            self.build_guard
                .flight
                .published
                .store(published, Ordering::Release);
            Ok(published)
        })
    }
}

/// 可脱离 `Database` 借用执行资格检查、快照和后台构建的轻量句柄。
#[derive(Clone)]
pub struct QuiverBuildHandle<T: VectorType> {
    memtable: Arc<RwLock<MemTable<T>>>,
    wal: Arc<Mutex<Wal>>,
    resource_runtime: crate::resources::ResourceRuntime,
    quiver_builds: QuiverBuilds,
    lifecycle: Arc<(Mutex<LifecycleState>, Condvar)>,
    access_mode: AccessMode,
    /// 与真实存储共同持有租约；显式关闭通过共享槽统一释放。
    _file_lock: Arc<Mutex<Option<std::fs::File>>>,
}

impl<T: VectorType> QuiverBuildHandle<T> {
    /// 若当前配置和数据状态满足自动构建条件，捕获后台 QuIVer 构建任务。
    pub fn prepare_auto_build(&self) -> Result<Option<PreparedQuiverBuild<T>>> {
        WriteErrorInfo::capture(|write| {
            reject_hook_reentrant_access(&self.memtable)?;
            if self.access_mode != AccessMode::ReadWrite {
                return Err(TriviumError::ReadOnlyViolation {
                    operation: "prepare_auto_quiver_build",
                });
            }
            let operation_guard = {
                let mut state = lock_or_recover(&self.lifecycle.0);
                if state.recovery_required.load(Ordering::Acquire) {
                    return Err(TriviumError::WalClosed);
                }
                if state.lifecycle != DatabaseLifecycle::Open {
                    return Err(TriviumError::DatabaseClosed);
                }
                let mut resource_task = self.resource_runtime.enter_task()?;
                resource_task.detach();
                state.active_operations = state
                    .active_operations
                    .checked_add(1)
                    .ok_or_else(|| TriviumError::InvalidInput("数据库活动操作计数溢出".into()))?;
                OperationGuard {
                    resource_task,
                    lifecycle: Arc::clone(&self.lifecycle),
                }
            };
            let config = crate::index::quiver::QuIVerConfig::default();
            let (snapshot, workspace, build_guard) = {
                let mt = read_or_recover(&self.memtable);
                mt.ensure_readable()?;
                lock_or_recover(&self.wal).ensure_writable()?;
                write.phase = WritePhase::Validation;
                if !mt.auto_quiver_build_needed() {
                    return Ok(None);
                }
                let Ok(build_guard) =
                    try_start_quiver_build(&self.quiver_builds, mt.vector_generation(), &config)
                else {
                    return Ok(None);
                };
                let workspace =
                    mt.reserve_instance_workspace(mt.quiver_build_peak_bytes(&config))?;
                (mt.quiver_build_snapshot()?, workspace, build_guard)
            };
            let Some(snapshot) = snapshot else {
                return Ok(None);
            };
            Ok(Some(PreparedQuiverBuild {
                snapshot,
                config,
                memtable: Arc::clone(&self.memtable),
                wal: Arc::clone(&self.wal),
                build_guard,
                _operation_guard: operation_guard,
                _workspace: workspace,
                resource_runtime: self.resource_runtime.clone(),
                _file_lock: self._file_lock.clone(),
            }))
        })
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum DatabaseLifecycle {
    Open,
    Closing,
    Closed,
}

struct LifecycleState {
    recovery_required: Arc<AtomicBool>,
    lifecycle: DatabaseLifecycle,
    active_operations: usize,
    group_commit_owner: Option<std::thread::ThreadId>,
    shutdown_phase: ShutdownPhase,
    shutdown_error: Option<TriviumError>,
    shutdown_last_error: Option<String>,
    shutdown_last_failure: Option<crate::resources::ResourceFailure>,
    shutdown_job: Option<crate::storage::compaction::ScheduledMaintenance>,
}

struct OperationGuard {
    resource_task: crate::resources::TaskLease,
    lifecycle: Arc<(Mutex<LifecycleState>, Condvar)>,
}

/// 闭包异常展开时也结束同步组，避免后续普通写入沿用延期同步状态。
struct GroupCommitGuard {
    wal: Arc<Mutex<Wal>>,
    lifecycle: Arc<(Mutex<LifecycleState>, Condvar)>,
    active: bool,
}

impl GroupCommitGuard {
    fn finish(&mut self) -> Result<bool> {
        let mut wal = lock_or_recover(&self.wal);
        let result = wal.finish_group_commit();
        self.active = false;
        if result.is_err() {
            wal.release_writer();
        }
        lock_or_recover(&self.lifecycle.0).group_commit_owner = None;
        result
    }
}

impl Drop for GroupCommitGuard {
    fn drop(&mut self) {
        if self.active
            && let Err(error) = self.finish()
        {
            tracing::error!(%error, "分组提交异常展开期间同步失败，已关闭 WAL 写入能力");
        }
    }
}

impl OperationGuard {
    fn check_recovery(&self) -> Result<()> {
        if lock_or_recover(&self.lifecycle.0)
            .recovery_required
            .load(Ordering::Acquire)
        {
            Err(TriviumError::WalClosed)
        } else {
            Ok(())
        }
    }
}

impl Drop for OperationGuard {
    fn drop(&mut self) {
        let mut state = lock_or_recover(&self.lifecycle.0);
        state.active_operations = state.active_operations.saturating_sub(1);
        if state.active_operations == 0 {
            self.lifecycle.1.notify_all();
        }
    }
}

/// 持久化与索引状态的公共诊断快照。
#[derive(Debug, Clone, serde::Serialize)]
pub struct StorageInfo {
    pub package_version: &'static str,
    pub database_format_current: u16,
    pub database_format_minimum: u16,
    pub wal_format: u16,
    pub property_index_format: u16,
    pub graph_index_format: u16,
    pub quiver_format: u32,
    pub text_index_format: u32,
    pub manifest_format: u16,
    pub dim: usize,
    pub node_count: usize,
    pub storage_mode: &'static str,
    pub access_mode: &'static str,
    pub estimated_memory_bytes: usize,
    pub sidecars: std::collections::BTreeMap<String, bool>,
}

/// 数据库核心入口实例
pub struct Database<T: VectorType> {
    pub(crate) db_path: String,
    pub(crate) memtable: Arc<RwLock<MemTable<T>>>,
    published_bytes: Arc<crate::observability::PublishedWriteBytes>,
    pub(crate) wal: Arc<Mutex<Wal>>,
    pub(crate) compaction: Option<CompactionThread>,
    /// 文件锁：防止多进程同时打开同一个数据库
    /// Option 化以便 close() 时显式 take 释放（否则锁要等对象 Drop，JS GC 时机不可控）
    _lock_file: Arc<Mutex<Option<std::fs::File>>>,
    /// 内存上限（字节），0 = 无限制
    memory_limit: usize,
    resource_runtime: crate::resources::ResourceRuntime,
    /// TQL 默认行上限与溢出策略。
    tql_limits: crate::query::tql_executor::TqlLimits,
    /// 存储模式
    pub(crate) storage_mode: StorageMode,
    /// 检索管线共享 Hook 槽，默认使用空实现 NoopHook
    hook: HookSlot,
    /// 有状态 fatigue 查询保持数据库级顺序语义。
    stateful_search: Arc<Mutex<()>>,
    /// 正在锁外构建的 QuIVer 向量代际，避免重复构建。
    quiver_builds: QuiverBuilds,
    /// 生命周期和已进入操作计数；Closing 阻止新操作并等待现有操作退出。
    lifecycle: Arc<(Mutex<LifecycleState>, Condvar)>,
    access_mode: AccessMode,
    missing_index_policy: MissingIndexPolicy,
}

pub(crate) struct SearchHandle<T: VectorType> {
    memtable: Arc<RwLock<MemTable<T>>>,
    wal: Arc<Mutex<Wal>>,
    db_path: String,
    storage_mode: StorageMode,
    access_mode: AccessMode,
    resource_runtime: crate::resources::ResourceRuntime,
    hook: HookSlot,
    quiver_builds: QuiverBuilds,
    lifecycle: Arc<(Mutex<LifecycleState>, Condvar)>,
    /// 最后释放租约，覆盖排队任务和已进入的查询。
    _file_lock: Arc<Mutex<Option<std::fs::File>>>,
}

impl<T: VectorType> Clone for SearchHandle<T> {
    fn clone(&self) -> Self {
        Self {
            memtable: Arc::clone(&self.memtable),
            wal: Arc::clone(&self.wal),
            db_path: self.db_path.clone(),
            storage_mode: self.storage_mode,
            access_mode: self.access_mode,
            resource_runtime: self.resource_runtime.clone(),
            hook: Arc::clone(&self.hook),
            quiver_builds: Arc::clone(&self.quiver_builds),
            lifecycle: Arc::clone(&self.lifecycle),
            _file_lock: Arc::clone(&self._file_lock),
        }
    }
}

impl<T: VectorType> SearchHandle<T> {
    fn hook(&self) -> Arc<dyn SearchHook> {
        read_or_recover(&self.hook).clone()
    }

    fn enter_operation(&self) -> Result<OperationGuard> {
        crate::request::check_current()?;
        reject_hook_reentrant_access(&self.memtable)?;
        let mut state = lock_or_recover(&self.lifecycle.0);
        if state.recovery_required.load(Ordering::Acquire) {
            return Err(TriviumError::WalClosed);
        }
        if state.lifecycle != DatabaseLifecycle::Open {
            return Err(TriviumError::DatabaseClosed);
        }
        let resource_task = self.resource_runtime.enter_task()?;
        state.active_operations = state
            .active_operations
            .checked_add(1)
            .ok_or_else(|| TriviumError::InvalidInput("数据库活动操作计数溢出".into()))?;
        drop(state);
        Ok(OperationGuard {
            resource_task,
            lifecycle: Arc::clone(&self.lifecycle),
        })
    }

    #[cfg(test)]
    pub(crate) fn search_batch(
        &self,
        query_vectors: &[Vec<T>],
        search_config: &SearchConfig,
        batch_config: &BatchSearchConfig,
    ) -> Result<Vec<Vec<SearchHit>>> {
        self.search_batch_with_workspace(query_vectors, search_config, batch_config)
            .map(|(hits, _)| hits)
    }

    pub(crate) fn search_batch_with_workspace(
        &self,
        query_vectors: &[Vec<T>],
        search_config: &SearchConfig,
        batch_config: &BatchSearchConfig,
    ) -> Result<(Vec<Vec<SearchHit>>, crate::resources::RequestWorkspace)> {
        self.search_batch_projected(query_vectors, search_config, batch_config, true, |hits| {
            hits
        })
    }

    pub(crate) fn search_ids_batch_with_workspace(
        &self,
        query_vectors: &[Vec<T>],
        search_config: &SearchConfig,
        batch_config: &BatchSearchConfig,
    ) -> Result<(Vec<Vec<NodeId>>, crate::resources::RequestWorkspace)> {
        self.search_batch_projected(query_vectors, search_config, batch_config, false, |hits| {
            hits.iter().map(|hit| hit.id).collect()
        })
    }

    fn search_batch_projected<R: Send>(
        &self,
        query_vectors: &[Vec<T>],
        search_config: &SearchConfig,
        batch_config: &BatchSearchConfig,
        include_payload: bool,
        project: impl Fn(Vec<SearchHit>) -> Vec<R> + Sync,
    ) -> Result<(Vec<Vec<R>>, crate::resources::RequestWorkspace)> {
        let _operation = self.enter_operation()?;
        if search_config.enable_refractory_fatigue {
            return Err(TriviumError::InvalidInput(
                "批量并行查询不支持 enable_refractory_fatigue".into(),
            ));
        }
        if batch_config.parallelism > 64 {
            return Err(TriviumError::InvalidInput(
                "批量查询 parallelism 不得超过 64".into(),
            ));
        }
        let (dim, memory_limit) = {
            let mt = read_or_recover(&self.memtable);
            (mt.dim(), mt.instance_memory_limit())
        };
        pipeline::validate_config::<T>(search_config, dim)?;
        for query in query_vectors {
            crate::vector::validate_query_vector(query, dim)?;
        }

        let response = read_or_recover(&self.memtable).reserve_request_workspace(
            memory_limit,
            query_vectors.len().saturating_mul(size_of::<Vec<R>>()),
        )?;
        if query_vectors.is_empty() {
            return Ok((Vec::new(), response));
        }
        let response = Mutex::new(response);
        let request = crate::request::current();
        let search_one = |query: &Vec<T>| -> Result<Vec<R>> {
            let _context = request
                .as_ref()
                .map(crate::request::RequestContext::enter)
                .transpose()?;
            crate::request::check_current()?;
            let hits = pipeline::execute_pipeline_with_limit(
                &self.memtable,
                &self.quiver_builds,
                memory_limit,
                || {
                    quiver_runtime::prepare_configured_rerank(
                        &self.memtable,
                        &self.wal,
                        &self.db_path,
                        self.storage_mode,
                        self.access_mode,
                        memory_limit,
                        false,
                    )
                },
                &self.hook(),
                None,
                Some(query),
                search_config,
                None,
                None,
                include_payload,
            )?;
            if let Some(ticket) = hits.result_workspace {
                lock_or_recover(&response).absorb(ticket);
            }
            Ok(project(hits.combined_hits))
        };
        let mut results = Vec::with_capacity(query_vectors.len());
        results.push(search_one(&query_vectors[0])?);
        if query_vectors.len() == 1 {
            _operation.check_recovery()?;
            return Ok((
                results,
                response
                    .into_inner()
                    .unwrap_or_else(|error| error.into_inner()),
            ));
        }

        let available = std::thread::available_parallelism()
            .map(std::num::NonZeroUsize::get)
            .unwrap_or(1);
        let parallelism = if batch_config.parallelism == 0 {
            available
        } else {
            batch_config.parallelism
        }
        .min(query_vectors.len() - 1)
        .max(1);
        let pool = self.resource_runtime.pool(parallelism)?;
        let batch_task = self.resource_runtime.current_task();
        let remaining_count = query_vectors.len() - 1;
        let chunk_size = remaining_count.div_ceil(parallelism);
        results.resize_with(query_vectors.len(), Vec::new);
        pool.install(|| {
            results[1..]
                .par_chunks_mut(chunk_size)
                .zip(query_vectors[1..].par_chunks(chunk_size))
                .try_for_each(|(slots, queries)| -> Result<()> {
                    let _binding = self.resource_runtime.bind_task(batch_task);
                    for (slot, query) in slots.iter_mut().zip(queries) {
                        *slot = search_one(query)?;
                    }
                    Ok(())
                })
        })?;
        _operation.check_recovery()?;
        Ok((
            results,
            response
                .into_inner()
                .unwrap_or_else(|error| error.into_inner()),
        ))
    }
}

impl<T: VectorType + serde::Serialize + serde::de::DeserializeOwned> Database<T> {
    /// SDK 在调用宿主闭包之前检查准入；具体操作仍由内核登记活动资源。
    pub(crate) fn check_request_admission(&self) -> Result<()> {
        reject_hook_reentrant_access(&self.memtable)?;
        let state = lock_or_recover(&self.lifecycle.0);
        if state.recovery_required.load(Ordering::Acquire) {
            return Err(TriviumError::WalClosed);
        }
        if state.lifecycle != DatabaseLifecycle::Open {
            return Err(TriviumError::DatabaseClosed);
        }
        Ok(())
    }

    /// 事务消费前核对生命周期、写权限和 WAL 写入能力。
    pub(crate) fn check_transaction_admission(&self) -> Result<()> {
        crate::request::check_current()?;
        self.check_request_admission()?;
        self.require_write_access("transaction commit")?;
        lock_or_recover(&self.wal).ensure_writable()
    }

    fn enter_operation(&self) -> Result<OperationGuard> {
        self.enter_operation_kind(false)
    }

    fn enter_maintenance_operation(&self) -> Result<OperationGuard> {
        self.enter_operation_kind(true)
    }

    fn enter_operation_kind(&self, maintenance: bool) -> Result<OperationGuard> {
        crate::request::check_current()?;
        reject_hook_reentrant_access(&self.memtable)?;
        let mut state = lock_or_recover(&self.lifecycle.0);
        if state.recovery_required.load(Ordering::Acquire) {
            return Err(TriviumError::WalClosed);
        }
        if state.lifecycle != DatabaseLifecycle::Open {
            return Err(TriviumError::DatabaseClosed);
        }
        let resource_task = if maintenance {
            self.resource_runtime.enter_maintenance_task()?
        } else {
            self.resource_runtime.enter_task()?
        };
        state.active_operations = state
            .active_operations
            .checked_add(1)
            .ok_or_else(|| TriviumError::InvalidInput("数据库活动操作计数溢出".into()))?;
        drop(state);
        Ok(OperationGuard {
            resource_task,
            lifecycle: Arc::clone(&self.lifecycle),
        })
    }

    // ════════════════════════════════════════════════════════
    //  打开 / 创建
    // ════════════════════════════════════════════════════════

    /// 打开或创建数据库（默认：Mmap 模式，SyncMode::Normal）
    pub fn open(path: &str, dim: usize) -> Result<Self> {
        let config = Config {
            dim,
            ..Default::default()
        };
        Self::open_with_config(path, config)
    }

    /// 打开或创建数据库（高级配置入口）
    pub fn open_with_config(path: &str, config: Config) -> Result<Self> {
        Self::open_with_runtime(
            path,
            config,
            crate::resources::ResourceRuntime::shared_default(),
        )
    }

    /// 打开已有数据库进行维护，保留正常的 WAL 恢复及独占租约。
    pub fn open_existing_with_config(path: &str, config: Config) -> Result<Self> {
        if let Err(error) = std::fs::metadata(path)
            && (error.kind() != std::io::ErrorKind::NotFound
                || !std::path::Path::new(&format!("{path}.publish")).try_exists()?)
        {
            return Err(error.into());
        }
        let runtime = crate::resources::ResourceRuntime::shared_default();
        let _task = runtime.enter_task()?;
        let reservation = runtime.reserve_database(config.memory_limit)?;
        Self::open_reserved_with_lock(
            path,
            config,
            runtime.clone(),
            reservation,
            None,
            None,
            false,
        )
    }

    /// 使用可由多个实例共享的资源运行时；内存配额在创建数据库制品前准入。
    pub fn open_with_runtime(
        path: &str,
        config: Config,
        runtime: crate::resources::ResourceRuntime,
    ) -> Result<Self> {
        let _task = runtime.enter_task()?;
        let reservation = runtime.reserve_database(config.memory_limit)?;
        Self::open_reserved(path, config, runtime.clone(), reservation)
    }

    fn open_reserved(
        path: &str,
        config: Config,
        runtime: crate::resources::ResourceRuntime,
        reservation: crate::resources::DatabaseReservation,
    ) -> Result<Self> {
        Self::open_reserved_with_lock(path, config, runtime, reservation, None, None, true)
    }

    fn open_reserved_with_lock(
        path: &str,
        config: Config,
        runtime: crate::resources::ResourceRuntime,
        reservation: crate::resources::DatabaseReservation,
        reserved_lock: Option<std::fs::File>,
        declared: Option<crate::storage::snapshot::GenerationManifest>,
        allow_create: bool,
    ) -> Result<Self> {
        let dim = config.dim;

        // ═══ 维度安全校验 ═══
        if dim == 0 {
            return Err(TriviumError::InvalidInput(
                "向量维度必须至少为 1 (Vector dimension must be at least 1)".into(),
            )
            .at_field("dim"));
        }
        // 上限 65536：单向量 65536×f32 = 256KB，已远超实际使用范围。
        // 超过此值会导致内存分配溢出或 32 位平台上的指针寻址越界。
        const MAX_DIM: usize = 65536;
        if dim > MAX_DIM {
            return Err(TriviumError::InvalidInput(format!(
                "向量维度 {dim} 超过上限 {MAX_DIM} (Vector dimension {dim} exceeds maximum {MAX_DIM})"
            )).at_field("dim"));
        }

        // ═══ 自动递归创建上层目录 ═══
        if config.access_mode == AccessMode::ReadWrite
            && let Some(parent_dir) = std::path::Path::new(path).parent()
            && !parent_dir.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent_dir)?;
        }

        let (normalized_path, reserved_lock) =
            resolve_database_path(path, config.access_mode, reserved_lock)?;
        let path = normalized_path.to_str().ok_or_else(|| {
            TriviumError::InvalidInput(
                "数据库规范路径不是有效 UTF-8 (Canonical database path is not valid UTF-8)".into(),
            )
        })?;

        // ═══ 文件锁：防止多进程并发写同一个数据库 ═══
        let lock_path = format!("{}.lock", path);
        let mut lock_file = match reserved_lock {
            Some(lock) => Some(lock),
            None => existing_database_lock(path, config.access_mode)?,
        };
        if config.access_mode != AccessMode::ReadWrite && !std::path::Path::new(path).exists() {
            return Err(TriviumError::InvalidInput(format!(
                "只读模式要求数据库文件已存在: {path}"
            )));
        }
        if lock_file.is_none() && config.access_mode != AccessMode::Immutable {
            // 缺少协调文件时先检查格式，历史来源的拒绝路径保持物理零写。
            if let Err(error) = crate::storage::format::admit(path) {
                // 其他 Writer 可能刚建立租约；取得该租约后由下方重新核对格式。
                lock_file = existing_database_lock(path, config.access_mode)?;
                if lock_file.is_none() {
                    return Err(error);
                }
            }
            if lock_file.is_none() {
                let lock = std::fs::OpenOptions::new()
                    .create(config.access_mode == AccessMode::ReadWrite)
                    .read(true)
                    .write(config.access_mode == AccessMode::ReadWrite)
                    .open(&lock_path)?;
                lock_database(&lock, config.access_mode, path)?;
                lock_file = Some(lock);
            }
        }

        // 可变文件头由同一租约保护，关闭或发布过程中的瞬态内容由锁冲突隔离。
        crate::storage::format::admit(path)?;
        file_format::recover_publication::<T>(path, config.access_mode == AccessMode::ReadWrite)?;
        crate::storage::format::admit(path)?;

        if config.access_mode == AccessMode::Immutable {
            match declared {
                Some(manifest) => crate::storage::snapshot::validate_declared_manifest(
                    path,
                    std::any::type_name::<T>(),
                    dim,
                    manifest,
                )?,
                None => crate::storage::snapshot::validate_manifest(
                    path,
                    std::any::type_name::<T>(),
                    dim,
                )?,
            };
        }
        let mut memtable = if !allow_create || std::path::Path::new(path).try_exists()? {
            file_format::load_with_memory_limit(
                path,
                config.storage_mode,
                config.load_text_index,
                config.access_mode == AccessMode::ReadWrite,
                config.missing_index_policy,
                config.access_mode != AccessMode::ReadWrite,
                config.memory_limit,
            )?
        } else {
            MemTable::new(dim)
        };

        if memtable.dim() != dim {
            return Err(TriviumError::DimensionMismatch {
                expected: memtable.dim(),
                got: dim,
            });
        }
        memtable.pelorus_policy = config.missing_index_policy;
        // 恢复必须从第一条记录开始使用调用方预算，避免先填充默认解析缓存再淘汰。
        memtable.begin_loading(config.memory_limit);
        memtable.attach_resources(runtime.clone(), reservation);

        if Wal::needs_recovery(path) && config.access_mode != AccessMode::ReadWrite {
            return Err(TriviumError::RecoveryRequired {
                wal_path: format!("{}.wal", path),
            });
        }
        let mut recovered_offset = None;
        if Wal::needs_recovery(path) {
            memtable.document_publications.begin_replay();
            let text_token = file_format::text_checkpoint_token(path)?;
            if let (Some(main), Some(text)) = (memtable.checkpoint_token, text_token)
                && main != text
            {
                return Err(TriviumError::CorruptedFile(
                    "文本与主检查点封条失配 (Text and main checkpoint seals differ)".into(),
                ));
            }
            let checkpoint_token = memtable.checkpoint_token.or(text_token);
            if checkpoint_token.is_none() {
                // 历史索引在应用删除前完成校验，保留节点复用的歧义检测证据。
                memtable.prepare_text_index()?;
            }
            memtable.begin_text_replay(checkpoint_token);
            // 新检查点的封条覆盖此前全部事实。只将封条之后的已提交操作应用到当前代。
            let mut base_seen = !checkpoint_token
                .as_ref()
                .is_some_and(crate::storage::wal::is_main_checkpoint);
            let mut entry_count = 0usize;
            let restored_bytes = std::cell::Cell::new(memtable.estimated_memory_bytes());
            // 单条日志可能处于事务换键的中间态，唯一约束在完整回放后按最终事实重建。
            memtable.set_unique_updates_paused(true);
            let valid_offset = Wal::replay_for_open::<T>(
                path,
                config.memory_limit,
                &restored_bytes,
                |entry, held_bytes| {
                    if !base_seen {
                        base_seen = matches!(&entry, WalEntry::Checkpoint { token } if Some(*token) == checkpoint_token);
                        if !base_seen {
                            return Ok(());
                        }
                    }
                    transaction::replay_entry(&mut memtable, entry, held_bytes)?;
                    memtable.check_load_allocation(0)?;
                    restored_bytes.set(memtable.estimated_memory_bytes());
                    entry_count = entry_count.saturating_add(1);
                    Ok(())
                },
            )?;

            // 回放按完整提交后的事实重建唯一所有者，验证通过后再修改 WAL。
            for record in memtable.named_graphs.graphs.values() {
                for id in &record.graph.members {
                    if !memtable.contains(*id) {
                        return Err(crate::storage::named_graphs::corrupt(
                            "missing member after recovery",
                        ));
                    }
                }
            }
            crate::named_graph::bound(
                "named_graph_count",
                memtable.named_graphs.graphs.len(),
                10_000,
            )?;
            memtable.document_publications.finish_replay();
            memtable.finish_text_replay(path)?;
            memtable.document_publications.finish_restore()?;
            memtable.set_unique_updates_paused(false);
            let unique_definitions = memtable.unique_index_definitions();
            memtable.restore_unique_index_definitions(&unique_definitions)?;

            memtable.check_load_allocation(0)?;

            recovered_offset = Some((valid_offset, entry_count));
        }

        // TextIndex 由 sidecar 精确恢复；缺失时保持为空，避免打开数据库时
        // 无条件扫描全部 Payload 并改变用户显式 index_text() 的索引语义。
        memtable.set_auto_build_quiver(
            config.auto_build_quiver
                && (config.access_mode == AccessMode::ReadWrite
                    || config.missing_index_policy == MissingIndexPolicy::BuildInMemory),
        );

        if let Some(expected_nodes) = config.expected_nodes {
            let additional = expected_nodes.saturating_sub(memtable.node_count());
            let estimated_bytes = memtable.estimate_reserve_bytes(additional)?;
            let current_bytes = memtable.estimated_memory_bytes();
            if config.memory_limit > 0
                && current_bytes.saturating_add(estimated_bytes) > config.memory_limit
            {
                return Err(TriviumError::CapacityReservationRejected {
                    requested_nodes: additional,
                    estimated_bytes,
                    current_bytes,
                    memory_limit: config.memory_limit,
                });
            }
            memtable.try_reserve_for_insert(additional)?;
        }

        memtable.check_load_allocation(0)?;
        memtable.finish_loading(config.payload_cache_bytes, config.payload_cache_entry_bytes)?;
        // 所有加载、恢复与容量准入完成后才修改 WAL 尾部或初始化空检查点。
        if allow_create
            && config.access_mode == AccessMode::ReadWrite
            && !std::path::Path::new(path).try_exists()?
        {
            file_format::initialize(path, &mut memtable)?;
        }
        if let Some((offset, entry_count)) = recovered_offset {
            let file = std::fs::OpenOptions::new()
                .write(true)
                .open(format!("{path}.wal"))?;
            file.set_len(offset)?;
            file.sync_all()?;
            tracing::info!(
                entry_count,
                offset,
                "WAL 恢复与尾部截断完成 (WAL recovery and tail truncation completed)"
            );
        }

        let mut wal = match config.access_mode {
            AccessMode::ReadWrite => {
                Wal::open_bound(path, config.sync_mode, memtable.checkpoint_token)?
            }
            AccessMode::ReadOnly | AccessMode::Immutable => Wal::disabled(path, config.sync_mode),
        };
        if config.access_mode == AccessMode::ReadWrite {
            if memtable.checkpoint_token.is_none()
                && file_format::deferred_text_metadata(path)
                    .is_some_and(|metadata| metadata.checkpoint_token.is_some())
            {
                memtable.checkpoint_token = file_format::text_checkpoint_token(path)?;
            }
            wal.ensure_checkpoint_base(memtable.checkpoint_token)?;
        } else {
            Wal::validate_clean_base(
                std::path::Path::new(&format!("{path}.wal")),
                memtable.checkpoint_token,
            )?;
        }
        let recovery_required = memtable.recovery_latch();
        Ok(Self {
            db_path: normalized_path.to_string_lossy().into_owned(),
            published_bytes: Arc::clone(&memtable.published_bytes),
            memtable: Arc::new(RwLock::new(memtable)),
            wal: Arc::new(Mutex::new(wal)),
            compaction: None,
            _lock_file: Arc::new(Mutex::new(lock_file)),
            memory_limit: config.memory_limit,
            resource_runtime: runtime,
            tql_limits: crate::query::tql_executor::TqlLimits {
                max_query_rows: config.max_query_rows,
                row_overflow: config.row_overflow,
                memory_limit: config.memory_limit,
                query_control: None,
            },
            storage_mode: config.storage_mode,
            hook: Arc::new(RwLock::new(Arc::new(NoopHook))),
            stateful_search: Arc::new(Mutex::new(())),
            quiver_builds: Arc::new((
                Mutex::new(std::collections::HashMap::new()),
                std::sync::Condvar::new(),
            )),
            lifecycle: Arc::new((
                Mutex::new(LifecycleState {
                    lifecycle: DatabaseLifecycle::Open,
                    recovery_required,
                    active_operations: 0,
                    group_commit_owner: None,
                    shutdown_phase: ShutdownPhase::Open,
                    shutdown_error: None,
                    shutdown_last_error: None,
                    shutdown_last_failure: None,
                    shutdown_job: None,
                }),
                Condvar::new(),
            )),
            access_mode: config.access_mode,
            missing_index_policy: config.missing_index_policy,
        })
    }

    pub fn open_read_only(path: &str, dim: usize) -> Result<Self> {
        Self::open_with_config(
            path,
            Config {
                dim,
                access_mode: AccessMode::ReadOnly,
                auto_build_quiver: false,
                ..Default::default()
            },
        )
    }

    pub(crate) fn open_declared_generation(
        path: &str,
        dim: usize,
        declared: crate::storage::snapshot::GenerationManifest,
    ) -> Result<Self> {
        let config = Config {
            dim,
            access_mode: AccessMode::Immutable,
            auto_build_quiver: false,
            ..Default::default()
        };
        let runtime = crate::resources::ResourceRuntime::shared_default();
        let _task = runtime.enter_task()?;
        let reservation = runtime.reserve_database(config.memory_limit)?;
        Self::open_reserved_with_lock(
            path,
            config,
            runtime.clone(),
            reservation,
            None,
            Some(declared),
            false,
        )
    }

    pub fn open_immutable(path: &str, dim: usize) -> Result<Self> {
        Self::open_with_config(
            path,
            Config {
                dim,
                access_mode: AccessMode::Immutable,
                auto_build_quiver: false,
                ..Default::default()
            },
        )
    }

    pub(crate) fn require_write_access(&self, operation: &'static str) -> Result<()> {
        if self.access_mode != AccessMode::ReadWrite {
            return Err(TriviumError::ReadOnlyViolation { operation });
        }
        Ok(())
    }

    fn require_reader_determinism(&self, config: &SearchConfig) -> Result<()> {
        if self.access_mode != AccessMode::ReadWrite && config.enable_refractory_fatigue {
            return Err(TriviumError::InvalidInput(
                "ReadOnly/Immutable Reader 禁止启用进程本地 refractory fatigue".into(),
            ));
        }
        Ok(())
    }

    // ════════════════════════════════════════════════════════
    //  配置管理
    // ════════════════════════════════════════════════════════

    /// 运行时切换 WAL 同步模式
    pub fn set_sync_mode(&mut self, mode: SyncMode) -> Result<()> {
        Self::write_operation(|write| {
            let _operation = self.enter_operation()?;
            self.require_write_access("set_sync_mode")?;
            let mut w = lock_or_recover(&self.wal);
            w.ensure_writable()?;
            write.phase = WritePhase::Validation;
            w.set_sync_mode(mode);
            Ok(())
        })
    }

    /// 数据读取与查询共享准入和生命周期检查。
    fn read_operation<R>(&self, operation: impl FnOnce() -> R) -> Result<R> {
        let _operation = self.enter_operation()?;
        let result = operation();
        _operation.check_recovery()?;
        Ok(result)
    }

    /// 响应阶段沿内核同步组状态判定写入结果。
    pub(crate) fn response_write_info(&self) -> WriteErrorInfo {
        WriteErrorInfo {
            phase: WritePhase::Response,
            outcome: if lock_or_recover(&self.lifecycle.0)
                .group_commit_owner
                .is_some()
            {
                WriteOutcome::Unknown
            } else {
                WriteOutcome::Committed
            },
            transaction_consumed: None,
        }
    }

    /// 返回当前进程内累计的 WAL 写入与物理同步计数。
    pub fn wal_stats(&self) -> WalStats {
        lock_or_recover(&self.wal).stats()
    }

    /// 在一个 WAL 同步组内执行多个独立事务，并在返回前统一同步。
    ///
    /// 闭包内仍通过普通事务 API 提交；每个事务保留独立 Begin/Commit 边界。
    /// 返回值中的布尔量表示本组是否执行了一次物理 fsync。
    pub fn group_commit<R>(&mut self, operation: impl FnOnce(&mut Self) -> R) -> Result<(R, bool)> {
        let admission = |error: TriviumError| {
            error.with_write_info(crate::error::WriteErrorInfo {
                transaction_consumed: None,
                ..crate::error::WriteErrorInfo::TRANSACTION_ADMISSION
            })
        };
        let _operation = self.enter_operation().map_err(admission)?;
        self.require_write_access("group_commit")
            .map_err(admission)?;
        lock_or_recover(&self.wal)
            .begin_group_commit()
            .map_err(admission)?;
        lock_or_recover(&self.lifecycle.0).group_commit_owner = Some(std::thread::current().id());
        let mut group = GroupCommitGuard {
            wal: self.wal.clone(),
            lifecycle: self.lifecycle.clone(),
            active: true,
        };
        let result = operation(self);
        let synced = group.finish().map_err(|error| {
            error.with_write_info(crate::error::WriteErrorInfo {
                phase: crate::error::WritePhase::GroupSync,
                outcome: crate::error::WriteOutcome::Unknown,
                transaction_consumed: None,
            })
        })?;
        Ok((result, synced))
    }

    // ════════════════════════════════════════════════════════
    //  Hook 管理
    // ════════════════════════════════════════════════════════

    /// 注册自定义检索管线 Hook
    ///
    /// Hook 允许开发者在检索管线的 6 个关键阶段插入自定义逻辑：
    /// 1. `on_pre_search` — 查询预处理
    /// 2. `on_custom_recall` — 自定义召回（可替代内置）
    /// 3. `on_post_recall` — 召回后处理
    /// 4. `on_pre_graph_expand` — 图扩散前拦截
    /// 5. `on_rerank` — 自定义重排序
    /// 6. `on_post_search` — 最终后处理
    ///
    /// # 示例
    /// ```rust,ignore
    /// struct MyHook;
    /// impl SearchHook for MyHook {
    ///     fn on_post_recall(&self, hits: &mut Vec<SearchHit>, _ctx: &mut HookContext) {
    ///         hits.retain(|h| h.score > 0.5);
    ///     }
    /// }
    /// db.set_hook(MyHook)?;
    /// ```
    pub fn set_hook(&mut self, hook: impl SearchHook + 'static) -> Result<()> {
        self.set_hook_with(|| Ok(hook), std::convert::identity)
    }

    /// 准入成功后才构造语言绑定的 Hook，失败时保留旧 Hook 及其宿主引用。
    pub(crate) fn set_hook_with<H: SearchHook + 'static, E>(
        &mut self,
        create: impl FnOnce() -> std::result::Result<H, E>,
        map_error: impl FnOnce(TriviumError) -> E,
    ) -> std::result::Result<(), E> {
        let _operation = self.enter_operation().map_err(map_error)?;
        let hook = create()?;
        let previous = {
            let mut slot = write_or_recover(&self.hook);
            std::mem::replace(&mut *slot, Arc::new(hook))
        };
        drop(previous);
        Ok(())
    }

    /// 移除当前 Hook，恢复为默认的 NoopHook
    pub fn clear_hook(&mut self) {
        clear_hook_slot(&self.hook);
    }

    /// 获取当前 Hook 的引用（主要用于测试和调试）
    pub fn hook(&self) -> Arc<dyn SearchHook> {
        read_or_recover(&self.hook).clone()
    }

    #[cfg(feature = "python")]
    pub(crate) fn try_with_hook<R>(
        &self,
        visit: impl FnOnce(&Arc<dyn SearchHook>) -> R,
    ) -> Option<R> {
        self.hook.try_read().ok().map(|hook| visit(&hook))
    }

    // ════════════════════════════════════════════════════════
    //  QuIVer 索引管理
    // ════════════════════════════════════════════════════════

    /// 克隆一个可在线程池中完成自动 QuIVer 预热的轻量句柄。
    pub fn quiver_build_handle(&self) -> QuiverBuildHandle<T> {
        QuiverBuildHandle {
            memtable: Arc::clone(&self.memtable),
            wal: Arc::clone(&self.wal),
            resource_runtime: self.resource_runtime.clone(),
            quiver_builds: Arc::clone(&self.quiver_builds),
            lifecycle: Arc::clone(&self.lifecycle),
            access_mode: self.access_mode,
            _file_lock: Arc::clone(&self._lock_file),
        }
    }

    /// 若当前配置和数据状态满足自动构建条件，捕获后台 QuIVer 构建任务。
    pub fn prepare_auto_quiver_build(&self) -> Result<Option<PreparedQuiverBuild<T>>> {
        Self::write_operation(|_| {
            let _operation = self.enter_operation()?;
            self.quiver_build_handle().prepare_auto_build()
        })
    }

    /// 构建 QuIVer BQ-native Vamana 图索引
    ///
    /// 从当前所有活跃数据构建 ANN 图索引，替代默认的三级火箭管线。
    /// 构建后的搜索将自动使用 QuIVer 的 O(log N) 图搜索。
    ///
    /// **冷热分离**：
    /// - Hot: 2-bit BQ 签名 + Vamana 图拓扑 (~2 bits/dim/node)
    /// - Cold: f32 原始向量（仅精排阶段按需访问）
    ///
    /// **事务安全**: delete / update_vector 会使索引自动失效，管线回退到三级火箭。
    ///
    /// ```rust,ignore
    /// use triviumdb::index::quiver::QuIVerConfig;
    /// db.build_quiver_index(None); // 使用默认配置 (m=16, ef_c=128, α=1.2)
    /// ```
    pub fn build_quiver_index(
        &self,
        config: Option<crate::index::quiver::QuIVerConfig>,
    ) -> Result<()> {
        Self::write_operation(|write| {
            let _operation = self.enter_operation()?;

            self.require_write_access("build_quiver_index")?;
            lock_or_recover(&self.wal).ensure_writable()?;
            write.phase = WritePhase::Validation;
            if crate::vector::is_binary_vector::<T>() {
                return Err(TriviumError::InvalidInput("u64 使用汉明精确检索，QuIVer 构建支持浮点向量 (u64 uses exact Hamming retrieval; QuIVer construction supports floating-point vectors)".into()));
            }
            let cfg = config.unwrap_or_default();
            let (build_guard, _workspace, snapshot) = {
                let mt = read_or_recover(&self.memtable);
                mt.ensure_readable()?;
                lock_or_recover(&self.wal).ensure_writable()?;
                if mt.dim() > crate::index::bq::MAX_BQ_DIM {
                    return Err(TriviumError::InvalidInput(format!(
                        "QuIVer 最高支持 {} 维，当前数据库为 {} 维",
                        crate::index::bq::MAX_BQ_DIM,
                        mt.dim()
                    )));
                }
                let source_generation = mt.vector_generation();
                #[cfg(feature = "test-hooks")]
                crate::test_hooks::hit(crate::test_hooks::ConcurrencyPoint::BeforeQuiverBuildClaim);
                let build_guard = match try_start_quiver_build(
                    &self.quiver_builds,
                    source_generation,
                    &cfg,
                ) {
                    Ok(owner) => owner,
                    Err(flight) => {
                        drop(mt);
                        #[cfg(feature = "test-hooks")]
                        crate::test_hooks::hit(
                            crate::test_hooks::ConcurrencyPoint::QuiverBuildFollowerWaiting,
                        );
                        let (building, changed) = &*self.quiver_builds;
                        let mut active = lock_or_recover(building);
                        while active
                            .get(&source_generation)
                            .is_some_and(|current| Arc::ptr_eq(current, &flight))
                        {
                            active = changed
                                .wait(active)
                                .unwrap_or_else(|poison| poison.into_inner());
                        }
                        drop(active);
                        let mt = read_or_recover(&self.memtable);
                        mt.ensure_readable()?;
                        if flight.published.load(Ordering::Acquire)
                            && flight.config == cfg
                            && mt.vector_generation() == source_generation
                            && mt
                                .quiver()
                                .is_some_and(|index| index.matches_build_config(&cfg))
                        {
                            return Ok(());
                        }
                        return Err(TriviumError::InvalidInput("等待的 QuIVer 索引未发布，请重试 (Awaited QuIVer index was not published; retry)".into()));
                    }
                };
                let workspace = mt.reserve_instance_workspace(mt.quiver_build_peak_bytes(&cfg))?;
                (build_guard, workspace, mt.quiver_build_snapshot()?)
            };
            if let Some(snapshot) = snapshot {
                let source_generation = snapshot.generation;
                let control = crate::request::control().unwrap_or_default();
                let index = self
                    .resource_runtime
                    .pool(self.resource_runtime.parallelism())?
                    .install(|| MemTable::<T>::build_quiver_snapshot(snapshot, &cfg, &control))?;
                #[cfg(feature = "test-hooks")]
                crate::test_hooks::hit(crate::test_hooks::ConcurrencyPoint::BeforeQuiverPublish);
                let mut mt = write_or_recover(&self.memtable);
                mt.ensure_readable()?;
                let wal = lock_or_recover(&self.wal);
                wal.ensure_writable()?;
                control.check()?;
                let published = mt.publish_quiver_if_current(source_generation, index);
                build_guard
                    .flight
                    .published
                    .store(published, Ordering::Release);
                if !published {
                    return Err(TriviumError::InvalidInput(
                        "QuIVer 构建期间向量数据已变化，请重试".into(),
                    ));
                }
            }
            Ok(())
        })
    }

    /// 在当前快速QuIVer图上安装按节点ID绑定的校正系数，不重新构图。
    /// 校正为运行期派生状态；增删、重建和重载后需重新安装，不改变旧BQ存储格式。
    pub fn enable_quiver_corrected_sm(&self, coefficients: &[(NodeId, f32)]) -> Result<()> {
        Self::write_operation(|write| {
            let _operation = self.enter_operation()?;
            self.require_write_access("enable_quiver_corrected_sm")?;
            reject_hook_reentrant_access(&self.memtable)?;
            let mut guard = write_or_recover(&self.memtable);
            let mt = &mut *guard;
            mt.ensure_readable()?;
            let wal = lock_or_recover(&self.wal);
            wal.ensure_writable()?;
            write.phase = WritePhase::Validation;
            self.resource_runtime
                .pool(self.resource_runtime.parallelism())?
                .install(|| {
                    let extra = mt
                        .quiver()
                        .map_or(0, |index| index.sm_install_peak_extra_bytes());
                    let _workspace = mt.reserve_request_workspace(self.memory_limit, extra)?;
                    mt.enable_quiver_corrected_sm(coefficients)
                        .map_err(|error| {
                            TriviumError::InvalidInput(format!("安装QuIVer校正失败：{error}"))
                        })
                })
        })
    }

    /// 返回校正是否仍与当前QuIVer图匹配。
    pub fn quiver_corrected_sm_enabled(&self) -> bool {
        read_or_recover(&self.memtable).quiver_corrected_sm_enabled()
    }

    /// 恢复默认无训练SM-L2；新构图、增量写入及数据库重载均自动维护默认状态。
    pub fn enable_quiver_sm_l2(&self) -> Result<()> {
        Self::write_operation(|write| {
            let _operation = self.enter_operation()?;
            self.require_write_access("enable_quiver_sm_l2")?;
            reject_hook_reentrant_access(&self.memtable)?;
            let mut guard = write_or_recover(&self.memtable);
            let mt = &mut *guard;
            mt.ensure_readable()?;
            let wal = lock_or_recover(&self.wal);
            wal.ensure_writable()?;
            write.phase = WritePhase::Validation;
            self.resource_runtime
                .pool(self.resource_runtime.parallelism())?
                .install(|| {
                    let extra = mt.quiver().map_or(0, |index| {
                        if index.default_sm_ready() {
                            0
                        } else {
                            index.sm_install_peak_extra_bytes()
                        }
                    });
                    let _workspace = mt.reserve_request_workspace(self.memory_limit, extra)?;
                    mt.enable_quiver_sm_l2().map_err(|error| {
                        TriviumError::InvalidInput(format!("安装QuIVer重建L2失败：{error}"))
                    })
                })
        })
    }

    pub fn quiver_sm_l2_enabled(&self) -> bool {
        read_or_recover(&self.memtable).quiver_sm_l2_enabled()
    }

    /// 显式选择原生欧氏查询，返回负平方距离；运行期模式在修改或重载后需重新安装。
    pub fn enable_quiver_sm_native_l2(&self) -> Result<()> {
        Self::write_operation(|write| {
            let _operation = self.enter_operation()?;
            self.require_write_access("enable_quiver_sm_native_l2")?;
            reject_hook_reentrant_access(&self.memtable)?;
            let mut guard = write_or_recover(&self.memtable);
            let mt = &mut *guard;
            mt.ensure_readable()?;
            let wal = lock_or_recover(&self.wal);
            wal.ensure_writable()?;
            write.phase = WritePhase::Validation;
            self.resource_runtime
                .pool(self.resource_runtime.parallelism())?
                .install(|| {
                    let extra = mt
                        .quiver()
                        .map_or(0, |index| index.sm_install_peak_extra_bytes());
                    let _workspace = mt.reserve_request_workspace(self.memory_limit, extra)?;
                    mt.enable_quiver_sm_native_l2().map_err(|error| {
                        TriviumError::InvalidInput(format!("安装QuIVer原生欧氏失败：{error}"))
                    })
                })
        })
    }

    pub fn quiver_sm_native_l2_enabled(&self) -> bool {
        read_or_recover(&self.memtable).quiver_sm_native_l2_enabled()
    }

    // ════════════════════════════════════════════════════════
    //  内存管理
    // ════════════════════════════════════════════════════════

    /// 设置内存上限（字节）
    ///
    /// 达到上限时拒绝新增内存负载；不会用频繁全量 flush 换取表面 RSS 降低。
    /// 设为 0 表示无限制（默认）。
    pub fn set_memory_limit(&mut self, bytes: usize) -> Result<()> {
        Self::write_operation(|write| {
            let _operation = self.enter_operation()?;
            let mut mt = write_or_recover(&self.memtable);
            mt.ensure_readable()?;
            write.phase = WritePhase::Validation;
            mt.resize_resource_reservation(bytes)
                .map_err(|error| error.at_field("bytes"))?;
            self.memory_limit = bytes;
            if let Some(active) = &mut mt.quiver_ssd {
                active.database_memory_limit = bytes;
            }
            self.tql_limits.memory_limit = bytes;
            mt.set_instance_memory_limit(bytes);
            Ok(())
        })
    }

    /// 返回共享运行时的配额、线程和任务统计。
    pub fn resource_stats(&self) -> crate::resources::ResourceStats {
        self.resource_runtime.stats()
    }

    /// 为后续插入主动预留额外节点容量。
    ///
    /// 预留受内核内存预算约束；失败不会修改 WAL、节点、ID 或 generation。
    pub fn reserve_nodes(&self, additional: usize) -> Result<()> {
        Self::write_operation(|write| {
            let _operation = self.enter_operation()?;
            self.require_write_access("reserve_nodes")?;
            reject_hook_reentrant_access(&self.memtable)?;
            let mut mt = write_or_recover(&self.memtable);
            mt.ensure_readable()?;
            let wal = lock_or_recover(&self.wal);
            wal.ensure_writable()?;
            write.phase = WritePhase::Validation;
            if additional == 0 {
                return Err(TriviumError::InvalidInput(
                "reserve_nodes 的 additional 必须大于 0 (reserve_nodes additional must be positive)".into(),
            ).at_field("additional"));
            }
            let estimated_bytes = mt
                .estimate_reserve_bytes(additional)
                .map_err(|error| error.at_field("additional"))?;
            let current_bytes = mt.estimated_memory_bytes();
            if self.memory_limit > 0
                && current_bytes.saturating_add(estimated_bytes) > self.memory_limit
            {
                return Err(TriviumError::CapacityReservationRejected {
                    requested_nodes: additional,
                    estimated_bytes,
                    current_bytes,
                    memory_limit: self.memory_limit,
                }
                .at_field("additional"));
            }
            mt.try_reserve_for_insert(additional)
                .map_err(|error| error.at_field("additional"))
        })
    }

    /// 查询当前 MemTable 估算内存占用（字节）
    pub fn estimated_memory(&self) -> usize {
        read_or_recover(&self.memtable).estimated_memory_bytes()
    }

    #[cfg(feature = "nodejs")]
    pub(crate) fn next_id_for_binding(&self) -> Result<NodeId> {
        self.read_operation(|| read_or_recover(&self.memtable).next_id_value())
    }

    pub(crate) fn reserve_request_workspace(
        &self,
        bytes: usize,
    ) -> Result<crate::resources::RequestWorkspace> {
        read_or_recover(&self.memtable).reserve_request_workspace(self.memory_limit, bytes)
    }

    pub(crate) fn ensure_incremental_memory_budget(&self, additional_bytes: usize) -> Result<()> {
        if self.memory_limit == 0 {
            return Ok(());
        }
        let current_bytes = read_or_recover(&self.memtable).estimated_memory_bytes();
        if current_bytes.saturating_add(additional_bytes) > self.memory_limit {
            return Err(TriviumError::CapacityReservationRejected {
                requested_nodes: 1,
                estimated_bytes: additional_bytes,
                current_bytes,
                memory_limit: self.memory_limit,
            });
        }
        Ok(())
    }

    fn admit_payload(&self, payload: &serde_json::Value) -> Result<()> {
        let encoded = crate::storage::payload_store::json_encoded_len(payload)?;
        if encoded > 8 * 1024 * 1024 {
            return Err(TriviumError::PayloadTooLarge {
                size_bytes: encoded,
                max_bytes: 8 * 1024 * 1024,
            });
        }
        self.ensure_incremental_memory_budget(
            encoded
                .saturating_mul(2)
                .saturating_add(crate::storage::payload_store::estimate_json_memory(payload))
                .saturating_add(256),
        )
    }

    /// 内部方法：达到预算后只释放冷 mmap 页，不触发无法降低索引堆占用的全量重写。
    fn check_memory_pressure(&mut self) {
        if self.memory_limit > 0 {
            let usage = read_or_recover(&self.memtable).estimated_memory_bytes();
            if usage > self.memory_limit {
                tracing::warn!(
                    "内存压力超过预算，已释放冷 mmap 页且后续新增负载将被拒绝；不会自动全量重写 (Memory budget exceeded; cold mmap pages were released and subsequent growth will be rejected; automatic full rewrite is disabled): {}MB > {}MB",
                    usage / (1024 * 1024),
                    self.memory_limit / (1024 * 1024)
                );
                read_or_recover(&self.memtable).advise_cold_vectors_dontneed();
            }
        }
    }

    // ════════════════════════════════════════════════════════
    //  Compaction 管理
    // ════════════════════════════════════════════════════════

    /// 清除数据库级 fatigue 状态。
    ///
    /// 与有状态查询共用同一串行锁，保证清理操作在线性顺序上发生于两个完整查询之间，
    /// 不会与查询中的 fatigue consume/mark 阶段交错。
    pub fn clear_search_state(&self) -> Result<()> {
        self.read_operation(|| {
            #[cfg(feature = "test-hooks")]
            crate::test_hooks::hit(crate::test_hooks::ConcurrencyPoint::BeforeClearSearchStateLock);
            let _stateful_guard = lock_or_recover(&self.stateful_search);
            #[cfg(feature = "test-hooks")]
            crate::test_hooks::hit(crate::test_hooks::ConcurrencyPoint::ClearSearchStateEntered);
            read_or_recover(&self.memtable).clear_fatigue();
        })
    }

    pub fn set_auto_build_quiver(&mut self, enabled: bool) -> Result<()> {
        Self::write_operation(|write| {
            let _operation = self.enter_operation()?;
            self.require_write_access("set_auto_build_quiver")?;
            let mut mt = write_or_recover(&self.memtable);
            mt.ensure_readable()?;
            let wal = lock_or_recover(&self.wal);
            wal.ensure_writable()?;
            write.phase = WritePhase::Validation;
            mt.set_auto_build_quiver(enabled);
            Ok(())
        })
    }

    /// 启动后台自动 Compaction 线程
    pub fn enable_auto_compaction(&mut self, interval: Duration) -> Result<()> {
        Self::write_operation(|write| {
            let _operation = self.enter_operation()?;
            self.require_write_access("enable_auto_compaction")?;
            lock_or_recover(&self.wal).ensure_writable()?;
            write.phase = WritePhase::Validation;
            if interval.is_zero() {
                return Err(TriviumError::InvalidInput(
                    "自动压缩间隔必须大于 0 秒".into(),
                ));
            }
            let ct = CompactionThread::spawn(
                interval,
                Arc::clone(&self.memtable),
                Arc::clone(&self.wal),
                self.db_path.clone(),
                self.storage_mode,
            )?;
            self.compaction = Some(ct);
            Ok(())
        })
    }

    pub fn disable_auto_compaction(&mut self) {
        self.compaction.take();
    }

    /// 主动触发全量重写与压实（Manual Compaction）
    pub fn compact(&mut self) -> Result<()> {
        Self::write_operation(|write| {
            let _operation = self.enter_maintenance_operation()?;
            self.require_write_access("compact")?;
            reject_hook_reentrant_access(&self.memtable)?;
            {
                let mut mt = write_or_recover(&self.memtable);
                tracing::info!(path = %self.db_path, "手动压实开始 (Manual compaction started)");
                let mut w = lock_or_recover(&self.wal);
                w.ensure_writable()?;
                write.phase = WritePhase::Validation;
                #[cfg(feature = "test-hooks")]
                crate::test_hooks::hit(crate::test_hooks::ConcurrencyPoint::BeforeCompactionSave);
                file_format::checkpoint_with_write_info(
                    &mut mt,
                    &mut w,
                    &self.db_path,
                    self.storage_mode,
                    false,
                    write,
                )?;
                mt.advise_cold_vectors_dontneed();
            }

            tracing::info!(
                "手动压实完成 (Manual compaction completed): {}",
                self.db_path
            );
            Ok(())
        })
    }

    // ════════════════════════════════════════════════════════
    //  写操作
    // ════════════════════════════════════════════════════════

    /// 记录当前写入口能够确认的阶段，保留内层事务已经提供的结果。
    fn write_operation<R>(operation: impl FnOnce(&mut WriteErrorInfo) -> Result<R>) -> Result<R> {
        WriteErrorInfo::capture(operation)
    }

    /// WAL 与应用阶段共享恢复保护，WAL 互斥锁在进入应用前归还。
    fn apply_wal_entry<R>(
        &self,
        mt: &mut MemTable<T>,
        entry: WalEntry<T>,
        write: &mut WriteErrorInfo,
        apply: impl FnOnce(&mut MemTable<T>) -> Result<R>,
    ) -> Result<R> {
        let mut wal = lock_or_recover(&self.wal);
        #[cfg(feature = "test-hooks")]
        crate::test_hooks::hit(crate::test_hooks::ConcurrencyPoint::DirectWriteWalLockAcquired);
        crate::request::check_current()?;
        wal.validate_entry(&entry)?;
        write.phase = WritePhase::Wal;
        write.outcome = WriteOutcome::Unknown;
        wal.append_validated(&entry)?;
        drop(wal);
        write.phase = WritePhase::Apply;
        let guard = transaction::ApplicationGuard::direct(mt, &self.wal, &self.lifecycle.0);
        let result = apply(guard.mt)?;
        #[cfg(feature = "test-hooks")]
        crate::test_hooks::io_result(crate::test_hooks::IoPoint::DirectWriteApply)?;
        guard.finish();
        Ok(result)
    }

    pub fn insert(&mut self, vector: &[T], payload: serde_json::Value) -> Result<NodeId> {
        Self::write_operation(|write| {
            self.require_write_access("insert")?;
            let _operation = self.enter_operation()?;
            reject_hook_reentrant_access(&self.memtable)?;
            lock_or_recover(&self.wal).ensure_writable()?;
            write.phase = WritePhase::Validation;
            self.admit_payload(&payload)?;
            let payload_str = payload.to_string();
            if payload_str.len() > 8 * 1024 * 1024 {
                return Err(crate::error::TriviumError::PayloadTooLarge {
                    size_bytes: payload_str.len(),
                    max_bytes: 8 * 1024 * 1024,
                });
            }
            self.ensure_incremental_memory_budget(
                vector
                    .len()
                    .saturating_mul(std::mem::size_of::<T>())
                    .saturating_add(payload_str.len())
                    .saturating_add(256),
            )?;

            let id = {
                let mut mt = write_or_recover(&self.memtable);
                mt.validate_insert(vector)?;
                let id = mt.next_id_value();
                mt.validate_insert_with_id(id, vector)?;
                mt.ensure_additional_memory(
                    self.memory_limit,
                    mt.estimate_reserve_bytes(1)?
                        .saturating_add(mt.payload_write_bytes(&payload, payload_str.len(), id)?)
                        .saturating_add(vector.len().saturating_mul(std::mem::size_of::<T>()))
                        .saturating_add(256),
                )?;
                mt.validate_unique_changes([(id, Some(&payload))])?;
                self.apply_wal_entry(
                    &mut mt,
                    WalEntry::Insert {
                        id,
                        vector: vector.to_vec(),
                        payload: payload_str,
                    },
                    write,
                    |mt| mt.insert_with_id(id, vector, payload),
                )?;
                id
            };
            self.check_memory_pressure();
            Ok(id)
        })
    }

    pub fn insert_with_id(
        &mut self,
        id: NodeId,
        vector: &[T],
        payload: serde_json::Value,
    ) -> Result<()> {
        Self::write_operation(|write| {
            self.require_write_access("insert_with_id")?;
            let _operation = self.enter_operation()?;
            lock_or_recover(&self.wal).ensure_writable()?;
            write.phase = WritePhase::Validation;
            self.admit_payload(&payload)?;
            let payload_str = payload.to_string();
            reject_hook_reentrant_access(&self.memtable)?;
            if payload_str.len() > 8 * 1024 * 1024 {
                return Err(crate::error::TriviumError::PayloadTooLarge {
                    size_bytes: payload_str.len(),
                    max_bytes: 8 * 1024 * 1024,
                });
            }
            self.ensure_incremental_memory_budget(
                vector
                    .len()
                    .saturating_mul(std::mem::size_of::<T>())
                    .saturating_add(payload_str.len())
                    .saturating_add(256),
            )?;

            {
                let mut mt = write_or_recover(&self.memtable);
                mt.validate_insert_with_id(id, vector)?;
                mt.ensure_additional_memory(
                    self.memory_limit,
                    mt.estimate_reserve_bytes(1)?
                        .saturating_add(mt.payload_write_bytes(&payload, payload_str.len(), id)?)
                        .saturating_add(vector.len().saturating_mul(std::mem::size_of::<T>()))
                        .saturating_add(256),
                )?;
                mt.validate_unique_changes([(id, Some(&payload))])?;
                self.apply_wal_entry(
                    &mut mt,
                    WalEntry::Insert {
                        id,
                        vector: vector.to_vec(),
                        payload: payload_str,
                    },
                    write,
                    |mt| mt.insert_with_id(id, vector, payload),
                )?;
            }
            self.check_memory_pressure();
            Ok(())
        })
    }

    /// 使用自定义 ID 原子插入或覆盖节点的向量与 Payload。
    pub fn upsert_with_id(
        &mut self,
        id: NodeId,
        vector: &[T],
        payload: serde_json::Value,
    ) -> Result<()> {
        Self::write_operation(|write| {
            let _operation = self.enter_operation()?;
            self.require_write_access("upsert_with_id")?;
            lock_or_recover(&self.wal).ensure_writable()?;
            write.phase = WritePhase::Validation;
            let mut tx = transaction::TxBuilder::new();
            if self.contains(id)? {
                tx.update_vector(id, vector);
                tx.update_payload(id, payload);
            } else {
                tx.insert_with_id(id, vector, payload);
            }
            self.commit_tx(tx).map(|_| ())
        })
    }

    pub fn link(&mut self, src: NodeId, dst: NodeId, label: &str, weight: f32) -> Result<()> {
        Self::write_operation(|write| {
            self.require_write_access("link")?;
            let _operation = self.enter_operation()?;
            reject_hook_reentrant_access(&self.memtable)?;
            lock_or_recover(&self.wal).ensure_writable()?;
            write.phase = WritePhase::Validation;
            {
                let mut mt = write_or_recover(&self.memtable);
                mt.validate_link(src, dst)?;
                let metadata = mt
                    .get_edge(src, dst, label)
                    .map_or(&serde_json::Value::Null, |edge| &edge.metadata);
                let growth = mt.estimate_edge_write_bytes(src, dst, label, metadata)?;
                mt.ensure_additional_memory(self.memory_limit, growth)?;
                if !weight.is_finite() {
                    return Err(TriviumError::InvalidInput(
                        "边权重必须是有限浮点数 (Edge weight must be finite)".into(),
                    ));
                }
                let _metadata_workspace = mt.reserve_instance_workspace(
                    crate::storage::payload_store::json_encoded_len(metadata)?.saturating_mul(2),
                )?;
                let metadata = metadata.to_string();
                self.apply_wal_entry(
                    &mut mt,
                    WalEntry::Link::<T> {
                        src,
                        dst,
                        label: label.to_string(),
                        weight,
                        metadata,
                    },
                    write,
                    |mt| mt.link(src, dst, label.to_string(), weight),
                )?;
            }
            Ok(())
        })
    }

    pub fn get_edge(
        &self,
        src: NodeId,
        dst: NodeId,
        label: &str,
    ) -> Result<Option<crate::node::Edge>> {
        self.read_operation(|| {
            let mt = read_or_recover(&self.memtable);
            let Some(edge) = mt.get_edge(src, dst, label) else {
                return Ok(None);
            };
            let _workspace =
                mt.reserve_instance_workspace(edge_clone_bytes(std::slice::from_ref(edge)))?;
            Ok(Some(edge.clone()))
        })?
    }

    pub fn shortest_path(
        &self,
        source: NodeId,
        target: NodeId,
        max_depth: usize,
        label: Option<&str>,
    ) -> Result<Option<Vec<NodeId>>> {
        self.read_operation(|| {
            let mt = read_or_recover(&self.memtable);
            mt.ensure_readable()?;
            let mut workspace = mt.reserve_instance_workspace(0)?;
            crate::graph::pathfinding::shortest_path_checked(
                &*mt,
                source,
                target,
                max_depth,
                label,
                |nodes, _| {
                    crate::request::check_current()?;
                    crate::graph::pathfinding::admit_path_nodes(&mt, &mut workspace, nodes)
                },
            )
        })?
    }

    pub fn shortest_path_bidirectional(
        &self,
        source: NodeId,
        target: NodeId,
        label: Option<&str>,
        budget: &crate::graph::budget::TraversalBudget,
    ) -> Result<crate::graph::pathfinding::ShortestPathOutput> {
        self.read_operation(|| {
            crate::graph::pathfinding::shortest_path_bidirectional(
                &read_or_recover(&self.memtable),
                source,
                target,
                label,
                budget,
            )
        })?
    }

    pub fn graph_stats(&self) -> Result<crate::storage::memtable::GraphStats> {
        self.read_operation(|| read_or_recover(&self.memtable).graph_stats())
    }

    pub fn validate_graph(&self) -> Result<crate::storage::memtable::GraphIntegrityReport> {
        self.read_operation(|| read_or_recover(&self.memtable).validate_graph())
    }

    pub fn repair_graph_indexes(&mut self) -> Result<crate::storage::memtable::GraphRepairReport> {
        Self::write_operation(|write| {
            let _operation = self.enter_maintenance_operation()?;
            self.require_write_access("repair_graph_indexes")?;
            let mut mt = write_or_recover(&self.memtable);
            mt.ensure_readable()?;
            let mut wal = lock_or_recover(&self.wal);
            wal.ensure_writable()?;
            write.phase = WritePhase::Apply;
            write.outcome = WriteOutcome::Unknown;
            let report = mt.repair_graph_indexes();
            if let Err(error) = file_format::checkpoint_with_write_info(
                &mut mt,
                &mut wal,
                &self.db_path,
                self.storage_mode,
                false,
                write,
            ) {
                mt.require_recovery();
                wal.release_writer();
                return Err(error);
            }
            mt.advise_cold_vectors_dontneed();
            Ok(report)
        })
    }

    pub fn upsert_edge(
        &mut self,
        src: NodeId,
        dst: NodeId,
        label: &str,
        weight: f32,
        metadata: serde_json::Value,
    ) -> Result<()> {
        Self::write_operation(|write| {
            let _operation = self.enter_operation()?;
            self.require_write_access("upsert_edge")?;
            lock_or_recover(&self.wal).ensure_writable()?;
            write.phase = WritePhase::Validation;
            let mut tx = transaction::TxBuilder::new();
            tx.upsert_edge(src, dst, label, weight, metadata);
            self.commit_tx(tx).map(|_| ())
        })
    }

    pub fn update_edge(
        &mut self,
        src: NodeId,
        dst: NodeId,
        label: &str,
        weight: Option<f32>,
        metadata: Option<serde_json::Value>,
    ) -> Result<()> {
        Self::write_operation(|write| {
            let _operation = self.enter_operation()?;
            self.require_write_access("update_edge")?;
            lock_or_recover(&self.wal).ensure_writable()?;
            write.phase = WritePhase::Validation;
            let edge = self
                .get_edge(src, dst, label)?
                .ok_or_else(|| TriviumError::InvalidInput("指定边不存在".into()))?;
            self.upsert_edge(
                src,
                dst,
                label,
                weight.unwrap_or(edge.weight),
                metadata.unwrap_or(edge.metadata),
            )
        })
    }

    /// 当字段当前值等于 `expected` 时原子替换为 `replacement`。
    pub fn compare_and_set_payload_field(
        &mut self,
        id: NodeId,
        field: &str,
        expected: &serde_json::Value,
        replacement: serde_json::Value,
    ) -> Result<()> {
        Self::write_operation(|write| {
            self.require_write_access("compare_and_set_payload_field")?;
            let _operation = self.enter_operation()?;
            lock_or_recover(&self.wal).ensure_writable()?;
            write.phase = WritePhase::Validation;
            if field.is_empty() {
                return Err(TriviumError::InvalidInput(
                    "条件更新字段不能为空 (Conditional update field cannot be empty)".into(),
                ));
            }
            self.admit_payload(&replacement)?;
            reject_hook_reentrant_access(&self.memtable)?;
            let mut mt = write_or_recover(&self.memtable);
            mt.validate_update_payload(id)?;
            let mut workspace = mt.reserve_instance_workspace(mt.payload_query_peak(id)?)?;
            let previous = mt
                .try_get_payload(id)?
                .ok_or(TriviumError::NodeNotFound(id))?;
            if !previous
                .get(field)
                .is_some_and(|actual| cas_value_matches(actual, expected))
            {
                return Err(TriviumError::ConditionalUpdateNotMatched { id });
            }
            let mut payload = (*previous).clone();
            drop(previous);
            let object = payload.as_object_mut().ok_or_else(|| {
                TriviumError::InvalidInput(
                "条件更新要求 Payload 为 JSON 对象 (Conditional update requires an object payload)"
                    .into(),
            )
            })?;
            object.insert(field.to_owned(), replacement);
            let encoded = crate::storage::payload_store::json_encoded_len(&payload)?;
            let additional = mt.payload_write_bytes(&payload, encoded, id)?;
            // 解码可能新增常驻缓存。即使写阶段所需凭证更小，也要以当前常驻量重新准入。
            let current_bytes = mt
                .estimated_memory_bytes()
                .saturating_sub(workspace.bytes());
            if self.memory_limit > 0 && current_bytes.saturating_add(additional) > self.memory_limit
            {
                return Err(TriviumError::CapacityReservationRejected {
                    requested_nodes: 1,
                    estimated_bytes: additional,
                    current_bytes,
                    memory_limit: self.memory_limit,
                });
            }
            mt.resize_instance_workspace(&mut workspace, additional)?;
            let payload_str = payload.to_string();
            if payload_str.len() > 8 * 1024 * 1024 {
                return Err(TriviumError::PayloadTooLarge {
                    size_bytes: payload_str.len(),
                    max_bytes: 8 * 1024 * 1024,
                });
            }
            mt.validate_unique_changes([(id, Some(&payload))])?;
            self.apply_wal_entry(
                &mut mt,
                WalEntry::UpdatePayload::<T> {
                    id,
                    payload: payload_str,
                },
                write,
                |mt| mt.update_payload(id, payload),
            )
        })
    }

    /// 校验去重删除集的节点、WAL 和关联边预算，供需要预读关联关系的宿主使用。
    pub fn validate_delete_set(&self, ids: &std::collections::BTreeSet<NodeId>) -> Result<()> {
        self.read_operation(|| {
            const MAX_DELETE_NODES: usize = 100_000;
            const MAX_DELETE_INCIDENT_EDGES: usize = 1_000_000;
            const MAX_DELETE_WAL_BYTES: usize = 8 * 1024 * 1024;
            if ids.len() > MAX_DELETE_NODES {
                return Err(TriviumError::InvalidInput(format!(
                    "批量删除超过节点预算 {MAX_DELETE_NODES} (Delete set exceeds node budget)"
                )));
            }
            let estimated_wal_bytes = ids.len().saturating_mul(32);
            if estimated_wal_bytes > MAX_DELETE_WAL_BYTES {
                return Err(TriviumError::InvalidInput(format!(
                    "批量删除超过 WAL 字节预算 {MAX_DELETE_WAL_BYTES} (Delete set exceeds WAL byte budget)"
                )));
            }
            let incident_edges = {
                let mt = read_or_recover(&self.memtable);
                let mut total = 0usize;
                for id in ids {
                    crate::request::check_current()?;
                    if !mt.contains(*id) {
                        return Err(TriviumError::NodeNotFound(*id));
                    }
                    total = total.saturating_add(mt.incident_edge_count(*id));
                    if total > MAX_DELETE_INCIDENT_EDGES {
                        return Err(TriviumError::InvalidInput(format!(
                            "批量删除超过关联边预算 {MAX_DELETE_INCIDENT_EDGES} (Delete set exceeds incident edge budget)"
                        )));
                    }
                }
                total
            };
            self.ensure_incremental_memory_budget(
                estimated_wal_bytes
                    .saturating_add(ids.len().saturating_mul(24))
                    .saturating_add(incident_edges.saturating_mul(16)),
            )
        })?
    }

    /// 原子删除去重后的节点集合；任一节点不存在时不执行任何删除。
    pub fn delete_many_atomic(&mut self, ids: &[NodeId]) -> Result<usize> {
        Self::write_operation(|write| {
            let _operation = self.enter_operation()?;
            self.require_write_access("delete_many_atomic")?;
            lock_or_recover(&self.wal).ensure_writable()?;
            write.phase = WritePhase::Validation;
            let ids = ids
                .iter()
                .copied()
                .collect::<std::collections::BTreeSet<_>>();
            self.validate_delete_set(&ids)?;
            let count = ids.len();
            let mut tx = transaction::TxBuilder::new();
            for id in ids {
                tx.delete(id);
            }
            self.commit_tx(tx)?;
            Ok(count)
        })
    }

    pub fn delete(&mut self, id: NodeId) -> Result<()> {
        Self::write_operation(|write| {
            self.require_write_access("delete")?;
            let _operation = self.enter_operation()?;
            reject_hook_reentrant_access(&self.memtable)?;
            lock_or_recover(&self.wal).ensure_writable()?;
            write.phase = WritePhase::Validation;
            {
                let mut mt = write_or_recover(&self.memtable);
                mt.validate_delete(id)?;
                mt.reserve_text_deletes(1)?;
                let bytes = mt
                    .named_graphs
                    .projection_bytes()
                    .saturating_add(mt.document_publications.deletion_workspace(id))
                    .saturating_add(mt.delete_decode_bytes(id)?);
                let _workspace = mt.reserve_request_workspace(self.memory_limit, bytes)?;
                let payload = mt.deletion_payload(id)?;
                let mut named = mt.named_graphs.clone();
                named.delete_node(id)?;
                let mut documents = mt.document_publications.clone();
                documents.delete_node(id);
                self.apply_wal_entry(&mut mt, WalEntry::Delete::<T> { id }, write, |mt| {
                    mt.delete_with_payload(id, payload)?;
                    mt.named_graphs = named;
                    mt.document_publications = documents;
                    Ok(())
                })?;
            }

            Ok(())
        })
    }

    pub fn unlink(&mut self, src: NodeId, dst: NodeId) -> Result<()> {
        Self::write_operation(|write| {
            let _operation = self.enter_operation()?;
            self.require_write_access("unlink")?;
            reject_hook_reentrant_access(&self.memtable)?;
            lock_or_recover(&self.wal).ensure_writable()?;
            write.phase = WritePhase::Validation;
            {
                let mut mt = write_or_recover(&self.memtable);
                mt.validate_unlink(src)?;
                self.apply_wal_entry(&mut mt, WalEntry::Unlink::<T> { src, dst }, write, |mt| {
                    mt.unlink(src, dst)
                })?;
            }
            Ok(())
        })
    }

    pub fn unlink_label(&mut self, src: NodeId, dst: NodeId, label: &str) -> Result<()> {
        Self::write_operation(|write| {
            let _operation = self.enter_operation()?;
            self.require_write_access("unlink_label")?;
            reject_hook_reentrant_access(&self.memtable)?;
            lock_or_recover(&self.wal).ensure_writable()?;
            write.phase = WritePhase::Validation;
            let mut mt = write_or_recover(&self.memtable);
            mt.validate_unlink(src)?;
            self.apply_wal_entry(
                &mut mt,
                WalEntry::UnlinkLabel::<T> {
                    src,
                    dst,
                    label: label.to_string(),
                },
                write,
                |mt| mt.unlink_label(src, dst, label),
            )
        })
    }

    pub fn update_payload(&mut self, id: NodeId, payload: serde_json::Value) -> Result<()> {
        Self::write_operation(|write| {
            let _operation = self.enter_operation()?;
            self.require_write_access("update_payload")?;
            reject_hook_reentrant_access(&self.memtable)?;
            lock_or_recover(&self.wal).ensure_writable()?;
            write.phase = WritePhase::Validation;
            self.admit_payload(&payload)?;
            let payload_str = payload.to_string();
            if payload_str.len() > 8 * 1024 * 1024 {
                return Err(crate::error::TriviumError::PayloadTooLarge {
                    size_bytes: payload_str.len(),
                    max_bytes: 8 * 1024 * 1024,
                });
            }

            self.ensure_incremental_memory_budget(payload_str.len().saturating_add(128))?;
            {
                let mut mt = write_or_recover(&self.memtable);
                mt.validate_update_payload(id)?;
                mt.ensure_additional_memory(
                    self.memory_limit,
                    mt.payload_write_bytes(&payload, payload_str.len(), id)?,
                )?;
                mt.validate_unique_changes([(id, Some(&payload))])?;
                self.apply_wal_entry(
                    &mut mt,
                    WalEntry::UpdatePayload::<T> {
                        id,
                        payload: payload_str,
                    },
                    write,
                    |mt| mt.update_payload(id, payload),
                )?;
            }
            Ok(())
        })
    }

    /// 部分更新节点的 Payload（$set / $inc / $unset）
    ///
    /// 与 `update_payload` 的全量替换不同，只修改指定字段，其他字段保持不变。
    ///
    /// # 示例
    /// ```rust,ignore
    /// // 设置字段
    /// db.patch_payload(id, serde_json::json!({"$set": {"name": "Alice"}}))?;
    /// // 递增计数器
    /// db.patch_payload(id, serde_json::json!({"$inc": {"visits": 1}}))?;
    /// // 删除字段
    /// db.patch_payload(id, serde_json::json!({"$unset": {"old_field": true}}))?;
    /// ```
    pub fn patch_payload(&mut self, id: NodeId, patch: serde_json::Value) -> Result<()> {
        Self::write_operation(|write| {
            self.require_write_access("patch_payload")?;
            let _operation = self.enter_operation()?;
            reject_hook_reentrant_access(&self.memtable)?;
            lock_or_recover(&self.wal).ensure_writable()?;
            write.phase = WritePhase::Validation;
            self.admit_payload(&patch)?;
            let (_old_payload_workspace, final_payload) = {
                let mt = read_or_recover(&self.memtable);
                let workspace = mt.reserve_instance_workspace(mt.payload_query_peak(id)?)?;
                (workspace, mt.preview_patch_payload(id, &patch)?)
            };

            self.admit_payload(&final_payload)?;

            let payload_str = final_payload.to_string();
            if payload_str.len() > 8 * 1024 * 1024 {
                return Err(crate::error::TriviumError::PayloadTooLarge {
                    size_bytes: payload_str.len(),
                    max_bytes: 8 * 1024 * 1024,
                });
            }
            {
                let mut mt = write_or_recover(&self.memtable);
                mt.validate_update_payload(id)?;
                mt.ensure_additional_memory(
                    self.memory_limit,
                    mt.payload_write_bytes(&final_payload, payload_str.len(), id)?,
                )?;
                mt.validate_unique_changes([(id, Some(&final_payload))])?;
                self.apply_wal_entry(
                    &mut mt,
                    WalEntry::UpdatePayload::<T> {
                        id,
                        payload: payload_str,
                    },
                    write,
                    |mt| mt.update_payload(id, final_payload),
                )?;
            }
            Ok(())
        })
    }

    pub fn update_vector(&self, id: NodeId, vector: &[T]) -> Result<()> {
        Self::write_operation(|write| {
            self.require_write_access("update_vector")?;
            let _operation = self.enter_operation()?;
            reject_hook_reentrant_access(&self.memtable)?;
            lock_or_recover(&self.wal).ensure_writable()?;
            write.phase = WritePhase::Validation;
            self.ensure_incremental_memory_budget(
                vector
                    .len()
                    .saturating_mul(std::mem::size_of::<T>())
                    .saturating_add(128),
            )?;
            #[cfg(feature = "test-hooks")]
            crate::test_hooks::hit(
                crate::test_hooks::ConcurrencyPoint::BeforeUpdateVectorWriteLock,
            );
            {
                let mut mt = write_or_recover(&self.memtable);
                #[cfg(feature = "test-hooks")]
                crate::test_hooks::hit(
                    crate::test_hooks::ConcurrencyPoint::UpdateVectorWriteLockAcquired,
                );
                mt.validate_update_vector(id, vector)?;
                self.apply_wal_entry(
                    &mut mt,
                    WalEntry::UpdateVector::<T> {
                        id,
                        vector: vector.to_vec(),
                    },
                    write,
                    |mt| mt.update_vector(id, vector),
                )?;
            }
            Ok(())
        })
    }

    // ════════════════════════════════════════════════════════
    //  社区聚类
    // ════════════════════════════════════════════════════════

    /// 基于内存图谱进行 Leiden/Louvain 近似快速聚类（无锁设计）
    pub fn leiden_cluster(
        &self,
        min_community_size: usize,
        max_iterations: Option<usize>,
        with_centroids: Option<bool>,
    ) -> Result<crate::graph::leiden::LeidenResult> {
        let _operation = self.enter_operation()?;
        let config = crate::graph::leiden::LeidenConfig {
            min_community_size,
            max_iterations: max_iterations.unwrap_or(15),
            compute_centroids: with_centroids.unwrap_or(true),
        };

        // 拓扑与向量从同一读视图采样，工作区持有到质心结果完成。
        let (snapshot, vectors, dim, _workspace) = {
            let mt = read_or_recover(&self.memtable);
            let nodes = mt.node_count();
            let vector_bytes = if config.compute_centroids {
                nodes
                    .saturating_mul(mt.dim())
                    .saturating_mul(std::mem::size_of::<T>() + std::mem::size_of::<f32>())
            } else {
                0
            };
            let bytes = nodes
                .saturating_mul(384)
                .saturating_add(mt.edge_count().saturating_mul(192))
                .saturating_add(vector_bytes);
            let workspace = mt.reserve_request_workspace(self.memory_limit, bytes)?;
            let node_ids = mt.all_node_ids();
            let mut edges = std::collections::HashMap::new();
            let mut vectors = std::collections::HashMap::new();
            for &id in &node_ids {
                crate::request::check_current()?;
                if let Some(e) = mt.get_edges(id) {
                    edges.insert(
                        id,
                        e.iter().map(|edge| (edge.target_id, edge.weight)).collect(),
                    );
                }
                if config.compute_centroids
                    && let Some(vector) = mt.get_vector(id)
                {
                    vectors.insert(id, vector.to_vec());
                }
            }
            (
                crate::graph::leiden::AdjacencySnapshot { edges, node_ids },
                vectors,
                mt.dim(),
                workspace,
            )
        };
        let control = crate::request::control().unwrap_or_default();
        let mut result = self
            .resource_runtime
            .pool(self.resource_runtime.parallelism())?
            .install(|| {
                crate::graph::leiden::run_leiden_controlled(&snapshot, &config, &control)
            })?;
        if config.compute_centroids {
            crate::graph::leiden::compute_centroids_checked(&mut result, &vectors, dim, &|| {
                control.check()
            })?;
        }
        control.check()?;
        Ok(result)
    }

    // ════════════════════════════════════════════════════════
    //  读操作 / 文本索引
    // ════════════════════════════════════════════════════════

    pub fn index_keyword(&mut self, id: NodeId, keyword: &str) -> Result<()> {
        Self::write_operation(|write| {
            self.require_write_access("index_keyword")?;
            let _operation = self.enter_operation()?;
            lock_or_recover(&self.wal).ensure_writable()?;
            write.phase = WritePhase::Validation;
            if keyword.is_empty() {
                return Err(TriviumError::InvalidInput(
                    "关键词不能为空 (Keyword cannot be empty)".into(),
                ));
            }
            let mut mt = write_or_recover(&self.memtable);
            mt.validate_update_payload(id)?;
            mt.prepare_text_index()?;
            let _workspace = mt.reserve_text_update(keyword)?;
            mt.index_keyword(id, keyword);
            Ok(())
        })
    }

    pub fn index_text(&mut self, id: NodeId, text: &str) -> Result<()> {
        Self::write_operation(|write| {
            self.require_write_access("index_text")?;
            let _operation = self.enter_operation()?;
            lock_or_recover(&self.wal).ensure_writable()?;
            write.phase = WritePhase::Validation;
            let mut mt = write_or_recover(&self.memtable);
            mt.validate_update_payload(id)?;
            mt.prepare_text_index()?;
            let _workspace = mt.reserve_text_update(text)?;
            mt.index_text(id, text);
            Ok(())
        })
    }

    pub fn build_text_index(&mut self) -> Result<()> {
        Self::write_operation(|write| {
            self.require_write_access("build_text_index")?;
            let _operation = self.enter_operation()?;
            lock_or_recover(&self.wal).ensure_writable()?;
            write.phase = WritePhase::Validation;
            let mut mt = write_or_recover(&self.memtable);
            mt.build_text_index()
        })
    }

    /// 根据提供的完整正文与关键词集合重建文本索引，成功后通过 flush 或 close 持久化。
    pub fn rebuild_text_index(
        &mut self,
        documents: &[crate::index::text::TextIndexDocument],
    ) -> Result<()> {
        Self::write_operation(|write| {
            self.require_write_access("rebuild_text_index")?;
            let _operation = self.enter_maintenance_operation()?;
            lock_or_recover(&self.wal).ensure_writable()?;
            write.phase = WritePhase::Validation;
            write_or_recover(&self.memtable).rebuild_text_index(documents)
        })
    }

    pub fn get_payload(&self, id: NodeId) -> Result<Option<serde_json::Value>> {
        self.read_operation(|| {
            let mt = read_or_recover(&self.memtable);
            if !mt.contains(id) {
                return Ok(None);
            }
            let _workspace = mt.reserve_instance_workspace(mt.payload_query_peak(id)?)?;
            mt.try_get_payload(id)
                .map(|payload| payload.map(|payload| (*payload).clone()))
        })?
    }

    pub fn get_edges(&self, id: NodeId) -> Result<Vec<crate::node::Edge>> {
        self.read_operation(|| {
            let mt = read_or_recover(&self.memtable);
            let edges = mt.get_edges(id).unwrap_or_default();
            if edges.is_empty() {
                return Ok(Vec::new());
            }
            let _workspace = mt.reserve_instance_workspace(edge_clone_bytes(edges))?;
            Ok(edges.to_vec())
        })?
    }

    /// 在同一读视图中按来源、目标、标签分页，仅为返回页复制边元数据。
    pub fn edge_page(
        &self,
        id: NodeId,
        direction: crate::graph::reachability::ReachabilityDirection,
        label: Option<&str>,
        offset: usize,
        limit: usize,
    ) -> Result<(Vec<crate::graph::reachability::SubgraphEdge>, usize)> {
        use crate::graph::reachability::{ReachabilityDirection, SubgraphEdge};
        let _operation = self.enter_operation()?;
        let mt = read_or_recover(&self.memtable);
        if !mt.contains(id) {
            return Err(TriviumError::NodeNotFound(id));
        }
        let mut page = Vec::new();
        let mut total = 0usize;
        let mut workspace = mt.reserve_instance_workspace(0)?;
        let mut visit = |source, outgoing: bool| -> Result<()> {
            crate::request::check_current()?;
            let edges = mt.get_edges(source).unwrap_or_default();
            // 邻接表按目标和标签排序，入边只需访问该目标的连续区间。
            let edges = if outgoing {
                edges
            } else {
                let first = edges.partition_point(|edge| edge.target_id < id);
                let last = edges.partition_point(|edge| edge.target_id <= id);
                &edges[first..last]
            };
            for edge in edges {
                crate::request::check_current()?;
                if label.is_some_and(|expected| expected != edge.label) {
                    continue;
                }
                if total >= offset && page.len() < limit {
                    let bytes = workspace
                        .bytes()
                        .saturating_add(std::mem::size_of::<SubgraphEdge>() * 4)
                        .saturating_add(edge.clone_heap_bytes());
                    mt.resize_instance_workspace(&mut workspace, bytes)?;
                    page.push(SubgraphEdge {
                        source_id: source,
                        target_id: edge.target_id,
                        label: edge.label.clone(),
                        weight: edge.weight,
                        metadata: edge.metadata.clone(),
                    });
                }
                total += 1;
            }
            Ok(())
        };
        let sources = mt.get_incoming_sources(id);
        let split = sources.partition_point(|source| *source < id);
        if direction != ReachabilityDirection::Outgoing {
            for &source in &sources[..split] {
                visit(source, false)?;
            }
        }
        if direction != ReachabilityDirection::Incoming {
            visit(id, true)?;
        }
        if direction != ReachabilityDirection::Outgoing {
            for &source in &sources[split..] {
                if source != id || direction == ReachabilityDirection::Incoming {
                    visit(source, false)?;
                }
            }
        }
        Ok((page, total))
    }

    pub fn get_incoming_edges(
        &self,
        id: NodeId,
        label: Option<&str>,
    ) -> Result<Vec<crate::node::IncomingEdge>> {
        self.read_operation(|| {
            let mt = read_or_recover(&self.memtable);
            let bytes = mt
                .incoming_edge_refs(id, label)
                .try_fold(0usize, |total, (_, edge)| {
                    crate::request::check_current()?;
                    Ok::<_, TriviumError>(
                        total
                            .saturating_add(std::mem::size_of::<crate::node::IncomingEdge>() * 2)
                            .saturating_add(edge.clone_heap_bytes()),
                    )
                })?;
            if bytes == 0 {
                return Ok(Vec::new());
            }
            let _workspace = mt.reserve_instance_workspace(bytes)?;
            Ok(mt.get_incoming_edges(id, label))
        })?
    }

    pub fn get_all_ids(&self) -> Result<Vec<NodeId>> {
        self.all_node_ids()
    }

    // ════════════════════════════════════════════════════════
    //  检索（委托给 pipeline 子模块）
    // ════════════════════════════════════════════════════════

    pub fn search(
        &self,
        query_vector: &[T],
        top_k: usize,
        expand_depth: usize,
        min_score: f32,
    ) -> Result<Vec<SearchHit>> {
        let _operation = self.enter_operation()?;
        let config = SearchConfig {
            top_k,
            expand_depth,
            min_score,
            enable_advanced_pipeline: false,
            ..Default::default()
        };
        self.search_hybrid(None, Some(query_vector), &config)
    }

    pub fn search_batch(
        &self,
        query_vectors: &[Vec<T>],
        search_config: &SearchConfig,
        batch_config: &BatchSearchConfig,
    ) -> Result<Vec<Vec<SearchHit>>> {
        self.search_batch_with_workspace(query_vectors, search_config, batch_config)
            .map(|(hits, _)| hits)
    }

    pub(crate) fn search_batch_with_workspace(
        &self,
        query_vectors: &[Vec<T>],
        search_config: &SearchConfig,
        batch_config: &BatchSearchConfig,
    ) -> Result<(Vec<Vec<SearchHit>>, crate::resources::RequestWorkspace)> {
        let _operation = self.enter_operation()?;
        self.require_reader_determinism(search_config)?;
        self.search_handle()
            .search_batch_with_workspace(query_vectors, search_config, batch_config)
    }

    pub(crate) fn search_handle(&self) -> SearchHandle<T> {
        SearchHandle {
            memtable: Arc::clone(&self.memtable),
            wal: Arc::clone(&self.wal),
            db_path: self.db_path.clone(),
            storage_mode: self.storage_mode,
            access_mode: self.access_mode,
            resource_runtime: self.resource_runtime.clone(),
            hook: Arc::clone(&self.hook),
            quiver_builds: Arc::clone(&self.quiver_builds),
            lifecycle: Arc::clone(&self.lifecycle),
            _file_lock: Arc::clone(&self._lock_file),
        }
    }

    /// 批量返回命中 ID，保持查询顺序及每条查询的排序。
    pub fn search_ids_batch(
        &self,
        query_vectors: &[Vec<T>],
        search_config: &SearchConfig,
        batch_config: &BatchSearchConfig,
    ) -> Result<Vec<Vec<NodeId>>> {
        self.search_ids_batch_with_workspace(query_vectors, search_config, batch_config)
            .map(|(ids, _)| ids)
    }

    pub(crate) fn search_ids_batch_with_workspace(
        &self,
        query_vectors: &[Vec<T>],
        search_config: &SearchConfig,
        batch_config: &BatchSearchConfig,
    ) -> Result<(Vec<Vec<NodeId>>, crate::resources::RequestWorkspace)> {
        let _operation = self.enter_operation()?;
        self.require_reader_determinism(search_config)?;
        self.search_handle().search_ids_batch_with_workspace(
            query_vectors,
            search_config,
            batch_config,
        )
    }

    pub fn search_exact(&self, query_vector: &[T], top_k: usize) -> Result<Vec<SearchHit>> {
        let _operation = self.enter_operation()?;
        crate::index::exact::search(&read_or_recover(&self.memtable), query_vector, top_k)
    }

    /// 在给定节点中精确评分，只读取向量，按分数降序、节点 ID 升序返回。
    pub fn search_candidates(
        &self,
        query: &[T],
        ids: &[NodeId],
        config: &crate::CandidateSearchConfig,
    ) -> Result<Vec<crate::CandidateHit>> {
        let _operation = self.enter_operation()?;
        crate::index::exact::search_candidates_metered(
            &read_or_recover(&self.memtable),
            query,
            ids,
            config,
            || Ok(()),
        )
    }

    /// 先按业务组挑选最佳片段，再按分数降序、组 ID 升序返回前 K 组。
    pub fn search_grouped_candidates(
        &self,
        query: &[T],
        groups: &[crate::CandidateGroup],
        config: &crate::CandidateSearchConfig,
    ) -> Result<Vec<crate::GroupedCandidateHit>> {
        let _operation = self.enter_operation()?;
        crate::index::exact::search_grouped_candidates_metered(
            &read_or_recover(&self.memtable),
            query,
            groups,
            config,
            || Ok(()),
        )
    }

    pub fn search_advanced(
        &self,
        query_vector: &[T],
        config: &SearchConfig,
    ) -> Result<Vec<SearchHit>> {
        let _operation = self.enter_operation()?;
        self.search_hybrid(None, Some(query_vector), config)
    }

    /// 只返回命中 ID。纯向量路径可跳过结果 Payload 的读取。
    pub fn search_ids(&self, query_vector: &[T], config: &SearchConfig) -> Result<Vec<NodeId>> {
        self.search_hybrid_impl(None, Some(query_vector), config, None, false)
            .map(|hits| hits.into_iter().map(|hit| hit.id).collect())
    }

    /// 带 Hook 上下文的混合检索（完整版）
    ///
    /// 与 `search_hybrid` 相同，但额外返回 `HookContext`，
    /// 开发者可以从中读取 Hook 各阶段注入的自定义数据和计时统计。
    pub fn search_hybrid_with_context(
        &self,
        query_text: Option<&str>,
        query_vector: Option<&[T]>,
        config: &SearchConfig,
    ) -> Result<(Vec<SearchHit>, HookContext)> {
        self.require_reader_determinism(config)?;
        let _operation = self.enter_operation()?;
        #[cfg(feature = "test-hooks")]
        if config.enable_refractory_fatigue {
            crate::test_hooks::hit(crate::test_hooks::ConcurrencyPoint::BeforeStatefulSearchLock);
        }
        let _stateful_guard = config
            .enable_refractory_fatigue
            .then(|| lock_or_recover(&self.stateful_search));
        #[cfg(feature = "test-hooks")]
        if _stateful_guard.is_some() {
            crate::test_hooks::hit(crate::test_hooks::ConcurrencyPoint::StatefulSearchEntered);
        }
        let mut ctx = HookContext::new();
        let results = pipeline::execute_pipeline_with_limit(
            &self.memtable,
            &self.quiver_builds,
            self.memory_limit,
            || self.prepare_quiver_rerank(false),
            &self.hook(),
            query_text,
            query_vector,
            config,
            Some(&mut ctx),
            None,
            true,
        )?;
        Ok((results.combined_hits, ctx))
    }

    /// 全能混合检索核心引擎 (Hybrid Advanced Pipeline)
    ///
    /// 包含文本稀疏索引 + 稠密连续向量空间 + 图谱数学约束的真正完全体检索引擎。
    /// 具体实现委托给 `pipeline::execute_pipeline`。
    pub fn search_hybrid(
        &self,
        query_text: Option<&str>,
        query_vector: Option<&[T]>,
        config: &SearchConfig,
    ) -> Result<Vec<SearchHit>> {
        self.search_hybrid_impl(query_text, query_vector, config, None, true)
    }

    /// 以 alpha 和 1-alpha 融合向量与文本排名。端点只使用对应的召回来源。
    pub fn search_hybrid_weighted(
        &self,
        query_text: &str,
        query_vector: &[T],
        config: &SearchConfig,
        alpha: f64,
    ) -> Result<Vec<SearchHit>> {
        if !(0.0..=1.0).contains(&alpha) {
            return Err(TriviumError::InvalidInput(
                "hybrid_alpha 必须在 [0, 1] 内 (hybrid_alpha must be in [0, 1])".into(),
            )
            .at_field("hybrid_alpha"));
        }
        let mut config = config.clone();
        config.enable_text_hybrid_search = alpha < 1.0;
        self.search_hybrid_impl(
            Some(query_text),
            Some(query_vector),
            &config,
            Some(alpha),
            true,
        )
    }

    fn search_hybrid_impl(
        &self,
        query_text: Option<&str>,
        query_vector: Option<&[T]>,
        config: &SearchConfig,
        alpha: Option<f64>,
        include_payload: bool,
    ) -> Result<Vec<SearchHit>> {
        self.require_reader_determinism(config)?;
        let _operation = self.enter_operation()?;
        #[cfg(feature = "test-hooks")]
        if config.enable_refractory_fatigue {
            crate::test_hooks::hit(crate::test_hooks::ConcurrencyPoint::BeforeStatefulSearchLock);
        }
        let _stateful_guard = config
            .enable_refractory_fatigue
            .then(|| lock_or_recover(&self.stateful_search));
        #[cfg(feature = "test-hooks")]
        if _stateful_guard.is_some() {
            crate::test_hooks::hit(crate::test_hooks::ConcurrencyPoint::StatefulSearchEntered);
        }
        pipeline::execute_pipeline_with_limit(
            &self.memtable,
            &self.quiver_builds,
            self.memory_limit,
            || self.prepare_quiver_rerank(false),
            &self.hook(),
            query_text,
            query_vector,
            config,
            None,
            alpha,
            include_payload,
        )
        .map(|output| output.combined_hits)
    }

    pub fn search_hybrid_grouped(
        &self,
        query_text: Option<&str>,
        query_vector: Option<&[T]>,
        config: &SearchConfig,
    ) -> Result<crate::node::GroupedSearchResult> {
        self.require_reader_determinism(config)?;
        let _operation = self.enter_operation()?;
        let _stateful_guard = config
            .enable_refractory_fatigue
            .then(|| lock_or_recover(&self.stateful_search));
        pipeline::execute_pipeline_with_limit(
            &self.memtable,
            &self.quiver_builds,
            self.memory_limit,
            || self.prepare_quiver_rerank(false),
            &self.hook(),
            query_text,
            query_vector,
            config,
            None,
            None,
            true,
        )
        .map(|output| crate::node::GroupedSearchResult {
            semantic_hits: output.semantic_hits.unwrap_or(output.combined_hits),
            graph_hits: output.graph_hits,
        })
    }

    // ════════════════════════════════════════════════════════
    //  节点查询
    // ════════════════════════════════════════════════════════

    pub fn get(&self, id: NodeId) -> Result<Option<crate::node::NodeView<T>>> {
        self.read_operation(|| {
            let mt = read_or_recover(&self.memtable);
            if !mt.contains(id) {
                return Ok(None);
            }
            let edges = mt.get_edges(id).unwrap_or_default();
            let bytes = mt
                .payload_query_peak(id)?
                .saturating_add(mt.dim().saturating_mul(std::mem::size_of::<T>()))
                .saturating_add(edge_clone_bytes(edges));
            let _workspace = mt.reserve_instance_workspace(bytes)?;
            let Some(payload) = mt.try_get_payload(id)? else {
                return Ok(None);
            };
            let vector = mt
                .get_vector(id)
                .ok_or_else(|| {
                    TriviumError::CorruptedFile("节点缺少向量 (Node vector is missing)".into())
                })?
                .to_vec();
            let edges = edges.to_vec();
            Ok(Some(crate::node::NodeView {
                id,
                vector,
                payload: (*payload).clone(),
                edges,
            }))
        })?
    }

    pub fn neighbors_with_labels(
        &self,
        id: NodeId,
        depth: usize,
        labels: Option<&[String]>,
    ) -> Result<Vec<NodeId>> {
        self.read_operation(|| -> Result<Vec<NodeId>> {
            use std::collections::{HashMap, VecDeque};
            let mt = read_or_recover(&self.memtable);
            if !mt.contains(id) || depth == 0 {
                return Ok(Vec::new());
            }
            let bytes = 4usize
                .checked_mul(192)
                .and_then(|bytes| bytes.checked_add(256))
                .ok_or_else(|| TriviumError::CapacityAllocationFailed {
                    reason: "邻域工作区估算溢出 (Neighborhood workspace estimate overflowed)"
                        .into(),
                })?;
            let mut workspace = mt.reserve_instance_workspace(bytes)?;
            let resident = if self.memory_limit == 0 { 0 } else { mt.resident_memory_bytes() };
            let mut distances = HashMap::new();
            let mut queue = VecDeque::new();
            distances.insert(id, 0usize);
            queue.push_back(id);
            while let Some(current) = queue.pop_front() {
                crate::request::check_current()?;
                let current_depth = distances[&current];
                if current_depth >= depth {
                    continue;
                }
                if let Some(edges) = mt.get_edges(current) {
                    #[cfg(feature="test-hooks")]
                    crate::test_hooks::hit(crate::test_hooks::ConcurrencyPoint::NeighborhoodEdges);
                    for edge in edges {
                        crate::request::check_current()?;
                        if labels.is_some_and(|allowed| {
                            !allowed.iter().any(|label| label == &edge.label)
                        }) {
                            continue;
                        }
                        if distances.contains_key(&edge.target_id) {
                            continue;
                        }
                        // 取得新增节点额度后才允许哈希表扩容。
                        let bytes = distances.len().saturating_add(1).max(4)
                            .checked_mul(192)
                            .and_then(|bytes| bytes.checked_add(256))
                            .ok_or_else(|| TriviumError::CapacityAllocationFailed {
                                reason: "邻域工作区估算溢出 (Neighborhood workspace estimate overflowed)"
                                    .into(),
                            })?;
                        workspace.resize_result(bytes, resident, self.memory_limit)?;
                        distances.insert(edge.target_id, current_depth + 1);
                        queue.push_back(edge.target_id);
                    }
                }
            }
            crate::request::check_current()?;
            distances.remove(&id);
            let mut result: Vec<(usize, NodeId)> = distances
                .into_iter()
                .map(|(node_id, distance)| (distance, node_id))
                .collect();
            result.sort_unstable();
            crate::request::check_current()?;
            Ok(result.into_iter().map(|(_, node_id)| node_id).collect())
        })?
    }

    pub fn neighbors(&self, id: NodeId, depth: usize) -> Result<Vec<NodeId>> {
        self.neighbors_with_labels(id, depth, None)
    }

    pub fn reachable(
        &self,
        id: NodeId,
        config: &crate::graph::reachability::ReachabilityConfig,
    ) -> Result<Vec<crate::graph::reachability::ReachabilityResult>> {
        let _operation = self.enter_operation()?;
        crate::graph::reachability::traverse(&read_or_recover(&self.memtable), id, config)
    }

    pub fn reachable_detailed(
        &self,
        id: NodeId,
        config: &crate::graph::reachability::ReachabilityConfig,
    ) -> Result<crate::graph::reachability::ReachabilityOutput> {
        let _operation = self.enter_operation()?;
        crate::graph::reachability::traverse_detailed(&read_or_recover(&self.memtable), id, config)
    }

    /// 在默认图沿出边查找到目标的最短路径，保留逐跳边事实。
    pub fn shortest_path_detailed(
        &self,
        source: NodeId,
        target: NodeId,
        max_depth: usize,
        label: Option<String>,
    ) -> Result<crate::graph::reachability::ReachabilityOutput> {
        let _operation = self.enter_operation()?;
        crate::graph::reachability::shortest_detailed(
            &read_or_recover(&self.memtable),
            source,
            target,
            max_depth,
            label,
        )
    }

    pub fn query_subgraph(
        &self,
        id: NodeId,
        config: &crate::graph::reachability::ReachabilityConfig,
    ) -> Result<crate::graph::reachability::SubgraphResult> {
        let _operation = self.enter_operation()?;
        crate::graph::reachability::query_subgraph(&read_or_recover(&self.memtable), id, config)
    }

    pub fn index_memory_stats(&self) -> crate::observability::IndexMemoryStats {
        read_or_recover(&self.memtable).index_memory_stats()
    }

    pub fn payload_memory_stats(&self) -> crate::observability::PayloadMemoryStats {
        read_or_recover(&self.memtable).payload_memory_stats()
    }

    pub fn storage_write_stats(&self) -> crate::observability::StorageWriteStats {
        let wal = lock_or_recover(&self.wal);
        crate::observability::StorageWriteStats {
            wal_bytes: wal.cumulative_written_bytes(),
            sidecar_bytes: self.published_bytes.index.load(Ordering::Relaxed),
            checkpoint_bytes: self.published_bytes.checkpoint.load(Ordering::Relaxed),
            temporary_spill_bytes: 0,
            logical_bytes: wal.cumulative_logical_bytes(),
        }
    }

    pub fn search_graph_first(
        &self,
        query: &[T],
        anchor_ids: &[NodeId],
        top_k: usize,
        max_anchor_nodes: usize,
    ) -> Result<Vec<SearchHit>> {
        let _operation = self.enter_operation()?;
        let mt = read_or_recover(&self.memtable);
        let request = crate::request::current();
        self.resource_runtime
            .pool(self.resource_runtime.parallelism())?
            .install(|| {
                let _scope = request
                    .as_ref()
                    .map(crate::request::RequestContext::enter)
                    .transpose()?;
                crate::request::check_current()?;
                crate::graph::constrained::rank_within(
                    &mt,
                    query,
                    anchor_ids,
                    top_k,
                    max_anchor_nodes,
                )
            })
    }

    // ════════════════════════════════════════════════════════
    //  属性二级索引管理
    // ════════════════════════════════════════════════════════

    pub fn indexed_lookup(
        &self,
        equalities: &[(String, serde_json::Value)],
        max_results: usize,
    ) -> Result<Vec<NodeId>> {
        let _operation = self.enter_operation()?;
        if equalities.is_empty() {
            return Err(TriviumError::InvalidInput(
                "索引等值查询至少需要一个字段 (Indexed equality lookup requires at least one field)"
                    .into(),
            ).at_field("equalities"));
        }
        if max_results == 0 || max_results > 1_000_000 {
            return Err(TriviumError::InvalidInput(
                "索引等值查询 max_results 必须在 1..=1000000 (max_results must be within 1..=1000000)"
                    .into(),
            ).at_field("max_results"));
        }
        let mt = read_or_recover(&self.memtable);
        mt.ensure_readable()?;
        use crate::index::property::PropertyPosting;
        let indexes = mt.property_indexes();
        let bytes = equalities
            .len()
            .saturating_mul(size_of::<PropertyPosting>());
        let mut workspace = mt.reserve_instance_workspace(bytes)?;
        let mut postings = Vec::with_capacity(equalities.len());
        for (field, value) in equalities {
            crate::request::check_current()?;
            if let Some(posting) = mt.property_posting(field, value) {
                postings.push(posting);
            } else if let Some(bitmap) = indexes.bitmap_posting(field, value) {
                let Some(bitmap) = bitmap else {
                    return Ok(Vec::new());
                };
                postings.push(PropertyPosting::Bitmap(bitmap));
            }
        }
        postings.sort_unstable_by_key(PropertyPosting::len);
        let mut result = Vec::new();
        let mut verify = |id| -> Result<()> {
            crate::request::check_current()?;
            if mt.payload_matches(id, |payload| {
                equalities.iter().all(|(k, v)| payload.get(k) == Some(v))
            })? {
                push_property_match(&mt, &mut workspace, &mut result, id, max_results)?;
            }
            Ok(())
        };
        if let Some((first, rest)) = postings.split_first() {
            'candidates: for id in first.ids() {
                crate::request::check_current()?;
                for posting in rest {
                    crate::request::check_current()?;
                    if !posting.contains(id) {
                        continue 'candidates;
                    }
                }
                verify(id)?;
            }
        } else if indexes
            .visit_composite_ids(equalities, &mut verify)?
            .is_none()
        {
            return Err(TriviumError::InvalidInput("等值查询没有可用属性索引，已拒绝全扫描 (No usable property index; full scan rejected)".into()));
        }
        result.sort_unstable();
        Ok(result)
    }

    pub fn create_ngram_index(&mut self, field: &str) -> Result<()> {
        self.change_property_index("create_ngram_index", |mt| {
            if field.is_empty() {
                return Err(TriviumError::InvalidInput(
                    "N-gram 索引字段不能为空 (N-gram index field cannot be empty)".into(),
                ));
            }
            mt.build_property_index(
                crate::index::property::PropertyIndexKind::Ngram,
                &[field.to_owned()],
                false,
                self.memory_limit,
            )?;
            Ok(false)
        })
    }

    pub fn drop_ngram_index(&mut self, field: &str) -> Result<()> {
        self.change_property_index("drop_ngram_index", |mt| {
            mt.drop_ngram_property_index(field);
            Ok(false)
        })
    }

    pub fn substring_lookup(
        &self,
        field: &str,
        needle: &str,
        max_results: usize,
    ) -> Result<Vec<NodeId>> {
        let _operation = self.enter_operation()?;
        if field.is_empty() {
            return Err(TriviumError::InvalidInput(
                "子串查询字段不能为空 (Substring lookup field must be non-empty)".into(),
            )
            .at_field("field"));
        }
        if needle.is_empty() {
            return Err(TriviumError::InvalidInput(
                "子串查询内容不能为空 (Substring lookup needle must be non-empty)".into(),
            )
            .at_field("needle"));
        }
        if max_results == 0 || max_results > 1_000_000 {
            return Err(TriviumError::InvalidInput(
                "子串查询数量必须在 1..=1000000 (Substring lookup limit must be within 1..=1000000)".into(),
            ).at_field("max_results"));
        }
        let mt = read_or_recover(&self.memtable);
        mt.ensure_readable()?;
        let _cursors =
            mt.reserve_instance_workspace(crate::index::property::ngram_cursor_bytes(needle)?)?;
        let candidates = mt.property_indexes()
            .ngram_candidates(field, needle)?
            .ok_or_else(|| {
                TriviumError::InvalidInput(
                    "字段没有 N-gram 索引，已拒绝全扫描 (Field has no N-gram index; full scan rejected)"
                        .into(),
                )
            })?;
        verified_property_matches(&mt, candidates, max_results, |payload| {
            payload
                .get(field)
                .and_then(serde_json::Value::as_str)
                .is_some_and(|text| text.contains(needle))
        })
    }

    pub fn create_unique_index(&mut self, field: &str) -> Result<()> {
        self.change_property_index("create_unique_index", |mt| {
            if field.is_empty() {
                return Err(TriviumError::InvalidInput(
                    "唯一索引字段不能为空 (Unique index field cannot be empty)".into(),
                ));
            }
            mt.build_property_index(
                crate::index::property::PropertyIndexKind::Hash,
                &[field.to_owned()],
                true,
                self.memory_limit,
            )?;
            Ok(true)
        })
    }

    pub fn create_unique_composite_index(&mut self, fields: &[String]) -> Result<()> {
        self.change_property_index("create_unique_composite_index", |mt| {
            mt.build_property_index(
                crate::index::property::PropertyIndexKind::Composite,
                fields,
                true,
                self.memory_limit,
            )?;
            Ok(true)
        })
    }

    pub fn list_unique_indexes(&self) -> Result<Vec<Vec<String>>> {
        self.read_operation(|| read_or_recover(&self.memtable).unique_index_definitions())
    }

    /// 创建属性索引：对指定 payload 字段建立倒排索引，加速 MATCH/FIND 查询
    ///
    /// ```ignore
    /// db.create_index("name");   // 之后 MATCH (a {name: "Alice"}) 将使用 O(1) 索引
    /// db.create_index("type");   // FIND {type: "event"} 同样受益
    /// ```
    pub fn create_index(&mut self, field: &str) -> Result<()> {
        self.change_property_index("create_index", |mt| {
            mt.build_property_index(
                crate::index::property::PropertyIndexKind::Hash,
                &[field.to_owned()],
                false,
                self.memory_limit,
            )?;
            Ok(false)
        })
    }

    pub fn create_composite_index(&mut self, fields: &[String]) -> Result<()> {
        self.change_property_index("create_composite_index", |mt| {
            if fields.len() < 2 {
                return Err(TriviumError::InvalidInput(
                    "复合索引至少需要两个字段 (Composite index requires at least two fields)"
                        .into(),
                ));
            }
            mt.build_property_index(
                crate::index::property::PropertyIndexKind::Composite,
                fields,
                false,
                self.memory_limit,
            )?;
            Ok(false)
        })
    }

    pub fn create_bitmap_index(&mut self, field: &str) -> Result<()> {
        self.change_property_index("create_bitmap_index", |mt| {
            mt.build_property_index(
                crate::index::property::PropertyIndexKind::Bitmap,
                &[field.to_owned()],
                false,
                self.memory_limit,
            )?;
            Ok(false)
        })
    }

    pub fn drop_composite_index(&mut self, fields: &[String]) -> Result<()> {
        self.change_property_index("drop_composite_index", |mt| {
            let was_unique = mt
                .unique_index_definitions()
                .iter()
                .any(|definition| definition == fields);
            mt.drop_composite_property_index(fields);
            Ok(was_unique)
        })
    }

    pub fn drop_bitmap_index(&mut self, field: &str) -> Result<()> {
        self.change_property_index("drop_bitmap_index", |mt| {
            mt.drop_bitmap_property_index(field);
            Ok(false)
        })
    }

    pub fn create_ordered_index(&mut self, field: &str) -> Result<()> {
        self.change_property_index("create_ordered_index", |mt| {
            mt.build_property_index(
                crate::index::property::PropertyIndexKind::Ordered,
                &[field.to_owned()],
                false,
                self.memory_limit,
            )?;
            Ok(false)
        })
    }

    pub fn drop_ordered_index(&mut self, field: &str) -> Result<()> {
        self.change_property_index("drop_ordered_index", |mt| {
            mt.drop_ordered_property_index(field);
            Ok(false)
        })
    }

    /// 删除属性索引
    pub fn drop_index(&mut self, field: &str) -> Result<()> {
        self.change_property_index("drop_index", |mt| {
            let was_unique = mt
                .unique_index_definitions()
                .iter()
                .any(|definition| definition.as_slice() == [field]);
            mt.drop_property_index(field);
            Ok(was_unique)
        })
    }

    /// 属性索引共享准入；约束变更在同一写锁下发布，失败后由重开恢复。
    fn change_property_index(
        &self,
        operation: &'static str,
        change: impl FnOnce(&mut MemTable<T>) -> Result<bool>,
    ) -> Result<()> {
        Self::write_operation(|write| {
            let _operation = self.enter_operation()?;
            self.require_write_access(operation)?;
            let mut mt = write_or_recover(&self.memtable);
            mt.ensure_readable()?;
            let mut wal = lock_or_recover(&self.wal);
            wal.ensure_writable()?;
            write.phase = WritePhase::Validation;
            if !change(&mut mt)? {
                return Ok(());
            }
            write.phase = WritePhase::Apply;
            write.outcome = WriteOutcome::Unknown;
            if let Err(error) = file_format::checkpoint_with_write_info(
                &mut mt,
                &mut wal,
                &self.db_path,
                self.storage_mode,
                false,
                write,
            ) {
                // 已安装的约束需要按文件组提交点确认，发布失败统一隔离当前实例。
                mt.require_recovery();
                wal.release_writer();
                return Err(error);
            }
            Ok(())
        })
    }

    /// 返回已注册属性索引字段，按字段名稳定排序。
    pub fn list_indexes(&self) -> Result<Vec<String>> {
        self.read_operation(|| {
            let mt = read_or_recover(&self.memtable);
            let mut fields: Vec<String> = mt
                .indexed_field_names()
                .into_iter()
                .map(str::to_owned)
                .collect();
            fields.sort();
            fields
        })
    }

    /// 返回四类属性索引的完整统计，按类型和字段稳定排序。
    pub fn index_info(&self) -> Result<Vec<crate::index::property::PropertyIndexStats>> {
        self.read_operation(|| {
            let mut stats = read_or_recover(&self.memtable).property_index_stats();
            stats.sort_by(|left, right| {
                format!("{:?}", left.kind)
                    .cmp(&format!("{:?}", right.kind))
                    .then_with(|| left.fields.cmp(&right.fields))
            });
            stats
        })
    }

    /// 检查当前检查点的统一索引容器是否登记 QuIVer 索引。
    pub fn has_persisted_quiver(&self) -> Result<bool> {
        let _operation = self.enter_operation()?;
        Ok(crate::storage::index_container::open(&self.db_path, ".quiver")?.is_some())
    }

    /// 返回当前数据库格式、模式和 sidecar 存在状态；该操作只读且不会修复文件。
    pub fn storage_info(&self) -> StorageInfo {
        let mt = read_or_recover(&self.memtable);
        let suffixes = crate::storage::artifacts::RESERVED_SUFFIXES;
        let sidecars = suffixes
            .iter()
            .copied()
            .map(|suffix| {
                (
                    suffix.to_owned(),
                    if suffix == ".pld" && self.storage_mode == StorageMode::Mmap {
                        crate::storage::file_format::read_marker_generation(&format!(
                            "{}.flush_ok",
                            self.db_path
                        ))
                        .is_some_and(|generation| {
                            std::path::Path::new(
                                &crate::storage::file_format::payload_path_for_generation(
                                    &self.db_path,
                                    generation,
                                ),
                            )
                            .is_file()
                        })
                    } else {
                        std::path::Path::new(&format!("{}{}", self.db_path, suffix)).exists()
                    },
                )
            })
            .collect();
        StorageInfo {
            package_version: env!("CARGO_PKG_VERSION"),
            database_format_current: crate::storage::file_format::CURRENT_VERSION,
            database_format_minimum: crate::storage::file_format::CURRENT_VERSION,
            wal_format: crate::storage::wal::WAL_VERSION,
            property_index_format: crate::index::property::FORMAT_VERSION,
            graph_index_format: crate::storage::graph_blocks::VERSION,
            quiver_format: crate::index::quiver::QuIVer::QUIVER_VERSION,
            text_index_format: crate::index::text::TEXT_INDEX_VERSION,
            manifest_format: crate::storage::snapshot::MANIFEST_VERSION,
            dim: mt.dim(),
            node_count: mt.node_count(),
            storage_mode: match self.storage_mode {
                StorageMode::Mmap => "mmap",
                StorageMode::Rom => "rom",
            },
            access_mode: match self.access_mode {
                AccessMode::ReadWrite => "read_write",
                AccessMode::ReadOnly => "read_only",
                AccessMode::Immutable => "immutable",
            },
            estimated_memory_bytes: mt.estimated_memory_bytes(),
            sidecars,
        }
    }

    // ════════════════════════════════════════════════════════
    //  TQL 统一查询接口
    // ════════════════════════════════════════════════════════

    fn prepare_tql_indexes_with_source(
        &self,
        query: &crate::query::tql_ast::TqlQuery,
        source: Option<&std::sync::Arc<crate::query::tql_source::TqlSource>>,
    ) -> Result<()> {
        use crate::error::QueryErrorStage;
        use crate::query::{tql_ast::QueryEntry, tql_source::SourceSelector};
        if query.explain && !query.analyze {
            return Ok(());
        }
        let locate = |error: TriviumError, stage, selector| match source {
            Some(source) => source.origin(selector).error(error, stage),
            None => error.at_query_source(stage, None),
        };
        let plan = |error| locate(error, QueryErrorStage::Plan, SourceSelector::Entry);
        if matches!(
            query.entry,
            QueryEntry::Documents { .. } | QueryEntry::Pelorus { .. }
        ) {
            let mut parameters = std::collections::BTreeSet::new();
            crate::query::tql_prepared::collect_query_parameters(query, &mut parameters);
            if !parameters.is_empty() {
                return Ok(());
            }
        }
        let prepare = match &query.entry {
            QueryEntry::Search { .. } => self.prepare_quiver_rerank(false),
            QueryEntry::Pelorus { request }
                if self.missing_index_policy == MissingIndexPolicy::BuildInMemory =>
            {
                let request =
                    crate::query::tql_pelorus::PelorusSource::<T>::new(request).map_err(plan)?;
                request.options.validate().map_err(plan)?;
                self.prepare_pelorus_search(
                    std::iter::once(request.vector.as_slice()),
                    request.options.exact,
                )
            }
            QueryEntry::Documents { request } => {
                let request = crate::query::tql_documents::DocumentRequest::<T>::parse(request)
                    .map_err(plan)?;
                request
                    .validate(&read_or_recover(&self.memtable))
                    .map_err(plan)?;
                if request.compressed() {
                    self.prepare_quiver_rerank(true)
                } else if request.pelorus()
                    && let (Some(vector), Some(options)) =
                        (request.vector(), request.vector_options())
                {
                    self.prepare_pelorus_search(
                        std::iter::once(vector),
                        options.strategy == crate::document::DocumentVectorStrategy::Exact,
                    )
                } else {
                    Ok(())
                }
            }
            _ => Ok(()),
        };
        prepare.map_err(|error| locate(error, QueryErrorStage::Execute, SourceSelector::Root))
    }

    /// TQL (Trivium Query Language) 统一查询入口
    ///
    /// 支持三种查询模式：
    /// - `FIND {type: "event"} RETURN *` — 文档过滤
    /// - `MATCH (a)-[:knows]->(b) WHERE b.age > 20 RETURN b` — 图遍历
    /// - `SEARCH VECTOR [...] TOP 10 RETURN *` — 向量检索
    ///
    /// ```ignore
    /// let results = db.tql("FIND {type: \"event\", heat: {$gte: 0.7}} RETURN * LIMIT 10")?;
    /// ```
    /// 执行 TQL，并返回可同时承载节点与标量列的一等值结果。
    pub fn tql(&self, input: &str) -> Result<crate::query::tql_executor::TqlValueResult<T>> {
        let _operation = self.enter_operation()?;
        let parsed = crate::query::tql_parser::parse_tql_located(input)?;
        self.prepare_tql_indexes_with_source(&parsed.ast, Some(&parsed.source))?;
        let mt = read_or_recover(&self.memtable);
        crate::query::tql_executor::execute_tql_values_with_source(
            &parsed.ast,
            &mt,
            self.tql_limits.clone(),
            Some(parsed.source),
        )
    }

    pub fn tql_with_control(
        &self,
        input: &str,
        control: crate::query::tql_executor::QueryControl,
    ) -> Result<crate::query::tql_executor::TqlValueResult<T>> {
        let _operation = self.enter_operation()?;
        let parsed = crate::query::tql_parser::parse_tql_located(input)?;
        let current = crate::request::current();
        let context = crate::request::RequestContext::new(
            current
                .as_ref()
                .map_or("quiver-rerank", |context| context.request_id()),
            control.clone(),
            false,
        )?;
        let _scope = context.enter()?;
        self.prepare_tql_indexes_with_source(&parsed.ast, Some(&parsed.source))?;
        let mt = read_or_recover(&self.memtable);
        let mut limits = self.tql_limits.clone();
        limits.query_control = Some(control);
        crate::query::tql_executor::execute_tql_values_with_source(
            &parsed.ast,
            &mt,
            limits,
            Some(parsed.source),
        )
    }

    /// 执行仅返回节点绑定的 TQL。
    pub fn tql_nodes(&self, input: &str) -> Result<crate::query::tql_executor::TqlResult<T>> {
        let _operation = self.enter_operation()?;
        let parsed = crate::query::tql_parser::parse_tql_located(input)?;
        self.prepare_tql_indexes_with_source(&parsed.ast, Some(&parsed.source))?;
        let mt = read_or_recover(&self.memtable);
        crate::query::tql_executor::execute_tql_with_source(
            &parsed.ast,
            &mt,
            self.tql_limits.clone(),
            Some(parsed.source),
        )
    }

    /// 执行 TQL，并返回可同时承载节点与标量列的一等值结果。
    pub fn query(&self, input: &str) -> Result<crate::query::tql_executor::TqlValueResult<T>> {
        let _operation = self.enter_operation()?;
        let parsed = crate::query::tql_parser::parse_tql_located(input)?;
        self.prepare_tql_indexes_with_source(&parsed.ast, Some(&parsed.source))?;
        let mt = read_or_recover(&self.memtable);
        crate::query::tql_executor::execute_tql_values_with_source(
            &parsed.ast,
            &mt,
            self.tql_limits.clone(),
            Some(parsed.source),
        )
    }

    /// `query` 的兼容别名。
    pub fn tql_values(&self, input: &str) -> Result<crate::query::tql_executor::TqlValueResult<T>> {
        let _operation = self.enter_operation()?;
        self.query(input)
    }

    /// 解析并准备可重复绑定执行的只读 TQL。
    pub fn prepare_tql(&self, input: &str) -> Result<crate::query::tql_prepared::PreparedTql> {
        let _operation = self.enter_operation()?;
        crate::query::tql_parser::prepare_tql_diagnostic(input)
    }

    /// 执行已准备的 TQL，并返回一等值结果。
    pub fn execute_prepared_tql(
        &self,
        prepared: &crate::query::tql_prepared::PreparedTql,
        parameters: &std::collections::HashMap<String, crate::query::tql_prepared::TqlParamValue>,
    ) -> Result<crate::query::tql_executor::TqlValueResult<T>> {
        let _operation = self.enter_operation()?;
        let query = prepared.bind(parameters)?;
        self.prepare_tql_indexes_with_source(&query, prepared.source().as_ref())?;
        let mt = read_or_recover(&self.memtable);
        crate::query::tql_executor::execute_tql_values_with_source(
            &query,
            &mt,
            self.tql_limits.clone(),
            prepared.source(),
        )
    }

    pub fn execute_prepared_tql_with_control(
        &self,
        prepared: &crate::query::tql_prepared::PreparedTql,
        parameters: &std::collections::HashMap<String, crate::query::tql_prepared::TqlParamValue>,
        control: crate::query::tql_executor::QueryControl,
    ) -> Result<crate::query::tql_executor::TqlValueResult<T>> {
        self.execute_prepared_tql_controlled(prepared, parameters, control, None)
    }

    pub(crate) fn execute_prepared_tql_controlled(
        &self,
        prepared: &crate::query::tql_prepared::PreparedTql,
        parameters: &std::collections::HashMap<String, crate::query::tql_prepared::TqlParamValue>,
        control: crate::query::tql_executor::QueryControl,
        row_budget: Option<usize>,
    ) -> Result<crate::query::tql_executor::TqlValueResult<T>> {
        let _operation = self.enter_operation()?;
        let query = prepared.bind(parameters)?;
        let current = crate::request::current();
        let context = crate::request::RequestContext::new(
            current
                .as_ref()
                .map_or("quiver-rerank", |context| context.request_id()),
            control.clone(),
            false,
        )?;
        let _scope = context.enter()?;
        let mut limits = self.tql_limits.clone();
        limits.query_control = Some(control);
        if let Some(budget) = row_budget {
            let ceiling = match limits.max_query_rows {
                Some(current) if current > 0 => current.min(budget),
                _ => budget,
            };
            if let Some(limit) = query.limit
                && limit
                    .checked_add(query.offset.unwrap_or(0))
                    .is_none_or(|rows| rows > ceiling)
            {
                return Err(TriviumError::QueryRowBudgetExceeded { budget: ceiling });
            }
            limits.max_query_rows = Some(ceiling);
            limits.row_overflow = RowOverflowPolicy::Throw;
        }
        self.prepare_tql_indexes_with_source(&query, prepared.source().as_ref())?;
        let mt = read_or_recover(&self.memtable);
        crate::query::tql_executor::execute_tql_values_with_source(
            &query,
            &mt,
            limits,
            prepared.source(),
        )
    }

    /// TQL 写操作入口
    ///
    /// 支持三种写操作：
    /// - `CREATE ({name: "Alice", age: 30})` — 创建节点
    /// - `MATCH (a) WHERE a.name == "Alice" SET a.age == 31` — 更新字段
    /// - `MATCH (a) WHERE a.name == "Alice" DELETE a` — 删除节点
    /// - `MATCH (a) WHERE a.name == "Alice" DETACH DELETE a` — 删除节点及其边
    /// - `MATCH (a), (b) WHERE ... CREATE (a)-[:knows]->(b)` — 创建边
    ///
    /// 读查询使用 `tql()`。向本入口传入读查询返回 `TDB_API_MIGRATION_REQUIRED`。
    ///
    /// ```ignore
    /// let result = db.tql_mut(r#"CREATE ({name: "Alice", age: 30})"#)?;
    /// assert_eq!(result.created_ids.len(), 1);
    /// ```
    pub fn tql_mut(&mut self, input: &str) -> Result<crate::query::tql_executor::TqlMutResult> {
        self.tql_mut_with_id_limit(input, NodeId::MAX - 1)
    }

    pub(crate) fn tql_mut_with_id_limit(
        &mut self,
        input: &str,
        max_id: NodeId,
    ) -> Result<crate::query::tql_executor::TqlMutResult> {
        self.tql_mut_admitted(input, max_id, None, None, |_, _| Ok(()))
    }

    /// 传输层在写计划已确定、WAL 尚未写入时检查交付预算，不复制写入执行逻辑。
    pub(crate) fn tql_mut_admitted(
        &mut self,
        input: &str,
        max_id: NodeId,
        plan_limit: Option<usize>,
        control: Option<crate::query::tql_executor::QueryControl>,
        admit: impl FnOnce(usize, usize) -> Result<()>,
    ) -> Result<crate::query::tql_executor::TqlMutResult> {
        let mut query_origin = None;
        let mut query_stage = crate::error::QueryErrorStage::Plan;
        let result = Self::write_operation(|write| {
            self.require_write_access("tql_mut")?;
            let _operation = self.enter_operation()?;
            lock_or_recover(&self.wal).ensure_writable()?;
            write.phase = WritePhase::Validation;
            use crate::query::tql_ast::TqlStatement;
            use crate::query::tql_executor::{MutationOp, TqlMutResult};

            let parsed = crate::query::tql_parser::parse_tql_statement_located(input)?;
            query_origin = Some(
                parsed
                    .source
                    .origin(crate::query::tql_source::SourceSelector::Action),
            );
            let stmt = parsed.ast;

            match stmt {
                TqlStatement::Query(_) => Err(TriviumError::ApiMigrationRequired {
                    removed_api: "tql_mut(read query)",
                    replacement: "tql() 或 tql_values()",
                }),
                TqlStatement::Mutation(mutation) => {
                    let (ops, mut next_id) = {
                        let mt = read_or_recover(&self.memtable);
                        let mut limits = self.tql_limits.clone();
                        if let Some(control) = &control {
                            limits.query_control = Some(control.clone());
                        }
                        let ops = crate::query::tql_executor::execute_tql_mutation_with_source(
                            &mutation,
                            &mt,
                            limits,
                            plan_limit,
                            Some(parsed.source.clone()),
                        )?;
                        (ops, mt.next_id_value())
                    };

                    let mut affected = 0usize;
                    let mut var_id_map: std::collections::HashMap<String, u64> =
                        std::collections::HashMap::new();
                    for op in &ops {
                        if let MutationOp::InsertNode { var, .. } = op {
                            if next_id > max_id {
                                return Err(TriviumError::InvalidInput("节点 ID 超出当前接口范围 (Node ID exceeds this API's supported range)".into()));
                            }
                            var_id_map.insert(var.clone(), next_id);
                            next_id = next_id.checked_add(1).ok_or_else(|| {
                                TriviumError::InvalidInput(
                                    "节点 ID 已耗尽 (Node IDs exhausted)".into(),
                                )
                            })?;
                        }
                    }

                    let mut tx_ops = Vec::with_capacity(ops.len());
                    for op in ops {
                        match op {
                            MutationOp::InsertNode {
                                var,
                                vector,
                                payload,
                            } => {
                                let id = var_id_map[&var];
                                tx_ops.push(transaction::TxOp::InsertWithId {
                                    id,
                                    vector,
                                    payload,
                                });
                                affected += 1;
                            }
                            MutationOp::LinkEdge {
                                src_id,
                                dst_id,
                                src_var,
                                dst_var,
                                label,
                                weight,
                            } => {
                                let src = if src_id == 0 {
                                    var_id_map.get(&src_var).copied().ok_or_else(|| {
                                        TriviumError::QueryExecution(format!(
                                            "CREATE 边引用了未定义变量 {src_var}"
                                        ))
                                    })?
                                } else {
                                    src_id
                                };
                                let dst = if dst_id == 0 {
                                    var_id_map.get(&dst_var).copied().ok_or_else(|| {
                                        TriviumError::QueryExecution(format!(
                                            "CREATE 边引用了未定义变量 {dst_var}"
                                        ))
                                    })?
                                } else {
                                    dst_id
                                };
                                tx_ops.push(transaction::TxOp::LinkWeight {
                                    src,
                                    dst,
                                    label,
                                    weight,
                                });
                                affected += 1;
                            }
                            MutationOp::UpdateVector { id, vector } => {
                                tx_ops.push(transaction::TxOp::UpdateVector { id, vector });
                                affected += 1;
                            }
                            MutationOp::UpdatePayload { id, payload } => {
                                tx_ops.push(transaction::TxOp::UpdatePayload { id, payload });
                                affected += 1;
                            }
                            MutationOp::DeleteNode { id, .. } => {
                                // 事务删除统一清理关联边；整批节点共享同一预检与 WAL 提交边界。
                                tx_ops.push(transaction::TxOp::Delete { id });
                                affected += 1;
                            }
                        }
                    }

                    let created_count = tx_ops
                        .iter()
                        .filter(|op| {
                            matches!(
                                op,
                                transaction::TxOp::Insert { .. }
                                    | transaction::TxOp::InsertWithId { .. }
                            )
                        })
                        .count();
                    admit(affected, created_count)?;
                    query_stage = crate::error::QueryErrorStage::Execute;
                    let created_ids = self.commit_ops_guarded(tx_ops, None, control.as_ref())?;

                    Ok(TqlMutResult {
                        affected,
                        created_ids,
                    })
                }
            }
        });
        result.map_err(|error| match query_origin {
            Some(origin) => origin.error(error, query_stage),
            None => error,
        })
    }

    // ════════════════════════════════════════════════════════
    //  持久化 / 关闭
    // ════════════════════════════════════════════════════════

    /// 将内存数据持久化到磁盘
    ///
    /// 安全顺序（防止崩溃丢数据）：
    ///   1. 原子写入 .tdb（写 .tmp → fsync → rename）
    ///   2. 确认 .tdb 写入成功后，才清除 WAL
    pub fn flush(&mut self) -> Result<()> {
        Self::write_operation(|write| {
            self.require_write_access("flush")?;
            let _operation = self.enter_maintenance_operation()?;
            self.flush_inner(write)
        })
    }

    pub fn publish_generation_manifest(
        &mut self,
        generation_id: &str,
    ) -> Result<crate::storage::snapshot::GenerationManifest> {
        WriteErrorInfo::capture_destination(|write| {
            let _operation = self.enter_maintenance_operation()?;
            self.require_write_access("publish_generation_manifest")?;
            reject_hook_reentrant_access(&self.memtable)?;
            let mut mt = write_or_recover(&self.memtable);
            mt.ensure_readable()?;
            let mut wal = lock_or_recover(&self.wal);
            wal.ensure_writable()?;
            write.phase = WritePhase::Validation;
            crate::storage::snapshot::validate_generation_id(generation_id)?;
            file_format::checkpoint(&mut mt, &mut wal, &self.db_path, self.storage_mode, false)?;
            // 保持事实锁直到摘要、清单与目录同步完成，避免后台检查点跨代。
            drop(wal);
            mt.advise_cold_vectors_dontneed();
            crate::storage::snapshot::write_manifest_with_write_info(
                &self.db_path,
                generation_id,
                std::any::type_name::<T>(),
                mt.dim(),
                mt.node_count(),
                write,
            )
        })
    }

    /// 保存当前一致状态到独立的新快照目录；持有写锁直到复制和发布完成。
    pub fn create_snapshot(
        &mut self,
        destination: &str,
        generation_id: &str,
    ) -> Result<crate::storage::snapshot::GenerationManifest> {
        WriteErrorInfo::capture_destination(|write| {
            self.require_write_access("create_snapshot")?;
            reject_hook_reentrant_access(&self.memtable)?;
            let _operation = self.enter_maintenance_operation()?;
            let mut mt = write_or_recover(&self.memtable);
            mt.ensure_readable()?;
            let mut wal = lock_or_recover(&self.wal);
            wal.ensure_writable()?;
            write.phase = WritePhase::Validation;
            crate::storage::snapshot::validate_generation_id(generation_id)?;
            crate::storage::artifacts::validate_destination(
                std::path::Path::new(&self.db_path),
                std::path::Path::new(destination),
            )?;
            file_format::checkpoint(&mut mt, &mut wal, &self.db_path, self.storage_mode, false)?;
            crate::storage::snapshot::copy_database_snapshot(
                &self.db_path,
                destination,
                generation_id,
                std::any::type_name::<T>(),
                mt.dim(),
                mt.node_count(),
                &self.resource_runtime,
                write,
            )
        })
    }

    fn flush_inner(&self, write: &mut WriteErrorInfo) -> Result<()> {
        self.require_write_access("flush")?;
        reject_hook_reentrant_access(&self.memtable)?;
        let mut mt = write_or_recover(&self.memtable);
        let mut wal = lock_or_recover(&self.wal);
        wal.ensure_writable()?;
        write.phase = WritePhase::Validation;
        file_format::checkpoint_with_write_info(
            &mut mt,
            &mut wal,
            &self.db_path,
            self.storage_mode,
            false,
            write,
        )?;
        drop(wal);
        drop(mt);
        read_or_recover(&self.memtable).advise_cold_vectors_dontneed();
        Ok(())
    }

    pub fn close(&mut self) -> Result<()> {
        reject_hook_reentrant_access(&self.memtable)?;
        self.reject_group_shutdown()?;
        {
            let mut state = lock_or_recover(&self.lifecycle.0);
            if state.lifecycle == DatabaseLifecycle::Closing {
                drop(state);
                self.request_shutdown()?;
                return self.wait_for_shutdown(None).map(|_| ());
            }
            if state.lifecycle == DatabaseLifecycle::Closed {
                return Err(state
                    .shutdown_error
                    .take()
                    .unwrap_or(TriviumError::DatabaseClosed));
            }
            state.lifecycle = DatabaseLifecycle::Closing;
            state.shutdown_phase = ShutdownPhase::Draining;
            state.shutdown_last_error = None;
            state.shutdown_last_failure = None;
        }

        if let Some(background) = &mut self.compaction {
            background.stop();
        }

        {
            let mut state = lock_or_recover(&self.lifecycle.0);
            while state.active_operations != 0 {
                state = self
                    .lifecycle
                    .1
                    .wait(state)
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
            }
        }

        let _resource_task = match self.resource_runtime.enter_maintenance_task() {
            Ok(task) => task,
            Err(error) => {
                if let Some(background) = &mut self.compaction {
                    background.resume();
                }
                let mut state = lock_or_recover(&self.lifecycle.0);
                state.lifecycle = DatabaseLifecycle::Open;
                state.shutdown_phase = ShutdownPhase::Open;
                state.shutdown_last_error = Some(error.to_string());
                state.shutdown_last_failure =
                    Some(crate::resources::ResourceFailure::from_error(&error));
                self.lifecycle.1.notify_all();
                return Err(error);
            }
        };
        lock_or_recover(&self.lifecycle.0).shutdown_phase = ShutdownPhase::Flushing;
        let persisted = if self.access_mode == AccessMode::ReadWrite {
            let mut mt = write_or_recover(&self.memtable);
            let mut wal = lock_or_recover(&self.wal);
            file_format::checkpoint(&mut mt, &mut wal, &self.db_path, self.storage_mode, true)
                .and_then(|_| wal.close_writer())
        } else {
            Ok(())
        };
        if let Err(error) = persisted {
            if let Some(background) = &mut self.compaction {
                background.resume();
            }
            let mut state = lock_or_recover(&self.lifecycle.0);
            state.lifecycle = DatabaseLifecycle::Open;
            state.shutdown_phase = ShutdownPhase::Open;
            state.shutdown_last_error = Some(error.to_string());
            state.shutdown_last_failure =
                Some(crate::resources::ResourceFailure::from_error(&error));
            self.lifecycle.1.notify_all();
            return Err(error);
        }

        self.compaction.take();
        write_or_recover(&self.memtable).release_resource_storage();
        let result = clear_hook_for_close(&self.hook);
        self.release_lock();
        let mut state = lock_or_recover(&self.lifecycle.0);
        state.lifecycle = DatabaseLifecycle::Closed;
        state.shutdown_phase = ShutdownPhase::Closed;
        if let Err(error) = &result {
            state.shutdown_last_error = Some(error.to_string());
            state.shutdown_last_failure =
                Some(crate::resources::ResourceFailure::from_error(error));
        }
        self.lifecycle.1.notify_all();
        result
    }

    /// 仅在 close 成功完成持久化后释放文件锁。
    fn release_lock(&mut self) {
        lock_or_recover(&self._lock_file).take();
    }

    pub fn node_count(&self) -> Result<usize> {
        self.read_operation(|| read_or_recover(&self.memtable).node_count())
    }
    pub fn contains(&self, id: NodeId) -> Result<bool> {
        self.read_operation(|| read_or_recover(&self.memtable).contains(id))
    }
    pub fn dim(&self) -> usize {
        read_or_recover(&self.memtable).dim()
    }

    /// 获取所有活跃节点的 ID 列表
    pub fn all_node_ids(&self) -> Result<Vec<NodeId>> {
        self.read_operation(|| {
            let mt = read_or_recover(&self.memtable);
            let _workspace =
                mt.reserve_instance_workspace(mt.node_count().saturating_mul(size_of::<NodeId>()))?;
            Ok(mt.all_node_ids())
        })?
    }

    // ════════════════════════════════════════════════════════
    //  维度迁移
    // ════════════════════════════════════════════════════════

    /// 维度迁移：从当前数据库导出所有节点和边到一个新维度的数据库。
    pub fn migrate_to(&self, new_path: &str, new_dim: usize) -> Result<(Database<T>, Vec<NodeId>)>
    where
        T: serde::Serialize + serde::de::DeserializeOwned,
    {
        WriteErrorInfo::capture_destination(|write| {
            let _operation = self.enter_operation()?;
            write.phase = WritePhase::Validation;
            migration::migrate(self, new_path, new_dim, write)
        })
    }

    // ════════════════════════════════════════════════════════
    //  事务
    // ════════════════════════════════════════════════════════

    /// 开启一个轻量级事务
    ///
    /// 事务期间所有写操作仅缓冲在内存中，调用 commit() 后原子性写入。
    pub fn begin_tx(&mut self) -> Transaction<'_, T> {
        Transaction {
            db: self,
            ops: Vec::new(),
            committed: false,
        }
    }

    #[cfg(test)]
    pub(crate) fn close_wal_writer_for_test(&mut self) {
        lock_or_recover(&self.wal).close_writer_for_test();
    }
}

/// 安全析构：确保 WAL BufWriter 的缓冲数据在 Database 被 drop 时显式落盘。
impl<T: VectorType> Drop for Database<T> {
    fn drop(&mut self) {
        // 析构后禁止独立句柄发起新工作；已经准入的操作继续持有自己的存储与文件租约。
        // 不在此等待调用方持有、尚未执行的 PreparedQuiverBuild，避免同线程自锁。
        {
            let mut state = lock_or_recover(&self.lifecycle.0);
            if state.lifecycle == DatabaseLifecycle::Open {
                state.lifecycle = DatabaseLifecycle::Closing;
                state.shutdown_phase = ShutdownPhase::Draining;
            }
        }
        // 1. 停止自动压缩线程
        self.compaction.take();

        // 2. 显式 flush WAL BufWriter 到磁盘
        let pending_close = lock_or_recover(&self.lifecycle.0).shutdown_job.is_some();
        if !pending_close
            && self.access_mode == AccessMode::ReadWrite
            && let Ok(mut w) = self.wal.lock()
        {
            w.flush_writer();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{Database, DatabaseLifecycle, lock_or_recover};
    use crate::error::TriviumError;
    use crate::graph::reachability::ReachabilityConfig;
    use serde_json::json;

    fn open_db(name: &str) -> Database<f32> {
        let dir = std::env::temp_dir().join(format!("tdb_wal_first_{name}"));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        Database::open(&dir.join("test.tdb").to_string_lossy(), 3).unwrap()
    }

    #[test]
    fn 已捕获的批量句柄在执行时读取最新实例额度() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("batch.tdb");
        let mut db = Database::<f32>::open(path.to_str().unwrap(), 1).unwrap();
        db.insert_with_id(1, &[1.], json!(1)).unwrap();
        let handle = db.search_handle();
        let query = super::SearchConfig {
            top_k: 1,
            expand_depth: 0,
            force_brute_force: true,
            ..Default::default()
        };
        db.set_memory_limit(db.estimated_memory() + 1).unwrap();
        assert_eq!(
            handle
                .search_batch(&[vec![1.]], &query, &Default::default())
                .unwrap_err()
                .code(),
            "TDB_CAPACITY_RESERVATION_REJECTED"
        );
        db.set_memory_limit(0).unwrap();
        let batches = handle
            .search_batch(&[vec![1.]], &query, &Default::default())
            .unwrap();
        assert_eq!(batches.len(), 1);
        assert_eq!(
            batches[0]
                .iter()
                .map(|hit| (hit.id, &hit.payload))
                .collect::<Vec<_>>(),
            [(1, &json!(1))]
        );
    }

    #[test]
    fn 事务失效退化索引并由独立预算准入重建() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("maintenance.tdb");
        let cfg = super::Config {
            dim: 1,
            auto_build_quiver: false,
            ..Default::default()
        };
        let mut db = Database::<f32>::open_with_config(path.to_str().unwrap(), cfg).unwrap();
        let mut tx = db.begin_tx();
        for id in 1..=96 {
            tx.insert_with_id(id, &[1.], json!(id));
        }
        tx.commit().unwrap();
        db.build_quiver_index(None).unwrap();
        db.set_memory_limit(db.estimated_memory() + 4096).unwrap();
        assert_eq!(
            db.build_quiver_index(None).unwrap_err().code(),
            "TDB_CAPACITY_RESERVATION_REJECTED"
        );
        let mut tx = db.begin_tx();
        for id in 1..=32 {
            tx.delete(id);
        }
        tx.commit().unwrap();
        assert!(super::read_or_recover(&db.memtable).quiver().is_none());
        db.set_memory_limit(0).unwrap();
        db.build_quiver_index(None).unwrap();
        db.close().unwrap();
        let db = Database::<f32>::open_with_config(path.to_str().unwrap(), cfg).unwrap();
        assert_eq!(
            db.search_exact(&[1.], 96)
                .unwrap()
                .iter()
                .map(|hit| hit.id)
                .collect::<Vec<_>>(),
            (33..=96).collect::<Vec<_>>()
        );
    }

    #[test]
    fn 窄导航在有限共享工作区内返回真实命中() {
        use crate::{ResourceLimits, ResourceRuntime, SearchConfig};
        let root = tempfile::tempdir().unwrap();
        let runtime = ResourceRuntime::new(ResourceLimits {
            memory_limit: 64 << 20,
            max_threads: 2,
            ..Default::default()
        })
        .unwrap();
        let mut db = Database::<f32>::open_with_runtime(
            root.path().join("beam.tdb").to_str().unwrap(),
            super::Config {
                dim: 2,
                memory_limit: 16 << 20,
                auto_build_quiver: false,
                ..Default::default()
            },
            runtime.clone(),
        )
        .unwrap();
        let mut tx = super::TxBuilder::new();
        for id in 1..=1024 {
            tx.insert_with_id(id, &[1., 0.], json!(id));
        }
        db.commit_tx(tx).unwrap();
        db.build_quiver_index(None).unwrap();
        let config = SearchConfig {
            top_k: 1,
            expand_depth: 0,
            min_score: 0.99,
            ..Default::default()
        };
        let held = runtime
            .reserve_workspace(runtime.stats().available_foreground_bytes.unwrap() - 32 * 1024)
            .unwrap();
        let hits = db.search_ids(&[1., 0.], &config).unwrap();
        assert_eq!(hits.len(), 1);
        assert!((1..=1024).contains(&hits[0]));
        drop(held);
        let node = db.get(hits[0]).unwrap().unwrap();
        assert_eq!(node.vector, [1., 0.]);
        assert_eq!(node.payload, json!(hits[0]));
    }

    #[cfg(feature = "test-hooks")]
    #[test]
    fn 代际摘要期间阻止已捕获索引的并发发布() {
        let mut db = open_db(&format!("manifest-build-{}", std::process::id()));
        let path = db.db_path.clone();
        let count = crate::storage::memtable::auto_quiver_node_threshold(3);
        let mut tx = super::TxBuilder::new();
        for id in 1..=count as u64 {
            tx.insert_with_id(id, &[1., 2., 3.], json!(id));
        }
        db.commit_tx(tx).unwrap();
        let build = db.prepare_auto_quiver_build().unwrap().unwrap();
        let facts = db.memtable.clone();
        let gate = crate::test_hooks::pause_at_path(
            crate::test_hooks::ConcurrencyPoint::GenerationManifestHashing,
            &path,
        );
        let publish = std::thread::spawn(move || {
            let manifest = db.publish_generation_manifest("stable").unwrap();
            (db, manifest)
        });
        gate.wait_until_arrived();
        // 屏障位于摘要读取之前，构建和压实都必须取得同一把写锁。
        assert!(matches!(
            facts.try_write(),
            Err(std::sync::TryLockError::WouldBlock)
        ));
        let build = std::thread::spawn(move || build.execute());
        gate.release();
        let (mut db, manifest) = publish.join().unwrap();
        assert!(build.join().unwrap().unwrap());
        let verified = crate::storage::snapshot::validate_manifest(&path, "f32", 3).unwrap();
        assert_eq!(
            (verified.node_count, verified.generation_id.as_str()),
            (count, "stable")
        );
        assert_eq!(
            serde_json::to_value(verified.files).unwrap(),
            serde_json::to_value(manifest.files).unwrap()
        );
        assert_eq!(db.get_payload(count as u64).unwrap(), Some(json!(count)));
        db.close().unwrap();
    }

    #[cfg(feature = "test-hooks")]
    #[test]
    fn 文档缓存清理持续持锁直至内存账本归零并允许再次检索() {
        use super::read_or_recover;
        use crate::document::{
            DocumentNode, DocumentSearchLevel, DocumentSearchQuery, DocumentWrite,
        };
        use std::sync::atomic::Ordering;
        let mut db = open_db(&format!("document_cache_reset_{}", std::process::id()));
        let path = db.db_path.clone();
        db.put_document(
            DocumentWrite {
                source_id: "notes://cache".into(),
                source_revision: "v1".into(),
                parser_id: "plain-v1".into(),
                content: "alpha".into(),
                root: DocumentNode {
                    id: 1,
                    vector: vec![1., 0., 0.],
                    payload: json!({}),
                },
                blocks: vec![],
            },
            None,
        )
        .unwrap();
        let query = DocumentSearchQuery {
            text: "alpha".into(),
            level: DocumentSearchLevel::Document,
            ..Default::default()
        };
        let expected = db.search_documents(&query).unwrap();
        assert_eq!(expected.groups[0].hits[0].evidence.text, "alpha");
        let db = std::sync::Arc::new(db);
        let gate = crate::test_hooks::pause_at_path(
            crate::test_hooks::ConcurrencyPoint::BeforeDocumentIndexAccountingReset,
            &path,
        );
        let worker_db = db.clone();
        let worker = std::thread::spawn(move || worker_db.clear_document_index());
        gate.wait_until_arrived();
        let mt = read_or_recover(&db.memtable);
        // 清理与账本重置处于同一临界区，其他查询只能在归零后重建并登记新缓存。
        assert!(matches!(
            mt.document_index.try_lock(),
            Err(std::sync::TryLockError::WouldBlock)
        ));
        drop(mt);
        drop(gate);
        worker.join().unwrap().unwrap();
        assert_eq!(
            read_or_recover(&db.memtable)
                .document_index_bytes
                .load(Ordering::Acquire),
            0
        );
        assert_eq!(db.search_documents(&query).unwrap(), expected);
        assert!(
            read_or_recover(&db.memtable)
                .document_index_bytes
                .load(Ordering::Acquire)
                > 0
        );
        let mut db = std::sync::Arc::into_inner(db).unwrap();
        db.close().unwrap();
        drop(db);
        std::fs::remove_dir_all(std::path::Path::new(&path).parent().unwrap()).unwrap();
    }

    #[cfg(feature = "test-hooks")]
    #[test]
    fn 单条应用失败隔离已准入句柄并保留可恢复事实() {
        use crate::test_hooks::{IoPoint, fail_io_at};
        let mut db = open_db(&format!("direct_quarantine_{}", std::process::id()));
        db.insert_with_id(1, &[1., 0., 0.], json!({"state":"seed"}))
            .unwrap();
        db.flush().unwrap();
        let handle = db.search_handle();
        let admitted = handle.enter_operation().unwrap();
        let failure = fail_io_at(IoPoint::DirectWriteApply);
        let error = db.update_payload(1, json!({"state":"saved"})).unwrap_err();
        drop(failure);
        assert_eq!(error.code(), "TDB_IO");
        assert!(matches!(
            admitted.check_recovery(),
            Err(TriviumError::WalClosed)
        ));
        assert!(matches!(
            handle.enter_operation(),
            Err(TriviumError::WalClosed)
        ));
        assert_eq!(
            handle
                .search_batch(
                    &[vec![1., 0., 0.]],
                    &Default::default(),
                    &Default::default()
                )
                .unwrap_err()
                .code(),
            "TDB_WAL_CLOSED"
        );
        let path = db.db_path.clone();
        drop(db);
        drop(admitted);
        drop(handle);
        let mut recovered = Database::<f32>::open(&path, 3).unwrap();
        assert_eq!(recovered.all_node_ids().unwrap(), vec![1]);
        let node = recovered.get(1).unwrap().unwrap();
        assert_eq!(node.vector, vec![1., 0., 0.]);
        assert_eq!(node.payload, json!({"state":"saved"}));
        assert!(node.edges.is_empty());
        recovered.close().unwrap();
        drop(recovered);
        std::fs::remove_dir_all(std::path::Path::new(&path).parent().unwrap()).unwrap();
    }

    #[cfg(feature = "test-hooks")]
    #[test]
    fn 约束发布失败隔离已准入共享查询() {
        use crate::test_hooks::{IoPoint, fail_io_at};
        let mut db = open_db(&format!("schema_quarantine_{}", std::process::id()));
        db.insert_with_id(1, &[1., 0., 0.], json!({"email":"one"}))
            .unwrap();
        db.flush().unwrap();
        let handle = db.search_handle();
        let admitted = handle.enter_operation().unwrap();
        {
            let _failure = fail_io_at(IoPoint::PropertySidecarWrite);
            assert!(matches!(
                db.create_unique_index("email").unwrap_err().underlying(),
                TriviumError::Io(_)
            ));
        }
        assert!(matches!(
            admitted.check_recovery(),
            Err(TriviumError::WalClosed)
        ));
        assert!(matches!(
            handle.enter_operation(),
            Err(TriviumError::WalClosed)
        ));
        drop(admitted);
        drop(handle);
        let path = db.db_path.clone();
        drop(db);
        let mut recovered = Database::<f32>::open(&path, 3).unwrap();
        assert!(recovered.list_unique_indexes().unwrap().is_empty());
        assert_eq!(
            recovered.get_payload(1).unwrap(),
            Some(json!({"email":"one"}))
        );
        recovered.close().unwrap();
        drop(recovered);
        std::fs::remove_dir_all(std::path::Path::new(&path).parent().unwrap()).unwrap();
    }

    #[cfg(windows)]
    #[test]
    fn 向量映射失效会隔离writer与已准入句柄() {
        use std::os::windows::fs::OpenOptionsExt;
        let mut db = open_db(&format!("mapping_quarantine_{}", std::process::id()));
        let path = db.db_path.clone();
        db.insert_with_id(1, &[1.0, 0.0, 0.0], json!({"state":"accepted"}))
            .unwrap();
        db.flush().unwrap();
        let handle = db.search_handle();
        let admitted = handle.enter_operation().unwrap();
        let blocker = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .share_mode(3)
            .open(format!("{path}.vec"))
            .unwrap();
        db.update_vector(1, &[0.0, 1.0, 0.0]).unwrap();
        assert!(matches!(
            db.flush().unwrap_err().underlying(),
            TriviumError::Io(_)
        ));
        assert!(matches!(
            admitted.check_recovery(),
            Err(TriviumError::WalClosed)
        ));
        assert!(matches!(
            lock_or_recover(&db.wal).ensure_writable(),
            Err(TriviumError::WalClosed)
        ));
        drop(blocker);
        drop(admitted);
        drop(handle);
        drop(db);
        let mut recovered = Database::<f32>::open(&path, 3).unwrap();
        let node = recovered.get(1).unwrap().unwrap();
        assert_eq!(node.vector, vec![0.0, 1.0, 0.0]);
        assert_eq!(node.payload, json!({"state":"accepted"}));
        recovered.close().unwrap();
        drop(recovered);
        std::fs::remove_dir_all(std::path::Path::new(&path).parent().unwrap()).unwrap();
    }

    #[test]
    fn close成功后可失败公开操作拒绝旧句柄() {
        let mut db = open_db("close_rejects_stale_handle");
        let id = db.insert(&[1.0, 0.0, 0.0], json!({})).unwrap();

        db.close().unwrap();
        assert_eq!(
            lock_or_recover(&db.lifecycle.0).lifecycle,
            DatabaseLifecycle::Closed
        );

        let insert_after_close = db.insert(&[0.0, 1.0, 0.0], json!({}));
        assert!(
            matches!(
                insert_after_close.as_ref().unwrap_err().underlying(),
                TriviumError::DatabaseClosed
            ),
            "关闭后插入结果异常: {insert_after_close:?}"
        );
        assert!(matches!(
            db.flush().unwrap_err().underlying(),
            TriviumError::DatabaseClosed
        ));
        assert!(matches!(
            db.update_vector(id, &[0.0, 0.0, 1.0])
                .unwrap_err()
                .underlying(),
            TriviumError::DatabaseClosed
        ));
        assert!(matches!(
            db.search(&[1.0, 0.0, 0.0], 1, 0, 0.0),
            Err(TriviumError::DatabaseClosed)
        ));
        assert!(matches!(
            db.search_exact(&[1.0, 0.0, 0.0], 1),
            Err(TriviumError::DatabaseClosed)
        ));
        assert!(matches!(
            db.tql("FIND {} RETURN *"),
            Err(TriviumError::DatabaseClosed)
        ));
        assert!(matches!(
            db.reachable(id, &ReachabilityConfig::default()),
            Err(TriviumError::DatabaseClosed)
        ));
        assert!(matches!(
            db.search_graph_first(&[1.0, 0.0, 0.0], &[id], 1, 10),
            Err(TriviumError::DatabaseClosed)
        ));
        assert!(matches!(db.close(), Err(TriviumError::DatabaseClosed)));
    }

    #[test]
    fn close落盘失败恢复open并保留文件锁() {
        let mut db = open_db("close_failure_reopens");
        let path = db.db_path.clone();
        db.insert(&[1.0, 0.0, 0.0], json!({})).unwrap();
        db.close_wal_writer_for_test();
        std::fs::remove_file(format!("{path}.wal")).unwrap();

        let close_result = db.close();
        assert!(close_result.is_err(), "关闭 WAL 后 close 必须失败");
        assert!(matches!(
            Database::<f32>::open(&path, 3),
            Err(TriviumError::DatabaseLocked(_))
        ));
        assert!(matches!(
            db.insert(&[0.0, 1.0, 0.0], json!({}))
                .unwrap_err()
                .underlying(),
            TriviumError::WalClosed
        ));
    }

    #[test]
    fn 普通crud_wal失败不修改内存状态() {
        let mut db = open_db("crud");
        let first = db
            .insert(&[1.0, 0.0, 0.0], json!({"name": "first"}))
            .unwrap();
        let second = db
            .insert(&[0.0, 1.0, 0.0], json!({"name": "second"}))
            .unwrap();
        db.link(first, second, "rel", 1.0).unwrap();
        db.close_wal_writer_for_test();

        assert!(matches!(
            db.insert(&[0.0, 0.0, 1.0], json!({}))
                .unwrap_err()
                .underlying(),
            TriviumError::WalClosed
        ));
        assert_eq!(db.node_count().unwrap(), 2);
        assert!(matches!(
            db.insert_with_id(42, &[0.0, 0.0, 1.0], json!({}))
                .unwrap_err()
                .underlying(),
            TriviumError::WalClosed
        ));
        assert!(!db.contains(42).unwrap());
        assert!(matches!(
            db.link(second, first, "back", 1.0)
                .unwrap_err()
                .underlying(),
            TriviumError::WalClosed
        ));
        assert!(db.get_edges(second).unwrap().is_empty());
        assert!(matches!(
            db.unlink(first, second).unwrap_err().underlying(),
            TriviumError::WalClosed
        ));
        assert_eq!(db.get_edges(first).unwrap().len(), 1);
        assert!(matches!(
            db.update_payload(first, json!({"name": "changed"}))
                .unwrap_err()
                .underlying(),
            TriviumError::WalClosed
        ));
        assert_eq!(db.get_payload(first).unwrap().unwrap()["name"], "first");
        assert!(matches!(
            db.patch_payload(first, json!({"$set": {"name": "patched"}}))
                .unwrap_err()
                .underlying(),
            TriviumError::WalClosed
        ));
        assert_eq!(db.get_payload(first).unwrap().unwrap()["name"], "first");
        assert!(matches!(
            db.update_vector(first, &[9.0, 9.0, 9.0])
                .unwrap_err()
                .underlying(),
            TriviumError::WalClosed
        ));
        assert_eq!(db.get(first).unwrap().unwrap().vector, vec![1.0, 0.0, 0.0]);
        assert!(matches!(
            db.delete(first).unwrap_err().underlying(),
            TriviumError::WalClosed
        ));
        assert!(db.contains(first).unwrap());
    }
}
