//! 受候选集合约束的精确向量 Top-K 执行器。
//!
//! 全库、GraphFirst 和显式候选共享精确评分。显式候选只访问请求中的节点，
//! 先决定每组胜者再全局排序，普通候选按分数降序、节点 ID 升序排列。

use crate::VectorType;
use crate::error::{Result, TriviumError};
use crate::node::{NodeId, SearchHit};
use crate::storage::memtable::MemTable;
use rayon::prelude::*;
use std::cmp::Ordering;
use std::collections::BinaryHeap;

mod candidates;
pub use candidates::{CandidateGroup, CandidateHit, CandidateSearchConfig, GroupedCandidateHit};
pub(crate) use candidates::{
    search_candidates_metered, search_grouped_candidates_metered, validate_candidates,
    validate_grouped_candidates,
};

#[derive(Clone, Copy)]
pub(crate) struct Candidate {
    pub(crate) id: NodeId,
    pub(crate) score: f32,
}

impl PartialEq for Candidate {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}

impl Eq for Candidate {}

impl PartialOrd for Candidate {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Candidate {
    fn cmp(&self, other: &Self) -> Ordering {
        if self.score == other.score {
            self.id.cmp(&other.id)
        } else {
            other.score.total_cmp(&self.score)
        }
    }
}

pub(crate) fn insert_candidate(
    heap: &mut BinaryHeap<Candidate>,
    candidate: Candidate,
    top_k: usize,
) {
    if heap.len() < top_k {
        heap.push(candidate);
        return;
    }
    if heap.peek().is_some_and(|worst| candidate < *worst) {
        heap.pop();
        heap.push(candidate);
    }
}

/// 精确扫描按请求计算一次查询范数，所有分片共享。二进制指纹和自定义类型沿用原生评分。
pub(crate) struct QueryScorer<'a, T> {
    query: &'a [T],
    query_norm: Option<f64>,
    half: Option<Vec<f32>>,
}

impl<'a, T: VectorType> QueryScorer<'a, T> {
    fn uses_half() -> bool {
        std::any::TypeId::of::<T>() == std::any::TypeId::of::<half::f16>()
    }

    fn workspace_bytes(query: &[T]) -> usize {
        if Self::uses_half() {
            query.len().saturating_mul(size_of::<f32>())
        } else {
            0
        }
    }

    pub(crate) fn new(query: &'a [T]) -> Self {
        Self::prepare(query, None)
    }

    // 只在计入 workspace_bytes 的扫描路径保留扩宽后的半精度查询副本。
    fn with_workspace(query: &'a [T]) -> Self {
        Self::prepare(
            query,
            Self::uses_half().then(|| query.iter().map(|v| v.to_f32()).collect()),
        )
    }

    fn prepare(query: &'a [T], half: Option<Vec<f32>>) -> Self {
        let norm = |v: f32| f64::from(v) * f64::from(v);
        let query_norm = if let Some(v) = &half {
            Some(v.iter().copied().map(norm).sum::<f64>().sqrt())
        } else if Self::uses_half() || std::any::TypeId::of::<T>() == std::any::TypeId::of::<f32>()
        {
            Some(query.iter().map(|v| norm(v.to_f32())).sum::<f64>().sqrt())
        } else {
            None
        };
        Self {
            query,
            query_norm,
            half,
        }
    }

    pub(crate) fn score(&self, vector: &[T]) -> f32 {
        let Some(query_norm) = self.query_norm else {
            return T::similarity(self.query, vector);
        };
        if let Some(query) = &self.half {
            return Self::cosine(query.iter().copied(), query_norm, vector);
        }
        Self::cosine(self.query.iter().map(|v| v.to_f32()), query_norm, vector)
    }

    #[inline]
    fn cosine(query: impl Iterator<Item = f32>, query_norm: f64, vector: &[T]) -> f32 {
        crate::vector::cosine_components(
            query.zip(vector.iter().map(|v| v.to_f32())),
            Some(query_norm),
        )
    }

    fn score_id(
        &self,
        db: &MemTable<T>,
        id: NodeId,
        control: &crate::query::tql_executor::QueryControl,
        charge: impl FnOnce() -> Result<()>,
    ) -> Result<Option<Candidate>> {
        #[cfg(feature = "test-hooks")]
        crate::test_hooks::hit(crate::test_hooks::ConcurrencyPoint::ExactScanStep);
        control.check()?;
        if let Some(slot) = db.internal_slot_of(id) {
            charge()?;
            let Some((_, vector)) = db.active_vector_at_slot(slot)? else {
                return Ok(None);
            };
            let score = self.score(vector);
            if score.is_finite() {
                return Ok(Some(Candidate { id, score }));
            }
        }
        Ok(None)
    }
}

pub fn search<T: VectorType>(
    db: &MemTable<T>,
    query: &[T],
    top_k: usize,
) -> Result<Vec<SearchHit>> {
    db.ensure_readable()?;
    crate::vector::validate_query_vector(query, db.dim())?;
    let control = crate::request::control().unwrap_or_default();
    control.check()?;
    if top_k == 0 {
        return Err(TriviumError::InvalidInput(
            "search_exact 的 top_k 必须大于 0 (search_exact requires positive top_k)".into(),
        )
        .at_field("top_k"));
    }

    let top_k = top_k.min(db.active_vector_count());
    if top_k == 0 {
        return Ok(Vec::new());
    }

    let runtime = db.resource_runtime();
    let estimate = top_k
        .checked_mul(std::mem::size_of::<Candidate>())
        .and_then(|bytes| bytes.checked_mul(runtime.parallelism().saturating_add(1)))
        .and_then(|bytes| bytes.checked_mul(2))
        .and_then(|bytes| bytes.checked_add(QueryScorer::workspace_bytes(query)))
        .ok_or_else(|| TriviumError::CapacityAllocationFailed {
            reason: "精确查询工作区估算溢出".into(),
        })?;
    let _workspace = db.reserve_instance_workspace(estimate)?;
    runtime
        .pool(runtime.parallelism())?
        .install(|| search_inner(db, query, top_k, &control))
}

fn search_inner<T: VectorType>(
    db: &MemTable<T>,
    query: &[T],
    top_k: usize,
    control: &crate::query::tql_executor::QueryControl,
) -> Result<Vec<SearchHit>> {
    control.check()?;
    let scorer = QueryScorer::with_workspace(query);
    let candidates = (0..db.internal_slot_count())
        .into_par_iter()
        .try_fold(
            || BinaryHeap::with_capacity(top_k),
            |mut heap, slot| {
                #[cfg(feature = "test-hooks")]
                crate::test_hooks::hit(crate::test_hooks::ConcurrencyPoint::ExactScanStep);
                control.check()?;
                if let Some((id, vector)) = db.active_vector_at_slot(slot)? {
                    let score = scorer.score(vector);
                    if score.is_finite() {
                        insert_candidate(&mut heap, Candidate { id, score }, top_k);
                    }
                }
                Ok::<_, TriviumError>(heap)
            },
        )
        .try_reduce(
            || BinaryHeap::with_capacity(top_k),
            |mut left, right| {
                control.check()?;
                for candidate in right {
                    insert_candidate(&mut left, candidate, top_k);
                }
                Ok(left)
            },
        )?;

    control.check()?;
    hydrate_candidates(db, candidates, control)
}

/// GraphFirst 只对去重后的合法 anchor 评分，先保留 Top-K，再读取 Payload。
pub(crate) fn rank_unique_ids<T: VectorType>(
    db: &MemTable<T>,
    query: &[T],
    ids: impl ExactSizeIterator<Item = NodeId>,
    top_k: usize,
) -> Result<Vec<SearchHit>> {
    let k = top_k.min(ids.len()).min(db.active_vector_count());
    if k == 0 {
        return Ok(Vec::new());
    }
    let bytes = k
        .checked_mul(std::mem::size_of::<Candidate>() * 2)
        .and_then(|bytes| bytes.checked_add(QueryScorer::workspace_bytes(query)))
        .ok_or_else(|| TriviumError::CapacityAllocationFailed {
            reason: "候选堆工作区溢出 (Candidate heap workspace overflowed)".into(),
        })?;
    let _workspace = db.reserve_instance_workspace(bytes)?;
    let scorer = QueryScorer::with_workspace(query);
    let mut heap = BinaryHeap::with_capacity(k);
    let control = crate::request::control().unwrap_or_default();
    for id in ids {
        if let Some(candidate) = scorer.score_id(db, id, &control, || Ok(()))? {
            insert_candidate(&mut heap, candidate, k);
        }
    }
    hydrate_candidates(db, heap, &control)
}

fn hydrate_candidates<T: VectorType>(
    db: &MemTable<T>,
    candidates: BinaryHeap<Candidate>,
    control: &crate::query::tql_executor::QueryControl,
) -> Result<Vec<SearchHit>> {
    control.check()?;
    let mut candidates = candidates.into_vec();
    candidates.sort_unstable();
    let bytes = candidates.iter().try_fold(
        candidates
            .len()
            .saturating_mul(std::mem::size_of::<SearchHit>()),
        |sum, candidate| {
            control.check()?;
            sum.checked_add(db.payload_query_peak(candidate.id)?)
                .ok_or_else(|| TriviumError::CapacityAllocationFailed {
                    reason: "精确结果工作区溢出 (Exact result workspace overflowed)".into(),
                })
        },
    )?;
    let _payload_workspace = db.reserve_instance_workspace(bytes)?;
    candidates
        .into_iter()
        .map(|candidate| {
            control.check()?;
            let payload = db
                .try_get_payload(candidate.id)?
                .ok_or(TriviumError::NodeNotFound(candidate.id))?;
            Ok(SearchHit {
                id: candidate.id,
                score: candidate.score,
                payload: (*payload).clone(),
            })
        })
        .collect()
}
