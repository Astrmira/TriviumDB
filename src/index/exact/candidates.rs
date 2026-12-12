//! 宿主指定的候选集合只在本次请求内有效。按节点读取向量，组内决胜后再做全局截断。

use super::{Candidate, QueryScorer, insert_candidate};
use crate::storage::memtable::MemTable;
use crate::{NodeId, Result, TriviumError, VectorType};
use serde::{Deserialize, Serialize};
use std::collections::BinaryHeap;

/// 候选精确检索参数。组记录数和原始 ID 引用数分别受同一上限约束。
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct CandidateSearchConfig {
    pub top_k: usize,
    pub min_score: Option<f32>,
    pub max_candidates: usize,
}

impl Default for CandidateSearchConfig {
    fn default() -> Self {
        Self {
            top_k: 5,
            min_score: None,
            max_candidates: 100_000,
        }
    }
}

impl CandidateSearchConfig {
    /// 适配层在复制输入前也使用此检查，重复引用和空组均在去重前计量。
    pub fn validate_counts(&self, group_count: usize, references: usize) -> Result<()> {
        if self.top_k == 0 {
            return Err(TriviumError::InvalidInput(
                "top_k 必须大于零 (top_k must be positive)".into(),
            )
            .at_field("top_k"));
        }
        if self.min_score.is_some_and(|score| !score.is_finite()) {
            return Err(TriviumError::InvalidInput(
                "min_score 必须为有限数值 (min_score must be finite)".into(),
            )
            .at_field("min_score"));
        }
        if self.max_candidates == 0 {
            return Err(TriviumError::InvalidInput(
                "max_candidates 必须大于零 (max_candidates must be positive)".into(),
            )
            .at_field("max_candidates"));
        }
        for (resource, requested) in [
            ("candidate_groups", group_count),
            ("candidate_references", references),
        ] {
            if requested > self.max_candidates {
                return Err(TriviumError::ResourceBudgetExceeded {
                    resource,
                    requested,
                    used: 0,
                    limit: self.max_candidates,
                });
            }
        }
        Ok(())
    }
}

/// 宿主提供的分组键允许为零，重复键的候选合并为一组。
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CandidateGroup {
    pub group_id: u64,
    pub ids: Vec<NodeId>,
}

/// 精确检索的轻量结果，省略正文和 Payload。
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
pub struct CandidateHit {
    pub node_id: NodeId,
    pub score: f32,
}

/// 每组得分最高的节点，同分取最小节点 ID。
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
pub struct GroupedCandidateHit {
    pub group_id: u64,
    pub node_id: NodeId,
    pub score: f32,
}

fn validate_ids(ids: &[NodeId], group: Option<usize>) -> Result<()> {
    for (chunk, batch) in ids.chunks(1024).enumerate() {
        crate::request::check_current()?;
        if let Some(offset) = batch.iter().position(|&id| id == 0) {
            let index = chunk * 1024 + offset;
            let field = match group {
                Some(group) => format!("/groups/{group}/ids/{index}"),
                None => format!("/ids/{index}"),
            };
            return Err(TriviumError::InvalidInput(
                "候选节点 ID 必须大于零 (Candidate node IDs must be positive)".into(),
            )
            .at_field(&field));
        }
    }
    Ok(())
}

pub(crate) fn validate_candidates<T: VectorType>(
    db: &MemTable<T>,
    query: &[T],
    ids: &[NodeId],
    config: &CandidateSearchConfig,
) -> Result<()> {
    db.ensure_readable()?;
    crate::request::check_current()?;
    config.validate_counts(0, ids.len())?;
    crate::vector::validate_query_vector(query, db.dim())?;
    validate_ids(ids, None)
}

pub(crate) fn validate_grouped_candidates<T: VectorType>(
    db: &MemTable<T>,
    query: &[T],
    groups: &[CandidateGroup],
    config: &CandidateSearchConfig,
) -> Result<()> {
    db.ensure_readable()?;
    crate::request::check_current()?;
    config.validate_counts(groups.len(), 0)?;
    crate::vector::validate_query_vector(query, db.dim())?;
    let mut count = 0usize;
    for (index, group) in groups.iter().enumerate() {
        if index % 256 == 0 {
            crate::request::check_current()?;
        }
        count = count.checked_add(group.ids.len()).ok_or_else(overflow)?;
        config.validate_counts(groups.len(), count)?;
        validate_ids(&group.ids, Some(index))?;
    }
    Ok(())
}

fn overflow() -> TriviumError {
    TriviumError::CapacityAllocationFailed {
        reason: "候选检索工作区估算溢出 (Candidate search workspace overflowed)".into(),
    }
}

pub(crate) fn search_candidates_metered<T: VectorType>(
    db: &MemTable<T>,
    query: &[T],
    ids: &[NodeId],
    config: &CandidateSearchConfig,
    mut charge: impl FnMut() -> Result<()>,
) -> Result<Vec<CandidateHit>> {
    validate_candidates(db, query, ids, config)?;
    let k = config.top_k.min(ids.len()).min(db.active_vector_count());
    if k == 0 {
        return Ok(Vec::new());
    }
    let bytes = k
        .checked_mul(size_of::<Candidate>() + size_of::<CandidateHit>())
        .and_then(|n| n.checked_add(std::mem::size_of_val(ids)))
        .and_then(|n| n.checked_add(QueryScorer::workspace_bytes(query)))
        .ok_or_else(overflow)?;
    let _workspace = db.reserve_instance_workspace(bytes)?;
    let control = crate::request::control().unwrap_or_default();
    let mut ids = ids.to_vec();
    ids.sort_unstable();
    ids.dedup();
    control.check()?;
    let scorer = QueryScorer::with_workspace(query);
    let mut heap = BinaryHeap::with_capacity(k);
    for id in ids {
        if let Some(candidate) = scorer.score_id(db, id, &control, &mut charge)?
            && config.min_score.is_none_or(|min| candidate.score >= min)
        {
            insert_candidate(&mut heap, candidate, k);
        }
    }
    control.check()?;
    let hits = heap
        .into_sorted_vec()
        .into_iter()
        .map(|c| CandidateHit {
            node_id: c.id,
            score: c.score,
        })
        .collect();
    control.check()?;
    Ok(hits)
}

pub(crate) fn search_grouped_candidates_metered<T: VectorType>(
    db: &MemTable<T>,
    query: &[T],
    groups: &[CandidateGroup],
    config: &CandidateSearchConfig,
    mut charge: impl FnMut() -> Result<()>,
) -> Result<Vec<GroupedCandidateHit>> {
    validate_grouped_candidates(db, query, groups, config)?;
    let references: usize = groups.iter().map(|group| group.ids.len()).sum();
    if references == 0 || db.active_vector_count() == 0 {
        return Ok(Vec::new());
    }
    let k = config.top_k.min(groups.len()).min(references);
    let bytes = references
        .checked_mul(size_of::<(NodeId, usize)>())
        .and_then(|n| n.checked_add(groups.len().checked_mul(size_of::<GroupedCandidateHit>())?))
        .and_then(|n| n.checked_add(k.checked_mul(size_of::<GroupedCandidateHit>())?))
        .and_then(|n| n.checked_add(QueryScorer::workspace_bytes(query)))
        .ok_or_else(overflow)?;
    let _workspace = db.reserve_instance_workspace(bytes)?;
    let control = crate::request::control().unwrap_or_default();
    let mut by_node = Vec::with_capacity(references);
    let mut best = Vec::with_capacity(groups.len());
    for (index, group) in groups.iter().enumerate() {
        control.check()?;
        by_node.extend(group.ids.iter().map(|&id| (id, index)));
        best.push(GroupedCandidateHit {
            group_id: group.group_id,
            node_id: 0,
            score: f32::NEG_INFINITY,
        });
    }
    // 共享片段的全部引用相邻，每个节点至多访问一次。按节点升序处理，同分保留首个。
    by_node.sort_unstable();
    control.check()?;
    let scorer = QueryScorer::with_workspace(query);
    for entries in by_node.chunk_by(|a, b| a.0 == b.0) {
        let id = entries[0].0;
        let Some(candidate) = scorer.score_id(db, id, &control, &mut charge)? else {
            continue;
        };
        if config.min_score.is_some_and(|min| candidate.score < min) {
            continue;
        }
        for &(_, index) in entries {
            if candidate.score > best[index].score {
                best[index].node_id = id;
                best[index].score = candidate.score;
            }
        }
    }
    control.check()?;
    best.retain(|hit| hit.node_id != 0);
    // 重复组键可能出现在不相邻的输入记录中，先合并组内胜者，再按组取前 K。
    best.sort_unstable_by(|a, b| {
        a.group_id
            .cmp(&b.group_id)
            .then_with(|| b.score.total_cmp(&a.score))
            .then(a.node_id.cmp(&b.node_id))
    });
    best.dedup_by_key(|hit| hit.group_id);
    control.check()?;
    let order = |a: &GroupedCandidateHit, b: &GroupedCandidateHit| {
        b.score
            .total_cmp(&a.score)
            .then(a.group_id.cmp(&b.group_id))
            .then(a.node_id.cmp(&b.node_id))
    };
    if best.len() > k {
        best.select_nth_unstable_by(k, order);
        best.truncate(k);
    }
    best.sort_unstable_by(order);
    control.check()?;
    // 交付时仅保留命中的空间，避免小 K 结果持有整批组记录的容量。
    Ok(best.as_slice().to_vec())
}
