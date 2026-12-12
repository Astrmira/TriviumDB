//! TQL 入口与图模式的 AccessPath 规划器。
//!
//! Planner 根据主键、四类属性索引、Fast Tags、Label/方向和统计选择候选生成路径，
//! 再由执行器做完整谓词验证。成本比较使用稳定 tie-break，索引缺失或选择性不足时
//! 退化为扫描而不改变查询语义；EXPLAIN 复用同一决策结果。

use super::tql_ast::{EdgeDirection, TqlEdgePattern, TqlNodePattern, TqlPattern};
use crate::VectorType;
use crate::filter::Filter;
use crate::node::NodeId;
use crate::storage::memtable::MemTable;
use serde::Serialize;
use std::cmp::Ordering;
use std::collections::HashSet;

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum AccessPath {
    Candidates { grouped: bool },
    EmptyResult,
    NamedGraphMembers { graph_ids: Vec<String> },
    PrimaryKey { id: NodeId },
    PropertyIndex { field: String },
    OrderedPropertyIndex { field: String, descending: bool },
    CompositePropertyIndex { fields: Vec<String> },
    BitmapPropertyIndex { fields: Vec<String> },
    NgramPropertyIndex { field: String },
    PropertyIndexIntersection { fields: Vec<String> },
    EdgeLabelIndex { labels: Vec<String> },
    ColdPayloadScan,
    FullNodeScan,
}

impl AccessPath {
    pub fn name(&self) -> &'static str {
        match self {
            Self::Candidates { .. } => "candidates",
            Self::NamedGraphMembers { .. } => "named_graph_members",
            Self::PrimaryKey { .. } => "primary_key",
            Self::PropertyIndex { .. } => "property_index",
            Self::OrderedPropertyIndex { .. } => "ordered_property_index",
            Self::CompositePropertyIndex { .. } => "composite_property_index",
            Self::BitmapPropertyIndex { .. } => "bitmap_property_index",
            Self::NgramPropertyIndex { .. } => "ngram_property_index",
            Self::PropertyIndexIntersection { .. } => "property_index_intersection",
            Self::EdgeLabelIndex { .. } => "edge_label_index",
            Self::ColdPayloadScan => "cold_payload_scan",
            Self::EmptyResult => "empty_result",
            Self::FullNodeScan => "full_node_scan",
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct NodeAccessPlan {
    pub access_path: AccessPath,
    pub estimated_rows: usize,
    #[serde(skip)]
    pub candidates: Vec<NodeId>,
}

#[derive(Debug, Clone, Serialize)]
pub struct MatchPlan {
    pub access_path: AccessPath,
    pub estimated_rows: usize,
    pub reversed: bool,
    #[serde(skip)]
    pub pattern: TqlPattern,
    #[serde(skip)]
    pub candidates: Vec<NodeId>,
}

pub fn plan_filter_ordered<T: VectorType>(
    filter: &Filter,
    order_field: &str,
    descending: bool,
    limit: Option<usize>,
    mt: &MemTable<T>,
) -> Option<NodeAccessPlan> {
    if let Some((field, op, inclusive, value)) = ordered_range(filter)
        && field == order_field
    {
        // 范围索引可筛选候选，但只有精确顺序才能用于最终排序及分页。
        if !mt.property_indexes().has_exact_ordered_index(field) {
            return None;
        }
        let candidates =
            mt.find_by_property_range(field, op, inclusive, &value, descending, limit)?;
        return Some(NodeAccessPlan {
            access_path: AccessPath::OrderedPropertyIndex {
                field: field.to_owned(),
                descending,
            },
            estimated_rows: candidates.len(),
            candidates,
        });
    }
    let candidates = mt.ordered_property_ids(order_field, descending, limit)?;
    Some(NodeAccessPlan {
        access_path: AccessPath::OrderedPropertyIndex {
            field: order_field.to_owned(),
            descending,
        },
        estimated_rows: candidates.len(),
        candidates,
    })
}

pub fn plan_filter_with_limit<T: VectorType>(
    filter: &Filter,
    limit: Option<usize>,
    mt: &MemTable<T>,
) -> NodeAccessPlan {
    try_plan_filter(filter, limit, mt, &mut None, |bytes| {
        mt.reserve_instance_workspace(bytes)
    })
    .unwrap_or_else(|_| NodeAccessPlan {
        // 独立规划只描述访问路径，执行器在扫描时重新准入。
        access_path: AccessPath::FullNodeScan,
        estimated_rows: mt.node_count(),
        candidates: Vec::new(),
    })
}

pub(super) fn try_plan_filter<T: VectorType, L>(
    filter: &Filter,
    limit: Option<usize>,
    mt: &MemTable<T>,
    page_lease: &mut Option<L>,
    mut admit: impl FnMut(usize) -> crate::Result<L>,
) -> crate::Result<NodeAccessPlan> {
    if let Some(plan) = constant_filter_plan(filter, mt, limit.is_none()) {
        return Ok(plan);
    }
    if let Filter::Eq(field, value) = filter
        && let Some(posting) = mt.property_posting(field, value)
    {
        let count = posting.len().min(limit.unwrap_or(usize::MAX));
        if count > 0 {
            *page_lease = Some(admit(count.saturating_mul(size_of::<NodeId>()))?);
        }
        let mut ids = Vec::with_capacity(count);
        ids.extend(posting.ids().take(count));
        return Ok(index_plan(
            AccessPath::PropertyIndex {
                field: field.clone(),
            },
            ids,
        ));
    }
    if let Some(plan) = composite_range_plan(filter, limit, mt, page_lease, &mut admit)? {
        return Ok(plan);
    }
    if let Some((field, op, inclusive, value)) = ordered_range(filter)
        && let Some(ids) = mt
            .property_indexes()
            .range_cursor(field, op, inclusive, &value)
    {
        let candidates = if let Some(count) =
            limit.filter(|&count| count != usize::MAX && is_single_ordered_range(filter))
        {
            identity_page(ids, count, None, mt, page_lease, &mut admit)?
        } else {
            collect_candidates(ids, page_lease, &mut admit)?
        };
        return Ok(index_plan(
            AccessPath::OrderedPropertyIndex {
                field: field.to_owned(),
                descending: false,
            },
            candidates,
        ));
    }
    // 保留全部索引路径，只让扫描兜底按需物化，避免先收集整库 ID 再丢弃。
    plan_filter_impl(filter, mt, limit.is_none(), page_lease, &mut admit)
}

fn index_plan(access_path: AccessPath, candidates: Vec<NodeId>) -> NodeAccessPlan {
    NodeAccessPlan {
        access_path,
        estimated_rows: candidates.len(),
        candidates,
    }
}

/// 对未知基数的索引游标按实际容量准入。扩容期间旧页和新页必须同时持有额度。
fn push_candidate<L>(
    ids: &mut Vec<NodeId>,
    id: NodeId,
    lease: &mut Option<L>,
    admit: &mut impl FnMut(usize) -> crate::Result<L>,
) -> crate::Result<()> {
    crate::request::check_current()?;
    if ids.len() == ids.capacity() {
        let growth = ids.len().max(1);
        let next = admit(
            ids.len()
                .saturating_add(growth)
                .saturating_mul(size_of::<NodeId>()),
        )?;
        ids.try_reserve_exact(growth).map_err(|_| {
            crate::TriviumError::CapacityAllocationFailed {
                reason: "属性候选分配失败 (Property candidate allocation failed)".into(),
            }
        })?;
        *lease = Some(next);
    }
    ids.push(id);
    Ok(())
}

fn collect_candidates<L>(
    candidates: impl Iterator<Item = NodeId>,
    lease: &mut Option<L>,
    admit: &mut impl FnMut(usize) -> crate::Result<L>,
) -> crate::Result<Vec<NodeId>> {
    let mut ids = Vec::new();
    for id in candidates {
        push_candidate(&mut ids, id, lease, admit)?;
    }
    Ok(ids)
}

/// 按实体身份选页。复合键中数值等值会合并整数和浮点表示，残余条件在截断前复核。
fn composite_range_plan<T: VectorType, L>(
    filter: &Filter,
    limit: Option<usize>,
    mt: &MemTable<T>,
    page_lease: &mut Option<L>,
    mut admit: impl FnMut(usize) -> crate::Result<L>,
) -> crate::Result<Option<NodeAccessPlan>> {
    let Some((field, op, inclusive, value)) = ordered_range(filter) else {
        return Ok(None);
    };
    let equalities = filter_equalities(filter);
    let Some((fields, postings)) =
        mt.property_indexes()
            .composite_range_postings(&equalities, field, op, inclusive, &value)
    else {
        return Ok(None);
    };

    // 精确覆盖要求所有等值都属于编码前缀，且整棵谓词仅出现一个范围条件。
    fn covered_ranges(filter: &Filter, prefix: &[String]) -> Option<usize> {
        match filter {
            Filter::And(parts) => parts.iter().map(|part| covered_ranges(part, prefix)).sum(),
            Filter::Eq(key, value) if !value.is_number() && prefix.contains(key) => Some(0),
            other => ordered_range(other).map(|_| 1),
        }
    }
    let limit = limit.unwrap_or(usize::MAX);
    let verify =
        limit < mt.node_count() && covered_ranges(filter, &fields[..fields.len() - 1]) != Some(1);
    let candidates = identity_page(
        postings.flat_map(|(_, posting)| posting.iter().copied()),
        limit,
        verify.then_some(filter),
        mt,
        page_lease,
        &mut admit,
    )?;
    Ok(Some(index_plan(
        AccessPath::CompositePropertyIndex {
            fields: fields.to_vec(),
        },
        candidates,
    )))
}

/// 范围按键访问，无显式排序的分页按实体 ID 取最小值。单列与复合索引使用相同的容量准入。
fn identity_page<T: VectorType, L>(
    ids: impl Iterator<Item = NodeId>,
    limit: usize,
    residual: Option<&Filter>,
    mt: &MemTable<T>,
    page_lease: &mut Option<L>,
    admit: &mut impl FnMut(usize) -> crate::Result<L>,
) -> crate::Result<Vec<NodeId>> {
    if limit == 0 {
        return Ok(Vec::new());
    }
    let mut page = std::collections::BinaryHeap::new();
    for id in ids {
        crate::request::check_current()?;
        if page.len() == limit && page.peek().is_some_and(|&worst| id >= worst) {
            continue;
        }
        if let Some(filter) = residual {
            let _decode = admit(mt.payload_query_peak(id)?)?;
            if !mt
                .try_get_payload(id)?
                .is_some_and(|payload| filter.matches(&payload))
            {
                continue;
            }
        }
        if page.len() == limit {
            *page.peek_mut().expect("非空页面已有候选") = id;
            continue;
        }
        if page.len() == page.capacity() {
            let growth = page.capacity().max(1).min(limit - page.len());
            // 扩容可能同时持有新旧缓冲，取得新凭证后再归还旧容量。
            let next = admit((page.len() + growth).saturating_mul(size_of::<NodeId>()))?;
            page.try_reserve_exact(growth).map_err(|_| {
                crate::TriviumError::CapacityAllocationFailed {
                    reason: "范围候选分配失败 (Range candidate allocation failed)".into(),
                }
            })?;
            *page_lease = Some(next);
        }
        page.push(id);
    }
    Ok(page.into_sorted_vec())
}

pub fn plan_filter<T: VectorType>(filter: &Filter, mt: &MemTable<T>) -> NodeAccessPlan {
    plan_filter_with_limit(filter, None, mt)
}

fn plan_filter_impl<T: VectorType, L>(
    filter: &Filter,
    mt: &MemTable<T>,
    materialize_scan: bool,
    page_lease: &mut Option<L>,
    admit: &mut impl FnMut(usize) -> crate::Result<L>,
) -> crate::Result<NodeAccessPlan> {
    let indexes = mt.property_indexes();
    if let Filter::Contains(field, needle) = filter
        && let Ok(Some(ids)) = indexes.ngram_candidates(field, needle)
    {
        return Ok(index_plan(
            AccessPath::NgramPropertyIndex {
                field: field.clone(),
            },
            collect_candidates(ids, page_lease, admit)?,
        ));
    }
    let equalities = filter_equalities(filter);
    let mut candidates = Vec::new();
    if let Some(fields) = indexes.visit_composite_ids(&equalities, |id| {
        push_candidate(&mut candidates, id, page_lease, admit)
    })? {
        candidates.sort_unstable();
        candidates.dedup();
        return Ok(index_plan(
            AccessPath::CompositePropertyIndex { fields },
            candidates,
        ));
    }

    let mut fields = std::collections::BTreeSet::new();
    let mut cursors = Vec::new();
    if let Some(expression) = bitmap::Expression::compile(filter, mt, &mut |field| {
        cursors.push(admit(
            size_of::<roaring::treemap::Iter<'_>>().saturating_add(256),
        )?);
        fields.insert(field.to_owned());
        Ok::<_, crate::TriviumError>(())
    })? {
        return Ok(index_plan(
            AccessPath::BitmapPropertyIndex {
                fields: fields.into_iter().collect(),
            },
            collect_candidates(expression.ids(mt), page_lease, admit)?,
        ));
    }
    drop(cursors);

    // 等值与其他条件混合时，借用倒排表并从最小集合驱动求交，不复制各列的完整列表。
    let mut indexed = equalities
        .iter()
        .filter_map(|(field, value)| {
            use crate::index::property::PropertyPosting;
            let bitmap = indexes.bitmap_posting(field, value);
            let posting = mt.property_posting(field, value).or_else(|| {
                bitmap.map(|ids| ids.map_or(PropertyPosting::Heap(&[]), PropertyPosting::Bitmap))
            })?;
            Some((field, posting, bitmap.is_some()))
        })
        .collect::<Vec<_>>();
    if !indexed.is_empty() {
        let all_bitmap = indexed.iter().all(|(_, _, bitmap)| *bitmap);
        let mut fields = indexed
            .iter()
            .map(|(field, _, _)| (*field).clone())
            .collect::<Vec<_>>();
        indexed.sort_by(|a, b| a.1.len().cmp(&b.1.len()).then_with(|| a.0.cmp(b.0)));
        let access_path = if all_bitmap {
            AccessPath::BitmapPropertyIndex { fields }
        } else if fields.len() == 1 {
            AccessPath::PropertyIndex {
                field: fields.remove(0),
            }
        } else {
            AccessPath::PropertyIndexIntersection {
                fields: indexed
                    .iter()
                    .map(|(field, _, _)| (*field).clone())
                    .collect(),
            }
        };
        let ids = indexed[0].1.ids().filter(|&id| {
            indexed[1..]
                .iter()
                .all(|(_, posting, _)| posting.contains(id))
        });
        return Ok(index_plan(
            access_path,
            collect_candidates(ids, page_lease, admit)?,
        ));
    }
    Ok(NodeAccessPlan {
        access_path: if materialize_scan {
            AccessPath::ColdPayloadScan
        } else {
            AccessPath::FullNodeScan
        },
        estimated_rows: mt.node_count(),
        candidates: if materialize_scan {
            mt.all_node_ids()
        } else {
            Vec::new()
        },
    })
}

pub fn plan_match<T: VectorType>(
    pattern: &TqlPattern,
    mt: &MemTable<T>,
    optional: bool,
) -> crate::Result<MatchPlan> {
    super::tql_executor::validate_pattern(pattern)?;
    let mut plan = plan_match_scan(pattern, mt, optional, true);
    if matches!(
        plan.access_path,
        AccessPath::FullNodeScan | AccessPath::ColdPayloadScan
    ) {
        plan.candidates = mt.all_node_ids();
    }
    Ok(plan)
}

pub(crate) fn plan_match_scan<T: VectorType>(
    pattern: &TqlPattern,
    mt: &MemTable<T>,
    optional: bool,
    allow_reverse: bool,
) -> MatchPlan {
    if optional {
        let forward = if pattern.nodes[0].filter.is_some() {
            plan_pattern_start(pattern, mt)
        } else {
            NodeAccessPlan {
                access_path: AccessPath::FullNodeScan,
                estimated_rows: mt.node_count(),
                candidates: Vec::new(),
            }
        };
        return MatchPlan {
            access_path: forward.access_path,
            estimated_rows: forward.estimated_rows,
            reversed: false,
            pattern: pattern.clone(),
            candidates: forward.candidates,
        };
    }

    let forward = plan_pattern_start(pattern, mt);
    let can_reverse_improve = pattern
        .nodes
        .last()
        .is_some_and(|node| node.filter.is_some());
    if pattern.edges.is_empty() {
        return MatchPlan {
            access_path: forward.access_path,
            estimated_rows: forward.estimated_rows,
            reversed: false,
            pattern: pattern.clone(),
            candidates: forward.candidates,
        };
    }
    if pattern.edges.iter().any(|edge| edge.hop_range.is_some())
        || !can_reverse_improve
        || !allow_reverse
    {
        return MatchPlan {
            access_path: forward.access_path,
            estimated_rows: forward.estimated_rows,
            reversed: false,
            pattern: pattern.clone(),
            candidates: forward.candidates,
        };
    }

    let reversed_pattern = reverse_pattern(pattern);
    let backward = plan_pattern_start(&reversed_pattern, mt);
    let reverse_is_better = backward.estimated_rows < forward.estimated_rows
        || (backward.estimated_rows == forward.estimated_rows
            && access_path_key(&backward.access_path) < access_path_key(&forward.access_path));
    if reverse_is_better {
        MatchPlan {
            access_path: backward.access_path,
            estimated_rows: backward.estimated_rows,
            reversed: true,
            pattern: reversed_pattern,
            candidates: backward.candidates,
        }
    } else {
        MatchPlan {
            access_path: forward.access_path,
            estimated_rows: forward.estimated_rows,
            reversed: false,
            pattern: pattern.clone(),
            candidates: forward.candidates,
        }
    }
}

fn plan_pattern_start<T: VectorType>(pattern: &TqlPattern, mt: &MemTable<T>) -> NodeAccessPlan {
    let node = &pattern.nodes[0];
    if let Some(filter) = &node.filter {
        return plan_match_node_filter(filter, mt);
    }
    if let Some(edge) = pattern.edges.first()
        && !edge.labels.is_empty()
        && edge.hop_range.is_none_or(|range| range.min > 0)
    {
        let candidates = label_candidates(edge, mt);
        return NodeAccessPlan {
            access_path: AccessPath::EdgeLabelIndex {
                labels: edge.labels.clone(),
            },
            estimated_rows: candidates.len(),
            candidates,
        };
    }
    NodeAccessPlan {
        access_path: AccessPath::FullNodeScan,
        estimated_rows: mt.node_count(),
        candidates: Vec::new(),
    }
}

pub(crate) fn plan_match_node_filter<T: VectorType>(
    filter: &Filter,
    mt: &MemTable<T>,
) -> NodeAccessPlan {
    if let Some(id) = extract_id(filter) {
        let candidates = mt
            .contains(id)
            .then_some(id)
            .into_iter()
            .collect::<Vec<_>>();
        return NodeAccessPlan {
            access_path: AccessPath::PrimaryKey { id },
            estimated_rows: candidates.len(),
            candidates,
        };
    }
    match payload_candidate_filter(filter) {
        Some(filter) => plan_filter_with_limit(&filter, Some(usize::MAX), mt),
        None => NodeAccessPlan {
            access_path: AccessPath::FullNodeScan,
            estimated_rows: mt.node_count(),
            candidates: Vec::new(),
        },
    }
}

/// 结构 ID 的事实来自节点目录；Payload 索引仅裁剪可独立成立的普通字段条件。
fn payload_candidate_filter(filter: &Filter) -> Option<Filter> {
    match filter {
        Filter::And(filters) => {
            let parts = filters
                .iter()
                .filter_map(payload_candidate_filter)
                .collect::<Vec<_>>();
            (!parts.is_empty()).then_some(Filter::And(parts))
        }
        Filter::Or(filters) => filters
            .iter()
            .map(payload_candidate_filter)
            .collect::<Option<Vec<_>>>()
            .map(Filter::Or),
        _ if filter.field_name() == Some("id") => None,
        _ => Some(filter.clone()),
    }
}

fn is_single_ordered_range(filter: &Filter) -> bool {
    matches!(
        filter,
        Filter::Gt(..) | Filter::Gte(..) | Filter::Lt(..) | Filter::Lte(..) | Filter::Range(..)
    )
}

pub(super) fn ordered_range(filter: &Filter) -> Option<(&str, Ordering, bool, serde_json::Value)> {
    fn exact_ordered_bound(value: serde_json::Value) -> Option<serde_json::Value> {
        const MAX_EXACT_INTEGER: u64 = 1u64 << 53;
        let precise = value
            .as_i64()
            .map(|number| number.unsigned_abs() < MAX_EXACT_INTEGER)
            .or_else(|| value.as_u64().map(|number| number < MAX_EXACT_INTEGER))
            .unwrap_or_else(|| {
                value.as_f64().is_none_or(|number| {
                    number.is_finite() && number.abs() < MAX_EXACT_INTEGER as f64
                })
            });
        precise.then_some(value)
    }
    fn legacy_bound(number: f64) -> Option<serde_json::Value> {
        number
            .is_finite()
            .then(|| serde_json::json!(number))
            .and_then(exact_ordered_bound)
    }

    match filter {
        Filter::Gt(field, value) => Some((field, Ordering::Greater, false, legacy_bound(*value)?)),
        Filter::Gte(field, value) => Some((field, Ordering::Greater, true, legacy_bound(*value)?)),
        Filter::Lt(field, value) => Some((field, Ordering::Less, false, legacy_bound(*value)?)),
        Filter::Lte(field, value) => Some((field, Ordering::Less, true, legacy_bound(*value)?)),
        Filter::Range(field, op, value) => {
            let value = match value {
                crate::filter::ComparableValue::Number(value) => {
                    exact_ordered_bound(serde_json::Value::Number(value.clone()))?
                }
                crate::filter::ComparableValue::String(value) => serde_json::json!(value),
            };
            let (ordering, inclusive) = match op {
                crate::filter::RangeOp::Gt => (Ordering::Greater, false),
                crate::filter::RangeOp::Gte => (Ordering::Greater, true),
                crate::filter::RangeOp::Lt => (Ordering::Less, false),
                crate::filter::RangeOp::Lte => (Ordering::Less, true),
            };
            Some((field, ordering, inclusive, value))
        }
        Filter::And(filters) => filters.iter().find_map(ordered_range),
        _ => None,
    }
}

fn constant_filter_plan<T: VectorType>(
    filter: &Filter,
    mt: &MemTable<T>,
    materialize_scan: bool,
) -> Option<NodeAccessPlan> {
    let value = constant_filter(filter)?;
    Some(NodeAccessPlan {
        access_path: if value {
            AccessPath::FullNodeScan
        } else {
            AccessPath::EmptyResult
        },
        estimated_rows: if value { mt.node_count() } else { 0 },
        candidates: if value && materialize_scan {
            mt.all_node_ids()
        } else {
            Vec::new()
        },
    })
}

fn constant_filter(filter: &Filter) -> Option<bool> {
    match filter {
        Filter::In(_, values) if values.is_empty() => Some(false),
        Filter::Nin(_, values) if values.is_empty() => Some(true),
        Filter::And(parts) | Filter::Or(parts) => {
            let identity = matches!(filter, Filter::And(_));
            let mut result = Some(identity);
            for part in parts {
                match constant_filter(part) {
                    Some(value) if value != identity => return Some(value),
                    None => result = None,
                    _ => {}
                }
            }
            result
        }
        _ => None,
    }
}

#[path = "bitmap_candidates.rs"]
pub(crate) mod bitmap;

fn filter_equalities(filter: &Filter) -> Vec<(String, serde_json::Value)> {
    match filter {
        Filter::Eq(field, value) => vec![(field.clone(), value.clone())],
        Filter::And(filters) => filters.iter().flat_map(filter_equalities).collect(),
        _ => Vec::new(),
    }
}

fn label_candidates<T: VectorType>(edge: &TqlEdgePattern, mt: &MemTable<T>) -> Vec<NodeId> {
    let mut candidates = HashSet::new();
    for label in &edge.labels {
        for &(source, target) in mt.get_edges_by_label(label) {
            match edge.direction {
                EdgeDirection::Forward => {
                    candidates.insert(source);
                }
                EdgeDirection::Backward => {
                    candidates.insert(target);
                }
                EdgeDirection::Both => {
                    candidates.insert(source);
                    candidates.insert(target);
                }
            }
        }
    }
    let mut candidates: Vec<_> = candidates.into_iter().collect();
    candidates.sort_unstable();
    candidates
}

fn reverse_pattern(pattern: &TqlPattern) -> TqlPattern {
    TqlPattern {
        nodes: pattern.nodes.iter().cloned().rev().collect(),
        edges: pattern
            .edges
            .iter()
            .cloned()
            .rev()
            .map(|mut edge| {
                edge.direction = match edge.direction {
                    EdgeDirection::Forward => EdgeDirection::Backward,
                    EdgeDirection::Backward => EdgeDirection::Forward,
                    EdgeDirection::Both => EdgeDirection::Both,
                };
                edge
            })
            .collect(),
    }
}

fn access_path_key(path: &AccessPath) -> (u8, String) {
    match path {
        AccessPath::Candidates { grouped } => (0, grouped.to_string()),
        AccessPath::NamedGraphMembers { graph_ids } => (7, graph_ids.join("\0")),
        AccessPath::PrimaryKey { id } => (0, id.to_string()),
        AccessPath::PropertyIndex { field } => (1, field.clone()),
        AccessPath::OrderedPropertyIndex { field, descending } => {
            (2, format!("{field}:{descending}"))
        }
        AccessPath::CompositePropertyIndex { fields } => (3, fields.join("\0")),
        AccessPath::BitmapPropertyIndex { fields } => (4, fields.join("\0")),
        AccessPath::NgramPropertyIndex { field } => (5, field.clone()),
        AccessPath::PropertyIndexIntersection { fields } => (6, fields.join("\0")),
        AccessPath::EdgeLabelIndex { labels } => (7, labels.join("\0")),
        AccessPath::ColdPayloadScan => (8, String::new()),
        AccessPath::EmptyResult => (0, String::new()),
        AccessPath::FullNodeScan => (9, String::new()),
    }
}

fn extract_id(filter: &Filter) -> Option<NodeId> {
    match filter {
        Filter::Eq(field, value) if field == "id" => value.as_u64(),
        Filter::And(filters) => filters.iter().find_map(extract_id),
        _ => None,
    }
}

pub fn describe_node_pattern(node: &TqlNodePattern) -> String {
    node.var.clone().unwrap_or_else(|| "_".to_owned())
}
