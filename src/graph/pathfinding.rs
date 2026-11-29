//! 图谱路径算法模块
//!
//! 提供 BFS 最短路径、可变长路径遍历、全路径枚举等图查询算法。
//! 所有算法接收 `&impl GraphRead<T>` 只读引用，不修改状态。

use crate::VectorType;
use crate::error::Result;
use crate::graph::budget::{BudgetDimension, TraversalBudget, TraversalMetrics, exhausted};
use crate::graph::view::GraphRead;
use crate::node::NodeId;
use crate::storage::memtable::MemTable;
use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};

/// 路径查询结果：一条从起点到终点的完整节点链
pub type Path = Vec<NodeId>;

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct ShortestPathOutput {
    pub path: Option<Path>,
    pub metrics: TraversalMetrics,
    pub truncated: bool,
    pub bidirectional: bool,
}

pub fn shortest_path_bidirectional<T: VectorType>(
    mt: &MemTable<T>,
    src: NodeId,
    dst: NodeId,
    label_filter: Option<&str>,
    budget: &TraversalBudget,
) -> Result<ShortestPathOutput> {
    shortest_path_bidirectional_view(
        mt,
        src,
        dst,
        label_filter,
        budget,
        TraversalMetrics::default(),
    )
}

pub(crate) fn shortest_path_bidirectional_view<T: VectorType>(
    mt: &impl GraphRead<T>,
    src: NodeId,
    dst: NodeId,
    label_filter: Option<&str>,
    budget: &TraversalBudget,
    mut metrics: TraversalMetrics,
) -> Result<ShortestPathOutput> {
    let control = crate::request::control().unwrap_or_default();
    control.check()?;
    budget.validate()?;
    mt.ensure_readable()?;
    if !mt.contains(src) {
        return Err(crate::error::TriviumError::NodeNotFound(src));
    }
    if !mt.contains(dst) {
        return Err(crate::error::TriviumError::NodeNotFound(dst));
    }
    if metrics.visited_nodes >= budget.max_visited_nodes {
        return Ok(ShortestPathOutput {
            path: None,
            metrics,
            truncated: exhausted(budget, BudgetDimension::VisitedNodes, metrics)?,
            bidirectional: true,
        });
    }
    metrics.visited_nodes += 1;
    metrics.peak_frontier_size = metrics.peak_frontier_size.max(1);
    if src == dst {
        let _workspace = mt.facts().reserve_instance_workspace(size_of::<NodeId>())?;
        return Ok(ShortestPathOutput {
            path: Some(vec![src]),
            metrics,
            truncated: false,
            bidirectional: true,
        });
    }
    let exhausted_dimension = if metrics.visited_nodes >= budget.max_visited_nodes {
        Some(BudgetDimension::VisitedNodes)
    } else if budget.max_frontier_size < 2 {
        Some(BudgetDimension::FrontierSize)
    } else {
        None
    };
    if let Some(dimension) = exhausted_dimension {
        return Ok(ShortestPathOutput {
            path: None,
            metrics,
            truncated: exhausted(budget, dimension, metrics)?,
            bidirectional: true,
        });
    }
    let mut workspace = mt
        .facts()
        .reserve_instance_workspace(path_workspace_bytes(2))?;
    let mut forward = HashMap::from([(src, (0usize, None))]);
    let mut backward = HashMap::from([(dst, (0usize, None))]);
    let mut forward_frontier = vec![src];
    let mut backward_frontier = vec![dst];
    metrics.visited_nodes += 1;
    metrics.peak_frontier_size = metrics.peak_frontier_size.max(2);
    let mut truncated = false;
    let mut best_meeting: Option<(usize, NodeId)> = None;

    while !forward_frontier.is_empty() && !backward_frontier.is_empty() {
        crate::graph::budget::check_control(&control)?;
        let combined_depth = forward[&forward_frontier[0]].0 + backward[&backward_frontier[0]].0;
        if best_meeting.is_some_and(|(distance, _)| combined_depth >= distance) {
            break;
        }
        if combined_depth >= budget.max_depth {
            if exhausted(budget, BudgetDimension::Depth, metrics)? {
                truncated = true;
            }
            break;
        }
        let expand_forward = forward_frontier.len() <= backward_frontier.len();
        let frontier = if expand_forward {
            &forward_frontier
        } else {
            &backward_frontier
        };
        let mut next_frontier = Vec::new();
        for &current in frontier {
            crate::graph::budget::check_control(&control)?;
            let current_depth = if expand_forward {
                forward[&current].0
            } else {
                backward[&current].0
            };
            let edges: Box<dyn Iterator<Item = (NodeId, &crate::node::Edge)> + '_> =
                if expand_forward {
                    Box::new(
                        mt.get_edges(current)
                            .unwrap_or_default()
                            .iter()
                            .map(|edge| (edge.target_id, edge)),
                    )
                } else {
                    Box::new(mt.get_incoming_sources(current).iter().flat_map(|source| {
                        mt.edges_between(*source, current)
                            .iter()
                            .map(move |edge| (*source, edge))
                    }))
                };
            let mut neighbor_space = mt.facts().reserve_instance_workspace(0)?;
            let mut neighbors = Vec::new();
            for (neighbor, edge) in edges {
                crate::graph::budget::check_control(&control)?;
                if metrics.examined_edges >= budget.max_examined_edges {
                    truncated = exhausted(budget, BudgetDimension::ExaminedEdges, metrics)?;
                    break;
                }
                metrics.examined_edges += 1;
                if label_filter.is_none_or(|label| edge.label == label) {
                    if neighbors.len() == neighbors.capacity() {
                        let capacity = neighbors.len().saturating_mul(2).max(4);
                        mt.facts().resize_instance_workspace(
                            &mut neighbor_space,
                            capacity.saturating_mul(size_of::<NodeId>()),
                        )?;
                    }
                    neighbors.push(neighbor);
                }
            }
            neighbors.sort_unstable();
            neighbors.dedup();
            for neighbor in neighbors {
                crate::graph::budget::check_control(&control)?;
                let (own, other) = if expand_forward {
                    (&mut forward, &backward)
                } else {
                    (&mut backward, &forward)
                };
                if !own.contains_key(&neighbor) {
                    let newly_visited = !other.contains_key(&neighbor);
                    if newly_visited && metrics.visited_nodes >= budget.max_visited_nodes {
                        if exhausted(budget, BudgetDimension::VisitedNodes, metrics)? {
                            truncated = true;
                        }
                        break;
                    }
                    let next_size =
                        next_frontier
                            .len()
                            .saturating_add(1)
                            .saturating_add(if expand_forward {
                                backward_frontier.len()
                            } else {
                                forward_frontier.len()
                            });
                    if next_size > budget.max_frontier_size {
                        truncated = exhausted(budget, BudgetDimension::FrontierSize, metrics)?;
                        break;
                    }
                    admit_path_nodes(mt.facts(), &mut workspace, own.len() + other.len() + 1)?;
                    own.insert(neighbor, (current_depth + 1, Some(current)));
                    metrics.visited_nodes += usize::from(newly_visited);
                    metrics.depth_reached = metrics.depth_reached.max(current_depth + 1);
                    next_frontier.push(neighbor);
                    metrics.peak_frontier_size = metrics.peak_frontier_size.max(next_size);
                }
                if let Some(&(other_depth, _)) = other.get(&neighbor) {
                    let own_depth = own[&neighbor].0;
                    let candidate = (own_depth + other_depth, neighbor);
                    if best_meeting.is_none_or(|best| candidate < best) {
                        best_meeting = Some(candidate);
                    }
                }
            }
            if truncated {
                break;
            }
        }
        if truncated {
            break;
        }
        next_frontier.sort_unstable();
        next_frontier.dedup();
        if expand_forward {
            forward_frontier = next_frontier;
        } else {
            backward_frontier = next_frontier;
        }
    }

    Ok(ShortestPathOutput {
        path: best_meeting
            .map(|(_, meeting)| reconstruct_bidirectional(meeting, &forward, &backward)),
        metrics,
        truncated,
        bidirectional: true,
    })
}

fn reconstruct_bidirectional(
    meeting: NodeId,
    forward: &HashMap<NodeId, (usize, Option<NodeId>)>,
    backward: &HashMap<NodeId, (usize, Option<NodeId>)>,
) -> Path {
    let mut left = vec![meeting];
    let mut current = meeting;
    while let Some(parent) = forward[&current].1 {
        left.push(parent);
        current = parent;
    }
    left.reverse();
    current = meeting;
    while let Some(parent) = backward[&current].1 {
        left.push(parent);
        current = parent;
    }
    left
}

/// BFS 最短路径：找到从 src 到 dst 的最短节点序列
///
/// - 如果 `label_filter` 为 Some，只沿匹配标签的边行走
/// - `max_depth` 限制最大搜索深度，防止在大图上无限扩展
/// - 返回 None 表示在 max_depth 跳内不可达
///
/// 时间复杂度：O(V + E)，其中 V/E 为 max_depth 范围内的可达子图规模
pub fn shortest_path<T: VectorType>(
    mt: &MemTable<T>,
    src: NodeId,
    dst: NodeId,
    max_depth: usize,
    label_filter: Option<&str>,
) -> Option<Path> {
    shortest_path_checked(mt, src, dst, max_depth, label_filter, |_, _| {
        Ok::<_, std::convert::Infallible>(())
    })
    .unwrap_or_else(|never| match never {})
}

// 父节点哈希表、双前沿和回溯路径按扩容峰值预留。邻接临时表另行计量。
fn path_workspace_bytes(nodes: usize) -> usize {
    nodes
        .max(4)
        .checked_next_power_of_two()
        .unwrap_or(usize::MAX)
        .saturating_mul(4 * size_of::<(NodeId, usize, Option<NodeId>)>() + 4 * size_of::<NodeId>())
}

pub(crate) fn admit_path_nodes<T: VectorType>(
    mt: &MemTable<T>,
    lease: &mut crate::resources::RequestWorkspace,
    nodes: usize,
) -> Result<()> {
    let bytes = path_workspace_bytes(nodes);
    if nodes > 0 && bytes > lease.bytes() {
        mt.resize_instance_workspace(lease, bytes)?;
    }
    Ok(())
}

pub(crate) fn shortest_path_checked<T: VectorType, E>(
    mt: &impl GraphRead<T>,
    src: NodeId,
    dst: NodeId,
    max_depth: usize,
    label_filter: Option<&str>,
    mut check: impl FnMut(usize, usize) -> std::result::Result<(), E>,
) -> std::result::Result<Option<Path>, E> {
    let mut scanned = 0usize;
    check(0, 0)?;
    if !mt.contains(src) || !mt.contains(dst) {
        return Ok(None);
    }
    check(1, 0)?;
    if src == dst {
        return Ok(Some(vec![src]));
    }
    let mut parents = HashMap::from([(src, src)]);
    let mut queue = VecDeque::from([(src, 0usize)]);
    while let Some((id, depth)) = queue.pop_front() {
        check(parents.len(), scanned)?;
        if depth >= max_depth {
            break;
        }
        for edge in mt.get_edges(id).unwrap_or_default() {
            scanned += 1;
            check(parents.len(), scanned)?;
            if label_filter.is_some_and(|label| label != edge.label) {
                continue;
            }
            let next = edge.target_id;
            let next_count = parents.len() + 1;
            if parents.contains_key(&next) {
                continue;
            }
            check(next_count, scanned)?;
            parents.insert(next, id);
            if next == dst {
                let mut path = vec![dst];
                let mut current = dst;
                while current != src {
                    check(parents.len(), scanned)?;
                    current = parents[&current];
                    path.push(current);
                }
                path.reverse();
                return Ok(Some(path));
            }
            if depth + 1 < max_depth {
                queue.push_back((next, depth + 1));
            }
        }
    }
    Ok(None)
}

/// 可变长路径遍历：找到从 src 出发、跳数在 [min_depth, max_depth] 范围内的所有可达终点
///
/// - 如果 `label_filter` 为 Some，只沿匹配标签的边行走
/// - 使用 DFS + visited 集合防环
/// - `limit` 限制最大返回路径数，防止组合爆炸
///
/// 返回所有满足深度约束的 (终点 ID, 路径) 对
pub fn variable_length_paths<T: VectorType>(
    mt: &MemTable<T>,
    src: NodeId,
    min_depth: usize,
    max_depth: usize,
    label_filter: Option<&str>,
    limit: usize,
) -> Vec<(NodeId, Path)> {
    variable_length_paths_view(mt, src, min_depth, max_depth, label_filter, limit)
}

pub(crate) fn variable_length_paths_view<T: VectorType>(
    mt: &impl GraphRead<T>,
    src: NodeId,
    min_depth: usize,
    max_depth: usize,
    label_filter: Option<&str>,
    limit: usize,
) -> Vec<(NodeId, Path)> {
    if limit == 0 || min_depth > max_depth || !mt.contains(src) {
        return Vec::new();
    }
    let mut paths = Vec::new();
    let mut path = vec![src];
    let mut visited = HashSet::from([src]);
    let mut stack = vec![mt.get_edges(src).unwrap_or_default().iter()];
    if min_depth == 0 {
        paths.push((src, path.clone()));
    }
    while paths.len() < limit {
        let Some(edges) = stack.last_mut() else { break };
        if path.len() - 1 < max_depth
            && let Some(edge) = edges.next()
        {
            if label_filter.is_some_and(|label| edge.label != label)
                || !visited.insert(edge.target_id)
            {
                continue;
            }
            let next_depth = path.len();
            path.push(edge.target_id);
            if next_depth >= min_depth {
                paths.push((edge.target_id, path.clone()));
            }
            stack.push(mt.get_edges(edge.target_id).unwrap_or_default().iter());
        } else {
            stack.pop();
            visited.remove(&path.pop().expect("路径与游标栈同步"));
        }
    }
    paths
}

#[derive(Debug, Clone, PartialEq, serde::Serialize)]
pub struct BoundedPath {
    pub nodes: Path,
    pub edge_weights: Vec<f32>,
    pub labels: Vec<String>,
    pub strength_product: f32,
    pub strength_average: f32,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize)]
pub struct BoundedPathsOutput {
    pub paths: Vec<BoundedPath>,
    pub metrics: TraversalMetrics,
    pub truncated: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BoundedPathConfig {
    pub max_depth: usize,
    pub max_paths: usize,
    pub label_sequence: Option<Vec<String>>,
    pub forbidden_nodes: BTreeSet<NodeId>,
}

/// 在统一遍历预算内确定性枚举简单路径，并计算边权强度。
pub fn bounded_all_paths<T: VectorType>(
    mt: &MemTable<T>,
    src: NodeId,
    dst: NodeId,
    config: &BoundedPathConfig,
    budget: &TraversalBudget,
) -> Result<BoundedPathsOutput> {
    let mut paths = Vec::new();
    let (metrics, truncated) = visit_bounded_paths(
        mt,
        src,
        dst,
        config,
        budget,
        TraversalMetrics::default(),
        |nodes, weights, labels| {
            paths.push(BoundedPath {
                nodes: nodes.to_vec(),
                edge_weights: weights.to_vec(),
                labels: labels.iter().map(|s| (*s).to_owned()).collect(),
                strength_product: path_product(weights)?,
                strength_average: path_average(weights),
            });
            Ok(())
        },
    )?;
    paths.sort_by(|left, right| left.nodes.cmp(&right.nodes));
    Ok(BoundedPathsOutput {
        paths,
        metrics,
        truncated,
    })
}

pub(crate) fn visit_bounded_paths<T: VectorType>(
    mt: &impl GraphRead<T>,
    src: NodeId,
    dst: NodeId,
    config: &BoundedPathConfig,
    budget: &TraversalBudget,
    mut metrics: TraversalMetrics,
    mut visit: impl FnMut(&[NodeId], &[f32], &[&str]) -> Result<()>,
) -> Result<(TraversalMetrics, bool)> {
    let control = crate::request::control().unwrap_or_default();
    control.check()?;
    budget.validate()?;
    mt.ensure_readable()?;
    if !mt.contains(src) {
        return Err(crate::error::TriviumError::NodeNotFound(src));
    }
    if !mt.contains(dst) {
        return Err(crate::error::TriviumError::NodeNotFound(dst));
    }
    if config.max_paths == 0 {
        return Err(crate::error::TriviumError::InvalidInput(
            "最大路径数必须大于 0 (max_paths must be greater than zero)".into(),
        ));
    }
    if config.forbidden_nodes.contains(&src) || config.forbidden_nodes.contains(&dst) {
        return Ok((metrics, false));
    }
    if metrics.visited_nodes >= budget.max_visited_nodes {
        return Ok((
            metrics,
            exhausted(budget, BudgetDimension::VisitedNodes, metrics)?,
        ));
    }
    metrics.visited_nodes += 1;
    metrics.peak_frontier_size = metrics.peak_frontier_size.max(1);
    let mut state = BoundedPathState {
        found: 0,
        visited: HashSet::from([src]),
        nodes: vec![src],
        weights: Vec::new(),
        labels: Vec::new(),
        metrics,
        truncated: false,
    };
    let mut stack = vec![path_frame(mt, src, dst, config, budget, &mut state, &mut visit)?.iter()];
    while !state.truncated {
        control.check()?;
        let Some(frame) = stack.last_mut() else { break };
        let Some(edge) = frame.next() else {
            stack.pop();
            if let Some(node) = state.nodes.pop() {
                state.visited.remove(&node);
            }
            state.weights.pop();
            state.labels.pop();
            continue;
        };
        if state.metrics.examined_edges >= budget.max_examined_edges {
            state.truncated = exhausted(budget, BudgetDimension::ExaminedEdges, state.metrics)?;
            break;
        }
        state.metrics.examined_edges += 1;
        let depth = state.weights.len();
        if config
            .label_sequence
            .as_ref()
            .is_some_and(|sequence| sequence.get(depth) != Some(&edge.label))
            || config.forbidden_nodes.contains(&edge.target_id)
            || state.visited.contains(&edge.target_id)
        {
            continue;
        }
        if depth >= budget.max_depth {
            state.truncated = exhausted(budget, BudgetDimension::Depth, state.metrics)?;
            break;
        }
        if state.metrics.visited_nodes >= budget.max_visited_nodes {
            state.truncated = exhausted(budget, BudgetDimension::VisitedNodes, state.metrics)?;
            break;
        }
        state.metrics.visited_nodes += 1;
        state.visited.insert(edge.target_id);
        state.nodes.push(edge.target_id);
        state.weights.push(edge.weight);
        state.labels.push(&edge.label);
        stack.push(
            path_frame(
                mt,
                edge.target_id,
                dst,
                config,
                budget,
                &mut state,
                &mut visit,
            )?
            .iter(),
        );
    }
    Ok((state.metrics, state.truncated))
}

struct BoundedPathState<'a> {
    found: usize,
    visited: HashSet<NodeId>,
    nodes: Vec<NodeId>,
    weights: Vec<f32>,
    labels: Vec<&'a str>,
    metrics: TraversalMetrics,
    truncated: bool,
}

pub(crate) fn path_average(weights: &[f32]) -> f32 {
    if weights.is_empty() {
        return 1.0;
    }
    let mut sum = crate::numeric::ExactSum::default();
    for &weight in weights {
        sum.push_float(f64::from(weight));
    }
    sum.into_f32(weights.len())
}

pub(crate) fn path_product(weights: &[f32]) -> Result<f32> {
    let mut significand = 1.0;
    let mut exponent = 0i128;
    let mut negative = false;
    let mut zero = false;
    for &weight in weights {
        negative ^= weight.is_sign_negative();
        if weight == 0.0 {
            zero = true;
            continue;
        }
        // 有限的非零 f32 扩宽后均为正规 f64。分开累乘尾数和二进制指数。
        let bits = f64::from(weight.abs()).to_bits();
        exponent += i128::from(bits >> 52) - 1023;
        significand *= f64::from_bits((bits & ((1 << 52) - 1)) | (1023 << 52));
        if significand >= 2.0 {
            significand *= 0.5;
            exponent += 1;
        }
    }
    // 完成累乘后再收窄到 f32，包含次正规值及其舍入边界。
    let magnitude = if zero || exponent < -150 {
        0.0
    } else if exponent > 127 {
        f32::INFINITY
    } else {
        (significand * 2.0f64.powi(exponent as i32)) as f32
    };
    if !magnitude.is_finite() {
        return Err(crate::TriviumError::QueryExecution(
            "路径强度乘积超出有限 f32 范围 (Path strength product exceeds finite f32 range)".into(),
        ));
    }
    Ok(if negative { -magnitude } else { magnitude })
}

fn path_frame<'a, T: VectorType>(
    mt: &'a impl GraphRead<T>,
    current: NodeId,
    dst: NodeId,
    config: &BoundedPathConfig,
    budget: &TraversalBudget,
    state: &mut BoundedPathState<'a>,
    visit: &mut impl FnMut(&[NodeId], &[f32], &[&str]) -> Result<()>,
) -> Result<&'a [crate::node::Edge]> {
    let depth = state.weights.len();
    state.metrics.depth_reached = state.metrics.depth_reached.max(depth);
    if current == dst {
        if config
            .label_sequence
            .as_ref()
            .is_some_and(|labels| labels.len() != depth)
        {
            return Ok(&[]);
        }
        if state.found == config.max_paths {
            state.truncated = true;
            return Ok(&[]);
        }
        visit(&state.nodes, &state.weights, &state.labels)?;
        state.found += 1;
        return Ok(&[]);
    }
    if depth >= config.max_depth
        || config
            .label_sequence
            .as_ref()
            .is_some_and(|labels| labels.len() == depth)
    {
        return Ok(&[]);
    }
    let outgoing = mt.get_edges(current).unwrap_or_default();
    if outgoing.len() > budget.max_frontier_size {
        state.truncated = exhausted(budget, BudgetDimension::FrontierSize, state.metrics)?;
        return Ok(&[]);
    }
    state.metrics.peak_frontier_size = state.metrics.peak_frontier_size.max(outgoing.len());
    Ok(outgoing)
}

/// 全路径枚举：找到从 src 到 dst 的所有路径（不允许环路）
///
/// - 如果 `label_filter` 为 Some，只沿匹配标签的边行走
/// - `max_depth` 限制最大路径长度
/// - `limit` 限制最大返回路径数（熔断防护）
///
/// 用于溯源研判：列出两个实体之间的所有可能关联链路
pub fn all_paths<T: VectorType>(
    mt: &MemTable<T>,
    src: NodeId,
    dst: NodeId,
    max_depth: usize,
    label_filter: Option<&str>,
    limit: usize,
) -> Vec<Path> {
    all_paths_view(mt, src, dst, max_depth, label_filter, limit)
}

pub(crate) fn all_paths_view<T: VectorType>(
    mt: &impl GraphRead<T>,
    src: NodeId,
    dst: NodeId,
    max_depth: usize,
    label_filter: Option<&str>,
    limit: usize,
) -> Vec<Path> {
    let mut results = Vec::new();
    if max_depth == 0 || limit == 0 || src == dst {
        return results;
    }
    let mut path = vec![src];
    let mut visited = HashSet::from([src]);
    let mut stack = vec![mt.get_edges(src).unwrap_or_default().iter()];
    while let Some(frame) = stack.last_mut() {
        let Some(edge) = frame.next() else {
            stack.pop();
            if let Some(node) = path.pop() {
                visited.remove(&node);
            }
            continue;
        };
        let next = edge.target_id;
        if label_filter.is_some_and(|label| label != edge.label) || visited.contains(&next) {
            continue;
        }
        if next == dst {
            path.push(dst);
            results.push(path.clone());
            path.pop();
            if results.len() == limit {
                break;
            }
        } else if path.len() < max_depth {
            visited.insert(next);
            path.push(next);
            stack.push(mt.get_edges(next).unwrap_or_default().iter());
        }
    }
    results
}

/// K-hop 邻域：从 src 出发，返回 K 跳范围内的所有可达节点及其最短距离
///
/// 用于影响力范围评估、事件扩散分析等场景。
pub fn k_hop_neighbors<T: VectorType>(
    mt: &MemTable<T>,
    src: NodeId,
    k: usize,
    label_filter: Option<&str>,
) -> HashMap<NodeId, usize> {
    k_hop_neighbors_view(mt, src, k, label_filter)
}

pub(crate) fn k_hop_neighbors_view<T: VectorType>(
    mt: &impl GraphRead<T>,
    src: NodeId,
    k: usize,
    label_filter: Option<&str>,
) -> HashMap<NodeId, usize> {
    if !mt.contains(src) {
        return HashMap::new();
    }
    let mut distances: HashMap<NodeId, usize> = HashMap::new();
    distances.insert(src, 0);

    let mut queue: VecDeque<(NodeId, usize)> = VecDeque::new();
    queue.push_back((src, 0));

    while let Some((current, depth)) = queue.pop_front() {
        if depth >= k {
            continue;
        }

        if let Some(edges) = mt.get_edges(current) {
            for edge in edges {
                if let Some(lf) = label_filter
                    && edge.label != lf
                {
                    continue;
                }

                let next = edge.target_id;
                if let std::collections::hash_map::Entry::Vacant(e) = distances.entry(next) {
                    e.insert(depth + 1);
                    queue.push_back((next, depth + 1));
                }
            }
        }
    }

    distances
}
