//! TQL 统一查询执行器
//!
//! 将 TqlQuery AST 在同一事实读视图上执行，支持统一节点、文档与图入口：
//! - MATCH: 图模式匹配（含可变长路径、多标签边）
//! - FIND: 文档过滤扫描
//! - SEARCH: 向量检索 + 图扩散（桥接到现有管线）
//! - TEXT / DOCUMENTS: 文本或文档来源及其证据
//! - CANDIDATES: 指定节点或分组的精确评分
//! - GRAPH 前缀: 命名图与默认图的显式拓扑作用域
//!
//! DML 写操作通过 execute_tql_mutation() 生成 MutationOp 指令，
//! 由 Database 层统一执行并写入 WAL。

#[path = "tql_match.rs"]
mod matching;
#[path = "tql_memory.rs"]
mod memory;
#[path = "tql_return.rs"]
mod returning;
use memory::QueryMemory;

use super::pipeline::BindingValue as RuntimeValue;
use super::planner::{
    AccessPath, NodeAccessPlan, plan_filter_with_limit, plan_match_node_filter, plan_match_scan,
};
use super::tql_ast::*;
use super::tql_source::{QueryOrigin, SourceSelector, TqlSource};
use crate::VectorType;
use crate::error::{QueryErrorStage, TriviumError};
use crate::filter::Filter;
use crate::graph::view::GraphRead;
use crate::node::{EdgeView, Node, NodeId};
use crate::storage::memtable::MemTable;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::time::Instant;

type AdviceEntry = (String, crate::index::property::PropertyIndexKind);
type ScanAdvice = Arc<std::sync::OnceLock<Vec<AdviceEntry>>>;

#[derive(Debug, Clone, Default)]
pub struct QueryControl {
    scan_advice: Option<ScanAdvice>,
    cancelled: Arc<AtomicBool>,
    deadline: Option<Instant>,
    additional: Vec<(Arc<AtomicBool>, Option<Instant>)>,
}

impl QueryControl {
    pub fn with_deadline(deadline: Instant) -> Self {
        Self {
            scan_advice: None,
            cancelled: Arc::new(AtomicBool::new(false)),
            deadline: Some(deadline),
            additional: Vec::new(),
        }
    }

    /// 收集单次查询的入口扫描建议。复用取消句柄时，各次收集独立。
    pub fn collecting_index_advice<R, E>(
        &self,
        execute: impl FnOnce(Self) -> Result<R, E>,
    ) -> Result<(R, Vec<AdviceEntry>), E> {
        let slot = Arc::new(std::sync::OnceLock::new());
        let mut control = self.clone();
        control.scan_advice = Some(slot.clone());
        let result = execute(control)?;
        let advice = Arc::unwrap_or_clone(slot).into_inner().unwrap_or_default();
        Ok((result, advice))
    }

    pub fn cancel(&self) {
        self.cancelled.store(true, Ordering::Release);
    }

    /// 传输层取消与内核预算共用同一标志，外部 deadline 只能缩短会话预算。
    pub(crate) fn bounded_by(&self, deadline: Instant) -> Self {
        Self {
            scan_advice: self.scan_advice.clone(),
            cancelled: self.cancelled.clone(),
            deadline: Some(
                self.deadline
                    .map_or(deadline, |current| current.min(deadline)),
            ),
            additional: self.additional.clone(),
        }
    }

    pub(crate) fn combined_with(&self, other: &Self) -> Self {
        let mut combined = self.clone();
        for (cancelled, deadline) in std::iter::once((&other.cancelled, other.deadline)).chain(
            other
                .additional
                .iter()
                .map(|(flag, deadline)| (flag, *deadline)),
        ) {
            if Arc::ptr_eq(&combined.cancelled, cancelled) && combined.deadline == deadline {
                continue;
            }
            if !combined
                .additional
                .iter()
                .any(|(flag, bound)| Arc::ptr_eq(flag, cancelled) && *bound == deadline)
            {
                combined.additional.push((cancelled.clone(), deadline));
            }
        }
        combined
    }

    pub fn check(&self) -> Result<(), TriviumError> {
        // 同一检查点同时观察到取消与期限到期时，期限原因优先。
        if self
            .deadline
            .is_some_and(|deadline| Instant::now() >= deadline)
            || self
                .additional
                .iter()
                .any(|(_, deadline)| deadline.is_some_and(|deadline| Instant::now() >= deadline))
        {
            Err(TriviumError::QueryDeadlineExceeded)
        } else if self.cancelled.load(Ordering::Acquire)
            || self
                .additional
                .iter()
                .any(|(flag, _)| flag.load(Ordering::Acquire))
        {
            Err(TriviumError::QueryCancelled)
        } else {
            Ok(())
        }
    }
}

/// 兼容的节点查询结果：每行是一组变量绑定 → 节点快照。
pub type TqlResult<T> = Vec<HashMap<String, Node<T>>>;

/// TQL 一等查询值。
#[derive(Debug, Clone)]
pub enum TqlValue<T> {
    Node(Node<T>),
    Edge(EdgeView),
    Int(i64),
    UInt(u64),
    Float(f64),
    String(String),
    Bool(bool),
    Path(Vec<NodeId>),
    List(Vec<serde_json::Value>),
    Object(serde_json::Map<String, serde_json::Value>),
    Null,
}

impl<T> TqlValue<T> {
    /// 返回节点值；标量值返回 `None`。
    pub fn as_node(&self) -> Option<&Node<T>> {
        match self {
            Self::Node(node) => Some(node),
            _ => None,
        }
    }

    /// 消费并提取节点值；标量值原样返回。
    pub fn into_node(self) -> Result<Node<T>, Self> {
        match self {
            Self::Node(node) => Ok(node),
            value => Err(value),
        }
    }
}

/// 支持节点与标量列的统一查询结果。
pub type TqlValueResult<T> = Vec<HashMap<String, TqlValue<T>>>;

/// TQL 写操作结果
#[derive(Debug, Clone)]
pub struct TqlMutResult {
    /// 受影响的行数
    pub affected: usize,
    /// 新创建的节点 ID 列表
    pub created_ids: Vec<NodeId>,
}

/// 写操作指令（由执行器生成，Database 层应用）
#[derive(Debug, Clone)]
pub enum MutationOp<T: VectorType> {
    /// 创建节点：(变量名, 零向量, payload)
    InsertNode {
        var: String,
        vector: Vec<T>,
        payload: serde_json::Value,
    },
    /// 创建边
    LinkEdge {
        src_id: NodeId,
        dst_id: NodeId,
        src_var: String,
        dst_var: String,
        label: String,
        weight: f32,
    },
    /// 更新向量
    UpdateVector { id: NodeId, vector: Vec<T> },
    /// 更新字段
    UpdatePayload {
        id: NodeId,
        payload: serde_json::Value,
    },
    /// 删除节点（detach=true 时自动断边）
    DeleteNode { id: NodeId, detach: bool },
}

/// 执行器步数预算；与结果行上限分离。
const MAX_BUDGET: usize = 100_000;
const DEFAULT_EDGE_ROW_LIMIT: usize = 5_000;

#[derive(Debug, Clone, Default)]
pub struct TqlLimits {
    pub max_query_rows: Option<usize>,
    pub row_overflow: crate::database::RowOverflowPolicy,
    pub memory_limit: usize,
    pub query_control: Option<QueryControl>,
}

impl TqlLimits {
    fn with_request(mut self) -> Self {
        if let Some(parent) = crate::request::control() {
            self.query_control = Some(
                self.query_control
                    .map_or(parent.clone(), |control| control.combined_with(&parent)),
            );
        }
        self
    }

    fn check_cancelled(&self) -> Result<(), TriviumError> {
        self.query_control
            .as_ref()
            .map_or(Ok(()), QueryControl::check)
    }
}

/// 执行来源属于内核请求，独立于预算配置、取消句柄和 SDK 共享借用。
#[derive(Clone)]
struct ExecutionContext {
    graph: Option<Arc<crate::graph::view::ScopedGraph>>,
    limits: TqlLimits,
    source: Option<Arc<TqlSource>>,
    /// 内核生成的源查询沿原入口追溯，合成投影共享该来源。
    focus: Option<SourceSelector>,
}

impl std::ops::Deref for ExecutionContext {
    type Target = TqlLimits;
    fn deref(&self) -> &TqlLimits {
        &self.limits
    }
}

impl std::ops::DerefMut for ExecutionContext {
    fn deref_mut(&mut self) -> &mut TqlLimits {
        &mut self.limits
    }
}

impl ExecutionContext {
    fn prepare_graph<T: VectorType>(
        &mut self,
        query: &TqlQuery,
        mt: &MemTable<T>,
    ) -> Result<(), TriviumError> {
        if let Some(scope) = &query.graph_scope
            && self.graph.is_none()
        {
            let prepare = || {
                let inherited = crate::request::current();
                let request = self
                    .query_control
                    .as_ref()
                    .map(|control| {
                        crate::request::RequestContext::new(
                            inherited
                                .as_ref()
                                .map_or("tql_graph", |request| request.request_id()),
                            control.clone(),
                            false,
                        )
                    })
                    .transpose()?;
                let _scope = request
                    .as_ref()
                    .map(|request| request.enter())
                    .transpose()?;
                let scope = serde_json::from_value(scope.value()?).map_err(|error| {
                    crate::named_graph::invalid(
                        "graph_scope",
                        &format!("图作用域配置无效 (Invalid graph scope configuration): {error}"),
                    )
                })?;
                crate::graph::view::ScopedGraph::build(
                    mt,
                    &scope,
                    &Default::default(),
                    self.memory_limit,
                )
            };
            self.graph = Some(prepare().map_err(|error| {
                self.error(error, QueryErrorStage::Plan, SourceSelector::GraphScope)
            })?);
        }
        Ok(())
    }
    fn graph<'a, T: VectorType>(
        &'a self,
        mt: &'a MemTable<T>,
    ) -> crate::graph::view::GraphView<'a, T> {
        crate::graph::view::GraphView {
            facts: mt,
            scoped: self.graph.as_deref(),
        }
    }
    fn compose_memory<T: VectorType>(
        &self,
        query: &TqlQuery,
        mt: &MemTable<T>,
        memory: &QueryMemory,
        workspaces: &[crate::resources::RequestWorkspace],
    ) {
        if self.graph.is_some()
            || matches!(
                query.entry,
                QueryEntry::Documents { .. }
                    | QueryEntry::Pelorus { .. }
                    | QueryEntry::Candidates { .. }
            )
        {
            let bytes = workspaces.iter().fold(
                mt.resident_memory_bytes().saturating_add(
                    self.graph
                        .as_ref()
                        .map_or(0, |graph| graph.reserved_bytes()),
                ),
                |bytes, workspace| bytes.saturating_add(workspace.bytes()),
            );
            memory.include_external(bytes);
        }
    }
    fn origin(&self, selector: SourceSelector) -> Option<QueryOrigin> {
        self.source
            .as_ref()
            .map(|source| source.origin(self.focus.clone().unwrap_or(selector)))
    }

    fn for_entry(&self) -> Self {
        let mut context = self.clone();
        context.focus = Some(SourceSelector::Entry);
        context
    }

    fn error(
        &self,
        error: TriviumError,
        stage: QueryErrorStage,
        selector: SourceSelector,
    ) -> TriviumError {
        let error = match &self.source {
            Some(source) => source.locate_parameter_error(error),
            None => error,
        };
        match self.origin(selector) {
            Some(origin) => origin.error(error, stage),
            None => error.at_query_source(stage, None),
        }
    }
}

struct SourcedOperator<T: VectorType> {
    inner: Box<dyn crate::query::pipeline::PipelineOperator<T>>,
    origin: QueryOrigin,
}

impl<T: VectorType> crate::query::pipeline::PipelineOperator<T> for SourcedOperator<T> {
    fn workspace_rows(&self, mt: &MemTable<T>, input: usize) -> usize {
        self.inner.workspace_rows(mt, input)
    }
    fn uses_graph(&self) -> bool {
        self.inner.uses_graph()
    }
    fn name(&self) -> &'static str {
        self.inner.name()
    }
    fn apply(
        &self,
        input: crate::query::pipeline::NodeSet,
        context: &mut crate::query::pipeline::PipelineContext<'_, T>,
    ) -> Result<crate::query::pipeline::NodeSet, TriviumError> {
        self.inner.apply(input, context)
    }
    fn map_error(&self, error: TriviumError) -> TriviumError {
        self.origin
            .error(self.inner.map_error(error), QueryErrorStage::Execute)
    }
}

fn memory_row_cap<T: VectorType>(memory_limit: usize, mt: &MemTable<T>) -> usize {
    if memory_limit == 0 {
        return usize::MAX;
    }
    let per_row = mt
        .dim()
        .saturating_mul(std::mem::size_of::<T>())
        .saturating_add(256)
        .max(1);
    memory_limit / per_row
}

fn query_has_edges(query: &TqlQuery) -> bool {
    matches!(
        &query.entry,
        QueryEntry::Match { pattern } | QueryEntry::OptionalMatch { pattern }
            if !pattern.edges.is_empty()
    )
}

fn requested_row_limit<T: VectorType>(
    query: &TqlQuery,
    requires_full_input: bool,
    limits: &ExecutionContext,
    mt: &MemTable<T>,
) -> Result<(usize, bool), TriviumError> {
    if query.limit == Some(0) {
        return Ok((0, true));
    }
    let configured_cap = match limits.max_query_rows {
        Some(0) => usize::MAX,
        Some(value) => value,
        None if query_has_edges(query) => DEFAULT_EDGE_ROW_LIMIT,
        None => usize::MAX,
    };
    let memory_cap = if limits.memory_limit > 0 && counts_match_rows(query) {
        limits.memory_limit / 256
    } else {
        memory_row_cap(limits.memory_limit, mt)
    };
    if let Some(limit) = query.limit
        && limit
            .checked_add(query.offset.unwrap_or(0))
            .is_none_or(|rows| rows > memory_cap)
    {
        return Err(TriviumError::QueryRowBudgetExceeded { budget: memory_cap });
    }
    let user_limited = !requires_full_input && query.limit.is_some();
    let requested = if user_limited {
        query
            .limit
            .unwrap_or(0)
            .checked_add(query.offset.unwrap_or(0))
            .ok_or(TriviumError::QueryRowBudgetExceeded { budget: memory_cap })?
    } else {
        configured_cap.min(memory_cap)
    };
    if user_limited && requested > memory_cap {
        return Err(TriviumError::QueryRowBudgetExceeded { budget: memory_cap });
    }
    Ok((requested, user_limited))
}

fn requires_full_input(query: &TqlQuery, ordered_find: bool) -> bool {
    query.rank.is_some()
        || (!query.order_by.is_empty() && !ordered_find)
        || matches!(&query.returns, ReturnClause::Expressions(exprs) if exprs.iter().any(|expr| is_aggregate(&expr.kind) || expr.distinct))
}

fn is_aggregate(kind: &ReturnExprKind) -> bool {
    matches!(kind, ReturnExprKind::Aggregate(..))
}

fn is_count_star(kind: &ReturnExprKind) -> bool {
    matches!(kind, ReturnExprKind::Aggregate(AggFunc::Count, inner)
        if matches!(inner.as_ref(), ReturnExprKind::Var(var) if var == "*"))
}

fn counts_match_rows(query: &TqlQuery) -> bool {
    let ReturnClause::Expressions(items) = &query.returns else {
        return false;
    };
    matches!(
        query.entry,
        QueryEntry::Match { .. } | QueryEntry::OptionalMatch { .. }
    ) && query.rank.is_none()
        && query.pipeline.is_empty()
        && !items.is_empty()
        && items.iter().all(|item| is_count_star(&item.kind))
        && query.order_by.iter().all(|order| {
            matches!(&order.expr, TqlExpr::Variable(name)
            if items.iter().any(|item| item.alias.as_ref() == Some(name)))
        })
}

fn count_matches<T: VectorType>(
    scope: &returning::Scope<'_, T>,
) -> Result<Vec<returning::Row<T>>, TriviumError> {
    let returning::Scope {
        query,
        mt,
        limits,
        memory,
        ..
    } = *scope;
    let (pattern, optional) = match &query.entry {
        QueryEntry::Match { pattern } => (pattern, false),
        QueryEntry::OptionalMatch { pattern } => (pattern, true),
        _ => unreachable!(),
    };
    let mut count = matching::Count(0);
    (|| {
        if pattern.edges.iter().any(|edge| edge.var.is_some()) {
            visit_single_edge_rows(
                query,
                pattern,
                mt,
                limits,
                memory,
                MatchProjection::Identity,
                &mut count,
            )?;
        } else {
            let (cap, user_limited) = requested_row_limit(query, true, limits, mt)?;
            visit_matches(
                pattern,
                query,
                mt,
                cap.saturating_add(usize::from(!user_limited)),
                optional,
                limits,
                memory,
                MatchProjection::Identity,
                &mut count,
            )?;
            admit_input_rows(query, mt, limits, count.0)?;
        }
        Ok::<_, TriviumError>(())
    })()
    .map_err(|error| limits.error(error, QueryErrorStage::Execute, SourceSelector::Entry))?;
    returning::finish_count(count.0, scope)
}

fn admit_input_rows<T: VectorType>(
    query: &TqlQuery,
    mt: &MemTable<T>,
    limits: &ExecutionContext,
    count: usize,
) -> Result<usize, TriviumError> {
    let full = requires_full_input(query, false);
    let (cap, user_limited) = requested_row_limit(query, full, limits, mt)?;
    if count > cap && !user_limited {
        if full || limits.row_overflow == crate::database::RowOverflowPolicy::Throw {
            return Err(TriviumError::QueryRowBudgetExceeded { budget: cap });
        }
        tracing::warn!(
            budget = cap,
            "TQL 返回预算内的部分结果 (TQL returns partial results within the row budget)"
        );
    }
    Ok(count.min(cap))
}

// ═══════════════════════════════════════════════════════════════════════
//  公开入口
// ═══════════════════════════════════════════════════════════════════════

/// 执行一个已解析的 TqlQuery
pub fn execute_tql<T: VectorType>(
    query: &TqlQuery,
    memtable: &MemTable<T>,
) -> Result<TqlResult<T>, TriviumError> {
    execute_tql_with_limits(query, memtable, TqlLimits::default())
}

fn ensure_search_vector_bound(query: &TqlQuery) -> Result<(), TriviumError> {
    if let QueryEntry::Match { pattern } | QueryEntry::OptionalMatch { pattern } = &query.entry {
        validate_pattern(pattern)?;
    }
    super::tql_parser::validate_pipeline_scope(query).map_err(TriviumError::QueryExecution)?;
    validate_return_columns(&query.returns)?;
    let mut unbound = std::collections::BTreeSet::new();
    super::tql_prepared::collect_query_parameters(query, &mut unbound);
    if let Some(parameter) = unbound.first() {
        let reason = if matches!(&query.entry, QueryEntry::Search { vector_parameters, .. } if !vector_parameters.is_empty())
        {
            "SEARCH VECTOR 参数必须通过 Prepared TQL 绑定后执行 (SEARCH VECTOR parameters must be bound through Prepared TQL before execution)"
        } else {
            "查询参数必须通过 Prepared TQL 绑定 (Query parameters must be bound through Prepared TQL)"
        };
        return Err(TriviumError::QueryExecution(reason.into()).at_query_parameter(parameter));
    }
    Ok(())
}

pub(crate) fn validate_pattern(pattern: &TqlPattern) -> Result<(), TriviumError> {
    if pattern.nodes.is_empty() || pattern.edges.len().checked_add(1) != Some(pattern.nodes.len()) {
        return Err(TriviumError::QueryExecution(
            "图模式的节点与边数量不匹配 (Graph pattern node and edge counts do not match)".into(),
        ));
    }
    if pattern
        .edges
        .iter()
        .any(|edge| edge.hop_range.is_some_and(|range| range.min > range.max))
    {
        return Err(TriviumError::QueryExecution(
            "路径最小跳数超过最大跳数 (Path minimum hops exceed maximum hops)".into(),
        ));
    }
    let nodes = pattern
        .nodes
        .iter()
        .filter_map(|node| node.var.as_deref())
        .collect::<HashSet<_>>();
    for name in pattern.edges.iter().filter_map(|edge| edge.var.as_deref()) {
        if nodes.contains(name) {
            return Err(TriviumError::QueryExecution(format!(
                "变量 {name} 同时绑定为节点和边 (Variable {name} is bound as both a node and an edge)"
            )));
        }
    }
    Ok(())
}

pub fn execute_tql_with_limits<T: VectorType>(
    query: &TqlQuery,
    memtable: &MemTable<T>,
    limits: TqlLimits,
) -> Result<TqlResult<T>, TriviumError> {
    execute_tql_with_source(query, memtable, limits, None)
}

pub(crate) fn execute_tql_with_source<T: VectorType>(
    query: &TqlQuery,
    memtable: &MemTable<T>,
    limits: TqlLimits,
    source: Option<Arc<TqlSource>>,
) -> Result<TqlResult<T>, TriviumError> {
    let context = ExecutionContext {
        graph: None,
        limits: limits.with_request(),
        source,
        focus: None,
    };
    execute_tql_context(query, memtable, context)
}

fn execute_tql_context<T: VectorType>(
    query: &TqlQuery,
    memtable: &MemTable<T>,
    limits: ExecutionContext,
) -> Result<TqlResult<T>, TriviumError> {
    execute_tql_context_inner(query, memtable, limits.clone())
        .map_err(|error| limits.error(error, QueryErrorStage::Execute, SourceSelector::Root))
}

fn execute_tql_context_inner<T: VectorType>(
    query: &TqlQuery,
    memtable: &MemTable<T>,
    mut limits: ExecutionContext,
) -> Result<TqlResult<T>, TriviumError> {
    limits.check_cancelled()?;
    ensure_search_vector_bound(query)
        .map_err(|error| limits.error(error, QueryErrorStage::Plan, SourceSelector::Entry))?;
    limits.prepare_graph(query, memtable)?;
    let memory = QueryMemory::new(limits.memory_limit, memtable);
    if let QueryEntry::Documents { request } = &query.entry {
        crate::query::tql_documents::DocumentRequest::<T>::parse(request)
            .and_then(|request| request.validate(memtable))
            .map_err(|error| limits.error(error, QueryErrorStage::Plan, SourceSelector::Entry))?;
    }
    if query.explain {
        if !query.analyze
            && let QueryEntry::Candidates { request } = &query.entry
        {
            let _source = prepare_candidates(request, memtable, &limits, &memory)?;
        }
        // EXPLAIN 与执行共用候选规划及行数预算，不能另走忽略 LIMIT 的路径。
        let mut page_lease = None;
        let find_plan = if query.pipeline.is_empty()
            && let QueryEntry::Find { filter } = &query.entry
        {
            let ordered = find_ordered_find_plan(query, memtable);
            let (row_limit, user_limited) = requested_row_limit(
                query,
                requires_full_input(query, ordered.is_some()),
                &limits,
                memtable,
            )?;
            let mut bitmap_leases = Vec::new();
            let mut fields = std::collections::BTreeSet::new();
            let bitmap = if ordered.is_none() {
                find_bitmap(filter, memtable, &memory, &mut bitmap_leases, |field| {
                    fields.insert(field.to_owned());
                })?
            } else {
                None
            };
            Some(match (ordered, bitmap) {
                (Some(plan), _) => plan,
                (_, Some(bitmap)) => {
                    let mut count = 0;
                    for _ in bitmap.ids(memtable).take(row_limit) {
                        limits.check_cancelled()?;
                        count += 1;
                    }
                    NodeAccessPlan {
                        access_path: AccessPath::BitmapPropertyIndex {
                            fields: fields.into_iter().collect(),
                        },
                        estimated_rows: count,
                        candidates: Vec::new(),
                    }
                }
                (None, None) => plan_find_filter(
                    query,
                    filter,
                    memtable,
                    row_limit.saturating_add(usize::from(!user_limited)),
                    &mut page_lease,
                    |bytes| memory.temporary(bytes),
                )?,
            })
        } else if !query.analyze
            && let QueryEntry::Find { filter } = &query.entry
        {
            Some(super::planner::try_plan_filter(
                filter,
                Some(usize::MAX),
                memtable,
                &mut page_lease,
                |bytes| memory.temporary(bytes),
            )?)
        } else {
            None
        };
        if query.analyze {
            let started = std::time::Instant::now();
            // 管线直接读取原查询，避免在候选预算准入前复制整份 ID 列表。
            if uses_pipeline(query) {
                let (returned, profile) =
                    project_pipeline(query, memtable, &limits, &memory, true, returning::finish)?;
                return Ok(generate_explain_plan(
                    query,
                    memtable,
                    Some((
                        returned.len(),
                        started.elapsed().as_secs_f64() * 1000.0,
                        profile,
                    )),
                    find_plan,
                    &limits,
                ));
            }
            let mut executable = query.clone();
            executable.explain = false;
            executable.analyze = false;
            let rows = execute_tql_values_context(&executable, memtable, limits.clone())?;
            return Ok(generate_explain_plan(
                query,
                memtable,
                Some((rows.len(), started.elapsed().as_secs_f64() * 1000.0, None)),
                find_plan,
                &limits,
            ));
        }
        return Ok(generate_explain_plan(
            query, memtable, None, find_plan, &limits,
        ));
    }
    if uses_pipeline(query) {
        return execute_pipeline_node_query(query, memtable, limits, &memory);
    }
    limits.compose_memory(query, memtable, &memory, &[]);
    if counts_match_rows(query) {
        let scope = returning::Scope {
            memory: &memory,
            query,
            mt: memtable,
            limits: &limits,
            pipeline: None,
        };
        return returning::into_nodes(count_matches(&scope)?, &[], &scope);
    }

    if let QueryEntry::Match { pattern } | QueryEntry::OptionalMatch { pattern } = &query.entry
        && pattern.edges.iter().any(|edge| edge.var.is_some())
    {
        let expanded = collect_single_edge_rows(
            query,
            pattern,
            memtable,
            &limits,
            &memory,
            MatchProjection::Full,
        )?;
        let edge_var = pattern.edges[0].var.as_deref().ok_or_else(|| {
            TriviumError::QueryExecution("缺少边变量 (Missing edge variable)".into())
        })?;
        let inputs = expanded
            .iter()
            .map(|row| {
                let (nodes, edge) = (&row.nodes, &row.edge);
                returning::Input::Nodes(nodes, edge.as_ref().map(|edge| (edge_var, edge)))
            })
            .collect::<Vec<_>>();
        let scope = returning::Scope {
            memory: &memory,
            query,
            mt: memtable,
            limits: &limits,
            pipeline: None,
        };
        return returning::into_nodes(returning::finish(&inputs, &scope)?, &inputs, &scope);
    }
    let (results, _) =
        execute_binding_rows(query, memtable, &limits, &memory, MatchProjection::Full)?;
    let inputs = results
        .iter()
        .map(|row| returning::Input::Nodes(row, None))
        .collect::<Vec<_>>();
    let scope = returning::Scope {
        memory: &memory,
        query,
        mt: memtable,
        limits: &limits,
        pipeline: None,
    };
    returning::into_nodes(returning::finish(&inputs, &scope)?, &inputs, &scope)
}

fn execute_binding_rows<T: VectorType>(
    query: &TqlQuery,
    memtable: &MemTable<T>,
    limits: &ExecutionContext,
    memory: &QueryMemory,
    projection: MatchProjection,
) -> Result<(TqlResult<T>, bool), TriviumError> {
    execute_binding_rows_inner(query, memtable, limits, memory, projection)
        .map_err(|error| limits.error(error, QueryErrorStage::Execute, SourceSelector::Entry))
}

fn execute_binding_rows_inner<T: VectorType>(
    query: &TqlQuery,
    memtable: &MemTable<T>,
    limits: &ExecutionContext,
    memory: &QueryMemory,
    projection: MatchProjection,
) -> Result<(TqlResult<T>, bool), TriviumError> {
    let ordered_find = matches!(
        &query.entry,
        QueryEntry::Find { .. } if find_ordered_find_plan(query, memtable).is_some()
    );
    let requires_full_input = requires_full_input(query, ordered_find);
    let (row_limit, user_limited) =
        requested_row_limit(query, requires_full_input, limits, memtable)?;
    let scan_limit = row_limit.saturating_add(usize::from(!user_limited));

    let (mut results, ordered_output) = match &query.entry {
        QueryEntry::Find { filter } => execute_find(
            filter,
            query,
            memtable,
            scan_limit,
            limits.query_control.as_ref(),
            memory,
            projection != MatchProjection::Full,
        )?,
        QueryEntry::Match { pattern } | QueryEntry::OptionalMatch { pattern } => {
            let optional = matches!(query.entry, QueryEntry::OptionalMatch { .. });
            if let Some(rank) = &query.rank {
                let mut collector = RankAnchors::new(rank, memtable, limits, |row| (row, None))?;
                visit_matches(
                    pattern,
                    query,
                    memtable,
                    scan_limit,
                    optional,
                    limits,
                    memory,
                    MatchProjection::Identity,
                    &mut collector,
                )?;
                admit_input_rows(query, memtable, limits, collector.seen)?;
                let mut rows = collector.score(memtable)?;
                for row in &mut rows {
                    for (var, node) in row.iter_mut() {
                        *node = projection.snapshot(query, var, node.id, memtable, memory)?;
                    }
                }
                return Ok((rows, false));
            }
            let mut rows = Vec::new();
            visit_matches(
                pattern, query, memtable, scan_limit, optional, limits, memory, projection,
                &mut rows,
            )?;
            (rows, false)
        }
        QueryEntry::Search { .. }
        | QueryEntry::Candidates { .. }
        | QueryEntry::Text { .. }
        | QueryEntry::Documents { .. }
        | QueryEntry::Pelorus { .. } => {
            return Err(TriviumError::QueryExecution(
                "检索入口需要管线执行 (Retrieval entry requires pipeline execution)".into(),
            ));
        }
    };

    let truncated = results.len() > row_limit;
    if truncated {
        results.truncate(row_limit);
    }
    if truncated && !user_limited {
        let message =
            format!("TQL 结果超过 {row_limit} 行上限 (TQL result exceeds row limit {row_limit})");
        if requires_full_input || limits.row_overflow == crate::database::RowOverflowPolicy::Throw {
            return Err(TriviumError::QueryRowBudgetExceeded { budget: row_limit });
        }
        tracing::warn!("{}；返回明确的部分结果", message);
    }

    if let Some(rank) = &query.rank {
        let mut collector = RankAnchors::new(rank, memtable, limits, |row| (row, None))?;
        for row in results {
            matching::MatchSink::emit(&mut collector, row)?;
        }
        results = collector.score(memtable)?;
    }

    Ok((results, ordered_output))
}

fn test_disable_fusion() -> bool {
    #[cfg(feature = "test-hooks")]
    {
        matches!(
            crate::test_hooks::query_strategy(),
            crate::test_hooks::QueryExecutionStrategy::DisableFusion
        )
    }
    #[cfg(not(feature = "test-hooks"))]
    false
}

fn test_parallelism_budget() -> crate::query::parallel::QueryParallelismBudget {
    #[cfg(feature = "test-hooks")]
    {
        match crate::test_hooks::query_strategy() {
            crate::test_hooks::QueryExecutionStrategy::ForceSerial => {
                crate::query::parallel::QueryParallelismBudget {
                    max_threads: 1,
                    min_parallel_rows: usize::MAX,
                }
            }
            crate::test_hooks::QueryExecutionStrategy::ForceParallel => {
                crate::query::parallel::QueryParallelismBudget {
                    max_threads: 2,
                    min_parallel_rows: 0,
                }
            }
            _ => crate::query::parallel::QueryParallelismBudget::default(),
        }
    }
    #[cfg(not(feature = "test-hooks"))]
    crate::query::parallel::QueryParallelismBudget::default()
}

#[derive(Debug, Clone)]
struct PipelineExecutionProfile {
    plan: crate::query::cascades::CascadesPlan,
    find_plan: Option<NodeAccessPlan>,
    metrics: Vec<crate::query::pipeline::PipelineStageMetrics>,
    return_actuals: Option<serde_json::Value>,
}

type PipelineSetResult = (
    crate::query::pipeline::NodeSet,
    String,
    std::collections::BTreeSet<String>,
    Option<PipelineExecutionProfile>,
    Arc<crate::request::PayloadMeter>,
    Vec<crate::resources::RequestWorkspace>,
);

fn uses_pipeline(query: &TqlQuery) -> bool {
    !query.pipeline.is_empty()
        || matches!(
            query.entry,
            QueryEntry::Search { .. }
                | QueryEntry::Candidates { .. }
                | QueryEntry::Text { .. }
                | QueryEntry::Documents { .. }
                | QueryEntry::Pelorus { .. }
        )
}

fn prepare_candidates<T: VectorType>(
    request: &TqlJson,
    mt: &MemTable<T>,
    limits: &ExecutionContext,
    memory: &QueryMemory,
) -> crate::Result<(
    super::tql_candidates::CandidateSource<T>,
    Vec<serde_json::Number>,
    super::tql_candidates::Estimate,
)> {
    super::tql_candidates::CandidateSource::parse(
        request,
        mt,
        limits.graph.as_ref().map(|_| limits.graph(mt)),
        |bytes| memory.retain(bytes),
    )
    .map_err(|error| limits.error(error, QueryErrorStage::Plan, SourceSelector::Entry))
}

fn execute_pipeline_set<T: VectorType>(
    query: &TqlQuery,
    mt: &MemTable<T>,
    profile: bool,
    limits: &ExecutionContext,
) -> Result<PipelineSetResult, TriviumError> {
    limits.check_cancelled()?;
    requested_row_limit(query, requires_full_input(query, false), limits, mt)?;
    let source_memory = QueryMemory::new(limits.memory_limit, mt);
    let (mut candidate_source, candidate_vector, candidates) = match &query.entry {
        QueryEntry::Candidates { request } => {
            let (source, vector, estimate) =
                prepare_candidates(request, mt, limits, &source_memory)?;
            (Some(source), Some(vector), Some(estimate))
        }
        _ => (None, None, None),
    };
    let document_request = match &query.entry {
        QueryEntry::Documents { request } => Some(
            crate::query::tql_documents::DocumentRequest::<T>::parse(request)?,
        ),
        _ => None,
    };
    let document_vector = document_request
        .as_ref()
        .and_then(|request| request.vector())
        .map(|vector| {
            vector
                .iter()
                .copied()
                .map(T::to_json_number)
                .collect::<Result<Vec<_>, _>>()
        })
        .transpose()?;
    let pelorus_source = match &query.entry {
        QueryEntry::Pelorus { request } => Some(
            crate::query::tql_pelorus::PelorusSource::<T>::new(request).map_err(|error| {
                limits.error(error, QueryErrorStage::Plan, SourceSelector::Entry)
            })?,
        ),
        _ => None,
    };
    let source_vector = match &query.entry {
        QueryEntry::Search { vector, .. } => Some(vector.as_slice()),
        QueryEntry::Candidates { .. } => candidate_vector.as_deref(),
        QueryEntry::Pelorus { .. } => pelorus_source
            .as_ref()
            .map(|source| source.vector_literals.as_slice()),
        _ => document_vector.as_deref(),
    };
    let document_vector_budget = document_request
        .as_ref()
        .map_or(0, |request| request.query().limits.max_vector_scores);
    let shorthand_search =
        query.pipeline.is_empty() && matches!(query.entry, QueryEntry::Search { .. });
    let search_filter = shorthand_search_filter(query);
    // 投影、过滤与聚合均可位于最终分页之前，入口不能按返回页大小裁剪候选。
    let mut page_lease = None;
    let mut find_plan = match &query.entry {
        QueryEntry::Find { filter } => Some(
            super::planner::try_plan_filter(
                filter,
                Some(usize::MAX),
                mt,
                &mut page_lease,
                |bytes| source_memory.temporary(bytes),
            )
            .map_err(|error| limits.error(error, QueryErrorStage::Plan, SourceSelector::Entry))?,
        ),
        _ => None,
    };
    let candidate_bytes = find_plan.as_ref().map_or_else(
        || candidates.as_ref().map_or(0, |plan| plan.decode_bytes),
        |plan| {
            plan.candidates
                .capacity()
                .saturating_mul(size_of::<NodeId>())
        },
    );
    // 候选页在管线执行期间仍由入口持有，不能再次将其额度分给节点行。
    let row_memory = if limits.memory_limit == 0 {
        0
    } else {
        limits.memory_limit.saturating_sub(candidate_bytes).max(1)
    };
    let plan = crate::query::cascades::optimize_pipeline_scoped(
        query,
        mt,
        crate::query::cascades::OptimizerBudget::default(),
        profile,
        limits.graph.as_ref().map(|graph| &graph.stats),
        find_plan.as_ref(),
    );
    let mut operators: Vec<Box<dyn crate::query::pipeline::PipelineOperator<T>>> =
        (|| -> Result<Vec<Box<dyn crate::query::pipeline::PipelineOperator<T>>>, TriviumError> {
            Ok(
                match (
                    &query.entry,
                    plan.stages.first().map(|stage| &stage.operator),
                ) {
                    (QueryEntry::Search { vector, top_k, expand, .. }, _) if shorthand_search => {
                        lower_shorthand_search(vector, *top_k, expand.as_ref(), search_filter, mt)?
                    }
                    (
                        QueryEntry::Search {
                            vector,
                            top_k,
                            expand,
                            ..
                        },
                        Some(crate::query::cascades::PhysicalOperator::QuiverVectorSearch),
                    ) => {
                        let mut operators: Vec<
                            Box<dyn crate::query::pipeline::PipelineOperator<T>>,
                        > = vec![Box::new(crate::query::pipeline::QuiverVectorSearch {
                            query: vector
                                .iter()
                                .map(T::from_json_number)
                                .collect::<Result<Vec<_>, _>>()?,
                            top_k: *top_k,
                            ef_search: top_k.saturating_mul(8).max(64),
                        })];
                        if let Some(expand) = expand {
                            operators.extend(
                                crate::query::pipeline::lower_search_entry::<T>(
                                    vector,
                                    0,
                                    Some(expand),
                                )?
                                .into_iter()
                                .skip(1),
                            );
                        }
                        operators
                    }
                    (
                        QueryEntry::Search {
                            vector,
                            top_k,
                            expand,
                            ..
                        },
                        _,
                    ) => {
                        crate::query::pipeline::lower_search_entry(vector, *top_k, expand.as_ref())?
                    }
                    (QueryEntry::Candidates { .. }, _) => {
                        vec![Box::new(candidate_source.take().expect("已解析候选来源"))]
                    }
                    (QueryEntry::Documents { request }, _) => {
                        vec![Box::new(crate::query::tql_documents::DocumentSource {
                            request: crate::query::tql_documents::DocumentRequest::<T>::parse(
                                request,
                            )?,
                        })]
                    }
                    (QueryEntry::Pelorus { .. }, _) => {
                        vec![Box::new(pelorus_source.clone().expect("已解析 Pelorus 来源"))]
                    }
                    (QueryEntry::Text { clause }, _) => {
                        vec![Box::new(crate::query::pipeline::TextSearchSource {
                            query: clause.query.clone(),
                            top_k: clause.top_k,
                            k1: clause.k1,
                            b: clause.b,
                            ac_weight: clause.ac_weight,
                            include_bm25: matches!(
                                clause.kind,
                                crate::query::tql_ast::TextSearchKind::Bm25
                                    | crate::query::tql_ast::TextSearchKind::Hybrid
                            ),
                            include_ac: matches!(
                                clause.kind,
                                crate::query::tql_ast::TextSearchKind::Ac
                                    | crate::query::tql_ast::TextSearchKind::Hybrid
                            ),
                        })]
                    }
                    (QueryEntry::Match { .. } | QueryEntry::OptionalMatch { .. }, _) => {
                        let mut source_query = query.clone();
                        source_query.pipeline.clear();
                        source_query.predicate = None;
                        source_query.rank = None;
                        source_query.order_by.clear();
                        source_query.limit = None;
                        source_query.offset = None;
                        source_query.returns = ReturnClause::All;
                        if let QueryEntry::Match { pattern }
                        | QueryEntry::OptionalMatch { pattern } = &mut source_query.entry
                            && pattern.nodes.first().is_some_and(|node| node.var.is_none())
                        {
                            pattern.nodes[0].var = Some(MATCH_ANCHOR.into());
                        }
                        // 返回行上限由最终管线执行，来源仍遵守内存、遍历和取消预算。
                        let mut source_limits = limits.clone();
                        source_limits.max_query_rows = Some(0);
                        vec![Box::new(TqlMatchSource {
                            query: source_query,
                            limits: source_limits,
                        })]
                    }
                    (QueryEntry::Find { filter }, _) => {
                        let source = find_plan.as_mut().ok_or_else(|| TriviumError::QueryExecution(
                            "FIND 入口缺少访问计划 (Missing FIND source access plan)".into()
                        ))?;
                        record_scan_advice(limits.query_control.as_ref(), &source.access_path, Some(filter), false, mt);
                        if matches!(source.access_path, AccessPath::FullNodeScan | AccessPath::ColdPayloadScan) {
                            vec![Box::new(crate::query::pipeline::FilteredNodeScanSource {
                                filter: filter.clone(),
                            })]
                        } else {
                            vec![Box::new(crate::query::pipeline::IndexedFindSource {
                                plan: NodeAccessPlan {
                                    candidates: std::mem::take(&mut source.candidates),
                                    access_path: source.access_path.clone(),
                                    estimated_rows: source.estimated_rows,
                                },
                                filter: filter.clone(),
                            })]
                        }
                    }
                },
            )
        })()
        .map_err(|error| limits.error(error, QueryErrorStage::Plan, SourceSelector::Entry))?;
    let disable_fusion = cfg!(feature = "test-hooks") && test_disable_fusion();
    let mut current_name = "_".to_owned();
    let mut columns = std::collections::BTreeSet::<String>::from(["_".into()]);
    if matches!(query.entry, QueryEntry::Documents { .. }) {
        columns.insert("document".into());
    }
    if let QueryEntry::Candidates { request } = &query.entry {
        columns = super::tql_candidates::columns(request).collect();
    }
    if let QueryEntry::Match { pattern } | QueryEntry::OptionalMatch { pattern } = &query.entry {
        if let Some(var) = pattern.nodes.first().and_then(|node| node.var.clone()) {
            current_name = var;
        }
        columns.extend(pattern.nodes.iter().filter_map(|node| node.var.clone()));
        columns.extend(pattern.edges.iter().filter_map(|edge| edge.var.clone()));
    }
    let physical_stage = |stage_index: usize| {
        plan.stages
            .iter()
            .find(|stage| stage.stage_index == Some(stage_index))
            .map(|stage| &stage.operator)
    };
    let mut operator_origins = vec![limits.origin(SourceSelector::Entry); operators.len()];
    if shorthand_search
        || ((pelorus_source.is_some() || candidates.is_some()) && query.pipeline.is_empty())
    {
        if search_filter.is_none()
            && let Some(predicate) = &query.predicate
        {
            operators.push(Box::new(PipelinePredicateFilter {
                predicate: predicate.clone(),
                default_node: Some("_".into()),
            }));
            operator_origins.push(limits.origin(SourceSelector::Predicate));
        }
        if let Some(rank) = &query.rank {
            if rank.var != "_" {
                return Err(limits.error(
                    TriviumError::QueryExecution(format!(
                        "SEARCH RANK 引用了未绑定变量 {} (SEARCH RANK references unbound variable {})",
                        rank.var, rank.var,
                    )),
                    QueryErrorStage::Plan,
                    SourceSelector::Rank,
                ));
            }
            operators.push(Box::new(crate::query::pipeline::ExactRerank {
                query: rank
                    .vector
                    .iter()
                    .map(T::from_json_number)
                    .collect::<Result<_, _>>()?,
                top_k: Some(rank.top_k),
            }));
            operator_origins.push(limits.origin(SourceSelector::Rank));
        }
    }
    let mut binding_scope = PipelineNodeScope::new(&query.entry);
    let mut skip_filter_stage = None;
    for (stage_index, stage) in query.pipeline.iter().enumerate() {
        if skip_filter_stage == Some(stage_index) {
            continue;
        }
        if !disable_fusion
            && plan.elided_stages.contains(&stage_index)
            && !matches!(stage, PipelineStage::With(_))
        {
            continue;
        }
        binding_scope.advance(stage, &query.pipeline[stage_index + 1..]);
        let stage_plan = (|| {
            if matches!(query.entry, QueryEntry::OptionalMatch { .. })
                && !matches!(stage, PipelineStage::Rank(_))
                && let Some(input) = stage.node_input()
            {
                operators.push(Box::new(TqlBoundNodes {
                    name: input.to_owned(),
                }));
            }
            let mut after_binding: Option<Box<dyn crate::query::pipeline::PipelineOperator<T>>> =
                None;
            match stage {
                PipelineStage::With(with) => {
                    let primary = binding_scope.current.map(str::to_owned);
                    operators.push(Box::new(TqlScopeProjection {
                        projection: with.clone(),
                        primary: primary.clone(),
                    }));
                    if let Some(primary) = primary {
                        current_name = primary;
                    }
                    columns = with.items.iter().map(|item| item.alias.clone()).collect();
                }
                PipelineStage::Expand(stage) => {
                    if stage.input != current_name {
                        return Err(TriviumError::QueryExecution(format!(
                            "EXPAND 输入 {} 不是当前 NodeSet {} (EXPAND input {} is not current NodeSet {})",
                            stage.input, current_name, stage.input, current_name
                        )));
                    }
                    let direction = match stage.expand.direction {
                        EdgeDirection::Forward => {
                            crate::graph::reachability::ReachabilityDirection::Outgoing
                        }
                        EdgeDirection::Backward => {
                            crate::graph::reachability::ReachabilityDirection::Incoming
                        }
                        EdgeDirection::Both => {
                            crate::graph::reachability::ReachabilityDirection::Both
                        }
                    };
                    let expand = crate::query::pipeline::Expand {
                        min_depth: stage.expand.min_depth,
                        max_depth: stage.expand.max_depth,
                        labels: (!stage.expand.labels.is_empty())
                            .then(|| stage.expand.labels.clone()),
                        direction,
                        include_input: false,
                    };
                    let fused = matches!(
                        physical_stage(stage_index),
                        Some(crate::query::cascades::PhysicalOperator::ExpandExactRerank)
                    );
                    if !disable_fusion
                        && fused
                        && let Some(PipelineStage::Rank(rank)) = query.pipeline.get(stage_index + 1)
                    {
                        operators.push(Box::new(crate::query::pipeline::ExpandExactRerank {
                            expand,
                            query: rank
                                .vector
                                .iter()
                                .map(T::from_json_number)
                                .collect::<Result<Vec<_>, _>>()?,
                            top_k: rank.top_k,
                        }));
                    } else {
                        operators.push(Box::new(expand));
                        if plan.exact_rerank_after.contains(&stage_index) {
                            let vector = source_vector.ok_or_else(|| {
                            TriviumError::QueryExecution(
                                "当前管线没有查询向量，不能计算 similarity() (Pipeline has no query vector for similarity())".into(),
                            )
                        })?;
                            after_binding = Some(Box::new(crate::query::pipeline::ExactRerank {
                                query: vector
                                    .iter()
                                    .map(T::from_json_number)
                                    .collect::<Result<Vec<_>, _>>()?,
                                top_k: None,
                            }));
                        }
                    }
                    current_name = stage.output.clone();
                }
                PipelineStage::GraphAlgorithm(graph) => {
                    if graph.input != current_name {
                        return Err(TriviumError::QueryExecution(format!(
                            "图算法输入 {} 不是当前 NodeSet {} (Graph algorithm input {} is not current NodeSet {})",
                            graph.input, current_name, graph.input, current_name
                        )));
                    }
                    let subset_direction = |direction: EdgeDirection| match direction {
                        EdgeDirection::Forward => {
                            crate::graph::reachability::ReachabilityDirection::Outgoing
                        }
                        EdgeDirection::Backward => {
                            crate::graph::reachability::ReachabilityDirection::Incoming
                        }
                        EdgeDirection::Both => {
                            crate::graph::reachability::ReachabilityDirection::Both
                        }
                    };
                    let mode = match &graph.subset {
                        crate::query::tql_ast::GraphSubsetSpec::Induced => {
                            crate::query::pipeline::GraphSubsetMode::Induced
                        }
                        crate::query::tql_ast::GraphSubsetSpec::Expand {
                            hops,
                            labels,
                            direction,
                        } => crate::query::pipeline::GraphSubsetMode::Expand {
                            hops: *hops,
                            labels: labels.clone(),
                            direction: subset_direction(*direction),
                        },
                        crate::query::tql_ast::GraphSubsetSpec::Boundary {
                            hops,
                            labels,
                            direction,
                        } => crate::query::pipeline::GraphSubsetMode::Boundary {
                            hops: *hops,
                            labels: labels.clone(),
                            direction: subset_direction(*direction),
                        },
                    };
                    match graph.algorithm {
                        GraphAlgorithmKind::PageRank => {
                            operators.push(Box::new(crate::query::pipeline::PageRankOperator {
                                mode,
                                config: Default::default(),
                                label_filter: graph.label_filter.clone(),
                            }))
                        }
                        GraphAlgorithmKind::Wcc => {
                            operators.push(Box::new(crate::query::pipeline::WccOperator {
                                mode,
                                label_filter: graph.label_filter.clone(),
                            }))
                        }
                        GraphAlgorithmKind::Degree => operators.push(Box::new(
                            crate::query::pipeline::DegreeCentralityOperator {
                                mode,
                                label_filter: graph.label_filter.clone(),
                            },
                        )),
                        GraphAlgorithmKind::LabelPropagation => operators.push(Box::new(
                            crate::query::pipeline::LabelPropagationOperator {
                                mode,
                                config: crate::graph::subset::LabelPropagationConfig {
                                    max_iterations: 32,
                                    min_community_size: 1,
                                },
                                label_filter: graph.label_filter.clone(),
                            },
                        )),
                        GraphAlgorithmKind::Betweenness => {
                            operators.push(Box::new(crate::query::pipeline::BetweennessOperator {
                                mode,
                                label_filter: graph.label_filter.clone(),
                                sample_size: None,
                            }))
                        }
                        GraphAlgorithmKind::Leiden => operators.push(Box::new(
                            crate::query::pipeline::LeidenOperator {
                                mode,
                                config: crate::graph::leiden::LeidenConfig {
                                    min_community_size: 1,
                                    max_iterations: 32,
                                    compute_centroids: false,
                                },
                            }
                            .with_label(graph.label_filter.clone()),
                        )),
                        GraphAlgorithmKind::Scc
                        | GraphAlgorithmKind::KCore
                        | GraphAlgorithmKind::ArticulationPoints
                        | GraphAlgorithmKind::TriangleCount
                        | GraphAlgorithmKind::Hits
                        | GraphAlgorithmKind::HarmonicCentrality => {
                            let algorithm = match graph.algorithm {
                                GraphAlgorithmKind::Scc => {
                                    crate::query::pipeline::StructuralAlgorithm::Scc
                                }
                                GraphAlgorithmKind::KCore => {
                                    crate::query::pipeline::StructuralAlgorithm::KCore
                                }
                                GraphAlgorithmKind::ArticulationPoints => {
                                    crate::query::pipeline::StructuralAlgorithm::ArticulationPoints
                                }
                                GraphAlgorithmKind::TriangleCount => {
                                    crate::query::pipeline::StructuralAlgorithm::TriangleCount
                                }
                                GraphAlgorithmKind::Hits => {
                                    crate::query::pipeline::StructuralAlgorithm::Hits
                                }
                                GraphAlgorithmKind::HarmonicCentrality => {
                                    crate::query::pipeline::StructuralAlgorithm::HarmonicCentrality
                                }
                                _ => {
                                    return Err(TriviumError::QueryExecution(
                                        "图算法 lowering 不一致".into(),
                                    ));
                                }
                            };
                            operators.push(Box::new(
                                crate::query::pipeline::StructuralGraphOperator {
                                    mode,
                                    algorithm,
                                    label_filter: graph.label_filter.clone(),
                                    max_iterations: 20,
                                    tolerance: 1e-6,
                                },
                            ));
                        }
                        GraphAlgorithmKind::SaPpr => {
                            operators.push(Box::new(crate::query::pipeline::ScopedSaPpr {
                                mode,
                                diffusion: crate::query::pipeline::SaPprOperator {
                                    max_depth: 4,
                                    restart_alpha: 0.15,
                                    labels: graph.label_filter.clone().map(|label| vec![label]),
                                    max_edges_per_node: 64,
                                    min_edge_weight: 0.0,
                                },
                            }))
                        }
                    }
                    current_name = graph.output.clone();
                }
                PipelineStage::ShortestPaths(paths) => {
                    if paths.input != current_name {
                        return Err(TriviumError::QueryExecution(format!(
                            "SHORTEST_PATHS 输入 {} 不是当前 NodeSet {} (SHORTEST_PATHS input {} is not current NodeSet {})",
                            paths.input, current_name, paths.input, current_name
                        )));
                    }
                    operators.push(Box::new(crate::query::pipeline::BatchShortestPaths {
                        targets: paths.targets.clone(),
                        label_filter: paths.label.clone(),
                    }));
                    current_name = paths.output.clone();
                }
                PipelineStage::WeightedPaths(paths) => {
                    if paths.input != current_name {
                        return Err(TriviumError::QueryExecution(format!(
                            "WEIGHTED_PATHS 输入 {} 不是当前 NodeSet {}",
                            paths.input, current_name
                        )));
                    }
                    operators.push(Box::new(
                        crate::query::pipeline::WeightedShortestPathsOperator {
                            targets: paths.targets.clone(),
                            label_filter: paths.label.clone(),
                        },
                    ));
                    current_name = paths.output.clone();
                }
                PipelineStage::YenPaths(paths) => {
                    if paths.input != current_name {
                        return Err(TriviumError::QueryExecution(format!(
                            "YEN_PATHS 输入 {} 不是当前 NodeSet {}",
                            paths.input, current_name
                        )));
                    }
                    operators.push(Box::new(
                        crate::query::pipeline::YenKShortestPathsOperator {
                            targets: paths.targets.clone(),
                            label_filter: paths.label.clone(),
                            k: paths.k,
                        },
                    ));
                    current_name = paths.output.clone();
                }
                PipelineStage::NodeSimilarity(stage) => {
                    if stage.input != current_name {
                        return Err(TriviumError::QueryExecution(format!(
                            "NODE_SIMILARITY 输入 {} 不是当前 NodeSet {}",
                            stage.input, current_name
                        )));
                    }
                    operators.push(Box::new(crate::query::pipeline::NodeSimilarityOperator {
                        label_filter: stage.label.clone(),
                        top_k: stage.top_k,
                        cutoff: stage.cutoff,
                    }));
                    current_name = stage.output.clone();
                }
                PipelineStage::SetCombine(combine) => {
                    if combine.input != current_name {
                        return Err(TriviumError::QueryExecution(format!(
                            "集合运算输入 {} 不是当前 NodeSet {} (Set operation input {} is not current NodeSet {})",
                            combine.input, current_name, combine.input, current_name
                        )));
                    }
                    operators.push(Box::new(TqlSetCombineOperator {
                        ids: combine.other_ids.clone(),
                        operation: combine.operation,
                    }));
                    current_name = combine.output.clone();
                }
                PipelineStage::AllPaths(paths) => {
                    if paths.input != current_name {
                        return Err(TriviumError::QueryExecution(format!(
                            "ALL_PATHS 输入 {} 不是当前 NodeSet {} (ALL_PATHS input {} is not current NodeSet {})",
                            paths.input, current_name, paths.input, current_name
                        )));
                    }
                    let aggregation = match paths.aggregation {
                        PathAggregation::MaxProduct => {
                            crate::query::pipeline::PathStrengthAggregation::MaxProduct
                        }
                        PathAggregation::SumProduct => {
                            crate::query::pipeline::PathStrengthAggregation::SumProduct
                        }
                        PathAggregation::AverageWeight => {
                            crate::query::pipeline::PathStrengthAggregation::AverageWeight
                        }
                    };
                    operators.push(Box::new(crate::query::pipeline::BoundedAllPaths {
                        targets: paths.targets.clone(),
                        config: crate::graph::pathfinding::BoundedPathConfig {
                            max_depth: paths.max_depth,
                            max_paths: paths.max_paths,
                            label_sequence: paths.label_sequence.clone(),
                            forbidden_nodes: paths.forbidden_nodes.iter().copied().collect(),
                        },
                        aggregation,
                    }));
                    current_name = paths.output.clone();
                }
                PipelineStage::Iterate(iterate) => {
                    if iterate.input != current_name {
                        return Err(TriviumError::QueryExecution(format!(
                            "ITERATE 输入 {} 不是当前 NodeSet {} (ITERATE input {} is not current NodeSet {})",
                            iterate.input, current_name, iterate.input, current_name
                        )));
                    }
                    let direction = match iterate.expand.direction {
                        EdgeDirection::Forward => {
                            crate::graph::reachability::ReachabilityDirection::Outgoing
                        }
                        EdgeDirection::Backward => {
                            crate::graph::reachability::ReachabilityDirection::Incoming
                        }
                        EdgeDirection::Both => {
                            crate::graph::reachability::ReachabilityDirection::Both
                        }
                    };
                    operators.push(Box::new(crate::query::pipeline::BoundedIterate {
                        operators: vec![Box::new(crate::query::pipeline::Expand {
                            min_depth: iterate.expand.min_depth,
                            max_depth: iterate.expand.max_depth,
                            labels: (!iterate.expand.labels.is_empty())
                                .then(|| iterate.expand.labels.clone()),
                            direction,
                            include_input: false,
                        })],
                        max_iterations: iterate.max_iterations,
                        stop_on_fixed_point: iterate.stop_on_fixed_point,
                    }));
                    current_name = iterate.output.clone();
                }
                PipelineStage::Diversify(stage) => {
                    operators.push(Box::new(crate::query::pipeline::DppDiversify {
                        top_k: stage.top_k,
                        quality_weight: stage.quality_weight,
                    }));
                    current_name = stage.output.clone();
                }
                PipelineStage::Residual(stage) => {
                    operators.push(Box::new(crate::query::pipeline::FistaResidualRecall {
                        query: stage
                            .vector
                            .iter()
                            .map(T::from_json_number)
                            .collect::<Result<Vec<_>, _>>()?,
                        top_k: stage.top_k,
                        lambda: stage.lambda,
                        threshold: stage.threshold,
                        iterations: stage.iterations,
                    }));
                    current_name = stage.output.clone();
                }
                PipelineStage::Topics(stage) => {
                    operators.push(Box::new(crate::query::pipeline::NmfTopics {
                        topics: stage.topics,
                        iterations: stage.iterations,
                    }));
                    current_name = stage.output.clone();
                }
                PipelineStage::SaPpr(stage) => {
                    operators.push(Box::new(crate::query::pipeline::SaPprOperator {
                        max_depth: stage.max_depth,
                        restart_alpha: stage.restart_alpha,
                        labels: stage.labels.clone(),
                        max_edges_per_node: stage.max_edges_per_node,
                        min_edge_weight: stage.min_edge_weight,
                    }));
                    current_name = stage.output.clone();
                }
                PipelineStage::Filter(predicate) => {
                    let predicate = if plan
                        .merged_filter_pairs
                        .contains(&(stage_index, stage_index + 1))
                    {
                        let Some(PipelineStage::Filter(next)) = query.pipeline.get(stage_index + 1)
                        else {
                            return Err(TriviumError::QueryExecution(
                                "Cascades 相邻过滤计划与 AST 不一致".into(),
                            ));
                        };
                        skip_filter_stage = Some(stage_index + 1);
                        Predicate::And(Box::new(predicate.clone()), Box::new(next.clone()))
                    } else {
                        predicate.clone()
                    };
                    let physical = physical_stage(stage_index);
                    if let (Some(strategy), Some(binding)) = (
                        physical.and_then(property_index_strategy),
                        binding_scope.current,
                    ) {
                        let mut equalities = Vec::new();
                        super::cascades::collect_predicate_equalities(
                            &predicate,
                            binding,
                            &mut equalities,
                        );
                        if !equalities.is_empty() {
                            if equalities.iter().any(|(_, value)| value.is_number()) {
                                operators.push(Box::new(TqlNumericIndexFilter { equalities }));
                            } else {
                                operators.push(Box::new(
                                    crate::query::pipeline::PropertyIndexFilter {
                                        equalities,
                                        strategy,
                                    },
                                ));
                            }
                        }
                    }
                    operators.push(Box::new(PipelinePredicateFilter {
                        predicate,
                        default_node: binding_scope.default_node.map(str::to_owned),
                    }));
                }
                PipelineStage::Rank(rank) => {
                    // 与前一个 EXPAND 相邻时，已由 ExpandExactRerank 安全融合并执行，避免重复重排。
                    let fused = stage_index.checked_sub(1).and_then(physical_stage)
                        == Some(&crate::query::cascades::PhysicalOperator::ExpandExactRerank);
                    if disable_fusion || !fused {
                        operators.push(Box::new(TqlBoundRank {
                            name: rank.var.clone(),
                            rank: crate::query::pipeline::ExactRerank {
                                query: rank
                                    .vector
                                    .iter()
                                    .map(T::from_json_number)
                                    .collect::<Result<_, _>>()?,
                                top_k: Some(rank.top_k),
                            },
                        }));
                    }
                }
            }
            if !matches!(
                stage,
                PipelineStage::With(_) | PipelineStage::Filter(_) | PipelineStage::Rank(_)
            ) {
                let inner = operators.pop().ok_or_else(|| {
                    TriviumError::QueryExecution(
                        "管线输出算子缺失 (Missing pipeline output operator)".into(),
                    )
                })?;
                columns.insert(current_name.clone());
                operators.push(Box::new(TqlOutputBinding {
                    inner,
                    ranked: !disable_fusion && matches!(
                        physical_stage(stage_index),
                        Some(crate::query::cascades::PhysicalOperator::ExpandExactRerank)
                    ),
                    set_operation: matches!(stage, PipelineStage::SetCombine(_)),
                    per_node: matches!(stage, PipelineStage::GraphAlgorithm(graph) if graph.algorithm != GraphAlgorithmKind::SaPpr),
                    name: current_name.clone(),
                }));
            }
            operators.extend(after_binding);
            Ok(())
        })();
        stage_plan.map_err(|error| {
            limits.error(
                error,
                QueryErrorStage::Plan,
                SourceSelector::Stage(stage_index),
            )
        })?;
        let mut origin = limits.origin(SourceSelector::Stage(stage_index));
        let fused_next = !disable_fusion
            && (matches!(
                physical_stage(stage_index),
                Some(crate::query::cascades::PhysicalOperator::ExpandExactRerank)
            ) || skip_filter_stage == Some(stage_index + 1));
        if fused_next
            && let (Some(current), Some(next)) = (
                origin.as_ref(),
                limits.origin(SourceSelector::Stage(stage_index + 1)),
            )
        {
            origin = Some(current.clone().include(&next));
        }
        operator_origins.resize(operators.len(), origin);
    }
    let operators = operators
        .into_iter()
        .zip(operator_origins)
        .map(|(inner, origin)| match origin {
            Some(origin) => Box::new(SourcedOperator { inner, origin })
                as Box<dyn crate::query::pipeline::PipelineOperator<T>>,
            None => inner,
        })
        .collect::<Vec<_>>();
    let mut context = crate::query::pipeline::PipelineContext::with_profile(
        mt,
        crate::query::pipeline::PipelineBudget {
            max_nodes: MAX_BUDGET.min(memory_row_cap(row_memory, mt)),
            max_node_set_bytes: MAX_BUDGET
                .saturating_mul(std::mem::size_of::<crate::query::pipeline::NodeRow>())
                .min(if row_memory == 0 {
                    usize::MAX
                } else {
                    row_memory
                }),
            max_vector_read_bytes: mt
                .node_count()
                .max(document_vector_budget)
                .max(candidates.as_ref().map_or(0, |source| source.references))
                .saturating_mul(mt.dim())
                .saturating_mul(std::mem::size_of::<T>())
                .saturating_mul(
                    query
                        .pipeline
                        .len()
                        .saturating_add(1)
                        .saturating_add(usize::from(pelorus_source.is_some()))
                        .saturating_add(usize::from(
                            (pelorus_source.is_some() || candidates.is_some())
                                && query.rank.is_some(),
                        )),
                ),
            traversal: crate::graph::budget::TraversalBudget {
                max_visited_nodes: MAX_BUDGET,
                max_examined_edges: MAX_BUDGET,
                max_frontier_size: MAX_BUDGET,
                max_depth: match &query.entry {
                    QueryEntry::Search {
                        expand: Some(expand),
                        ..
                    } if shorthand_search => expand.max_depth,
                    _ => 64,
                },
                exhaustion_policy: crate::graph::budget::BudgetExhaustionPolicy::Error,
            },
            parallelism: test_parallelism_budget(),
            ..Default::default()
        },
        profile,
    );
    context.query_control = limits.query_control.clone();
    context.workspace_limit = row_memory;
    context.database_memory_limit = if matches!(
        query.entry,
        QueryEntry::Documents { .. } | QueryEntry::Pelorus { .. } | QueryEntry::Candidates { .. }
    ) || limits.graph.is_some()
    {
        limits.memory_limit
    } else {
        0
    };
    context.graph_scope = limits.graph.clone();
    if pelorus_source.is_some()
        || document_request
            .as_ref()
            .is_some_and(|request| request.pelorus())
    {
        context.pelorus_curvature = mt.pelorus.as_ref().map(|state| state.config.curvature);
    }
    let (set, workspaces) =
        crate::query::pipeline::execute_pipeline_with_workspace(&mut context, &operators)?;
    limits.check_cancelled()?;
    let execution_profile = profile.then_some(PipelineExecutionProfile {
        plan,
        find_plan,
        metrics: context.metrics,
        return_actuals: None,
    });
    Ok((
        set,
        current_name,
        columns,
        execution_profile,
        context.payload_meter,
        workspaces,
    ))
}

/// 节点、标量和执行计划共用最终投影；账本及管线工作区持续到语言无关的返回值构造完成。
fn project_pipeline<T: VectorType, R>(
    query: &TqlQuery,
    mt: &MemTable<T>,
    limits: &ExecutionContext,
    memory: &QueryMemory,
    profile: bool,
    project: impl FnOnce(
        &[returning::Input<'_, T>],
        &returning::Scope<'_, T>,
    ) -> Result<Vec<R>, TriviumError>,
) -> Result<(Vec<R>, Option<PipelineExecutionProfile>), TriviumError> {
    let (set, name, aliases, mut execution, meter, workspaces) =
        execute_pipeline_set(query, mt, profile, limits)?;
    let _scope = meter.enter();
    let before = profile.then(|| (Instant::now(), meter.usage()));
    limits.compose_memory(query, mt, memory, &workspaces);
    let mut rows = set.into_rows();
    rows.truncate(admit_input_rows(query, mt, limits, rows.len())?);
    let inputs = rows
        .iter()
        .map(returning::Input::Pipeline)
        .collect::<Vec<_>>();
    let scope = returning::Scope {
        memory,
        query,
        mt,
        limits,
        pipeline: Some((&name, &aliases)),
    };
    let result = project(&inputs, &scope);
    meter
        .check()
        .map_err(|e| limits.error(e, QueryErrorStage::Execute, SourceSelector::Return))?;
    let result = result?;
    if let (Some(execution), Some((start, (lookups, bytes)))) = (&mut execution, before) {
        let (end_lookups, end_bytes) = meter.usage();
        execution.return_actuals = Some(serde_json::json!({
            "operator": "return", "input_rows": inputs.len(), "actual_rows": result.len(),
            "elapsed_ns": start.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64,
            "payload_lookups": end_lookups - lookups, "payload_parsed_bytes": end_bytes - bytes,
            "estimated_rows": null, "estimate_error_ratio": null, "estimate_source": null, "estimate_confidence": null,
        }));
    }
    Ok((result, execution))
}

fn execute_pipeline_node_query<T: VectorType>(
    query: &TqlQuery,
    mt: &MemTable<T>,
    limits: ExecutionContext,
    memory: &QueryMemory,
) -> Result<TqlResult<T>, TriviumError> {
    if !(query.pipeline.is_empty() && matches!(query.entry, QueryEntry::Search { .. }))
        && matches!(&query.returns, ReturnClause::Expressions(items) if items.iter().any(|item| matches!(item.kind, ReturnExprKind::Scalar(_))))
    {
        return Err(TriviumError::QueryExecution(
            "节点结果 API 无法承载标量列，请使用 tql_values (Node-only result API cannot carry scalar columns; use tql_values)".into(),
        ));
    }
    project_pipeline(query, mt, &limits, memory, false, |inputs, scope| {
        returning::into_nodes(returning::finish(inputs, scope)?, inputs, scope)
    })
    .map(|(rows, _)| rows)
}

fn json_to_tql_value<T>(value: serde_json::Value) -> TqlValue<T> {
    match value {
        serde_json::Value::Null => TqlValue::Null,
        serde_json::Value::Bool(value) => TqlValue::Bool(value),
        serde_json::Value::Number(value) => {
            if let Some(value) = value.as_i64() {
                TqlValue::Int(value)
            } else if let Some(value) = value.as_u64() {
                TqlValue::UInt(value)
            } else {
                TqlValue::Float(value.as_f64().unwrap_or(f64::NAN))
            }
        }
        serde_json::Value::String(value) => TqlValue::String(value),
        serde_json::Value::Array(value) => TqlValue::List(value),
        serde_json::Value::Object(value) => TqlValue::Object(value),
    }
}

/// 执行 TQL 并返回可同时承载节点与标量列的一等值结果。
pub fn execute_tql_values<T: VectorType>(
    query: &TqlQuery,
    mt: &MemTable<T>,
) -> Result<TqlValueResult<T>, TriviumError> {
    execute_tql_values_with_limits(query, mt, TqlLimits::default())
}

pub fn execute_tql_values_with_limits<T: VectorType>(
    query: &TqlQuery,
    mt: &MemTable<T>,
    limits: TqlLimits,
) -> Result<TqlValueResult<T>, TriviumError> {
    execute_tql_values_with_source(query, mt, limits, None)
}

pub(crate) fn execute_tql_values_with_source<T: VectorType>(
    query: &TqlQuery,
    mt: &MemTable<T>,
    limits: TqlLimits,
    source: Option<Arc<TqlSource>>,
) -> Result<TqlValueResult<T>, TriviumError> {
    let context = ExecutionContext {
        graph: None,
        limits: limits.with_request(),
        source,
        focus: None,
    };
    execute_tql_values_context(query, mt, context)
}

fn execute_tql_values_context<T: VectorType>(
    query: &TqlQuery,
    mt: &MemTable<T>,
    limits: ExecutionContext,
) -> Result<TqlValueResult<T>, TriviumError> {
    execute_tql_values_context_inner(query, mt, limits.clone())
        .map_err(|error| limits.error(error, QueryErrorStage::Execute, SourceSelector::Root))
}

fn execute_tql_values_context_inner<T: VectorType>(
    query: &TqlQuery,
    mt: &MemTable<T>,
    mut limits: ExecutionContext,
) -> Result<TqlValueResult<T>, TriviumError> {
    limits.check_cancelled()?;
    ensure_search_vector_bound(query)
        .map_err(|error| limits.error(error, QueryErrorStage::Plan, SourceSelector::Entry))?;
    limits.prepare_graph(query, mt)?;
    let memory = QueryMemory::new(limits.memory_limit, mt);
    if let QueryEntry::Documents { request } = &query.entry {
        crate::query::tql_documents::DocumentRequest::<T>::parse(request)
            .and_then(|request| request.validate(mt))
            .map_err(|error| limits.error(error, QueryErrorStage::Plan, SourceSelector::Entry))?;
    }
    if !query.explain && counts_match_rows(query) {
        limits.compose_memory(query, mt, &memory, &[]);
        let scope = returning::Scope {
            memory: &memory,
            query,
            mt,
            limits: &limits,
            pipeline: None,
        };
        return Ok(count_matches(&scope)?
            .into_iter()
            .map(|row| row.values)
            .collect());
    }
    if !query.explain
        && query.pipeline.is_empty()
        && let QueryEntry::Match { pattern } | QueryEntry::OptionalMatch { pattern } = &query.entry
        && pattern.edges.iter().any(|edge| edge.var.is_some())
    {
        limits.compose_memory(query, mt, &memory, &[]);
        return execute_single_edge_values(query, pattern, mt, limits, &memory);
    }
    if query.explain {
        return execute_tql_context(query, mt, limits).map(|rows| {
            rows.into_iter()
                .map(|row| {
                    row.into_iter()
                        .map(|(name, node)| (name, TqlValue::Node(node)))
                        .collect()
                })
                .collect()
        });
    }
    if !uses_pipeline(query) {
        limits.compose_memory(query, mt, &memory, &[]);
        let (rows, _) = execute_binding_rows(query, mt, &limits, &memory, MatchProjection::Values)?;
        let inputs = rows
            .iter()
            .map(|row| returning::Input::Nodes(row, None))
            .collect::<Vec<_>>();
        let scope = returning::Scope {
            memory: &memory,
            query,
            mt,
            limits: &limits,
            pipeline: None,
        };
        return returning::finish(&inputs, &scope)
            .map(|rows| rows.into_iter().map(|row| row.values).collect());
    }
    let (rows, _) = project_pipeline(query, mt, &limits, &memory, false, returning::finish)?;
    Ok(rows.into_iter().map(|row| row.values).collect())
}

fn execute_single_edge_values<T: VectorType>(
    query: &TqlQuery,
    pattern: &TqlPattern,
    mt: &MemTable<T>,
    limits: ExecutionContext,
    memory: &QueryMemory,
) -> Result<TqlValueResult<T>, TriviumError> {
    let expanded =
        collect_single_edge_rows(query, pattern, mt, &limits, memory, MatchProjection::Values)?;
    let edge_var = pattern.edges[0]
        .var
        .as_deref()
        .ok_or_else(|| TriviumError::QueryExecution("缺少边变量 (Missing edge variable)".into()))?;
    let inputs = expanded
        .iter()
        .map(|row| {
            let (nodes, edge) = (&row.nodes, &row.edge);
            returning::Input::Nodes(nodes, edge.as_ref().map(|edge| (edge_var, edge)))
        })
        .collect::<Vec<_>>();
    let scope = returning::Scope {
        memory,
        query,
        mt,
        limits: &limits,
        pipeline: None,
    };
    returning::finish(&inputs, &scope).map(|rows| rows.into_iter().map(|row| row.values).collect())
}

#[derive(Copy, Clone, PartialEq, Eq)]
enum MatchProjection {
    Full,
    Values,
    Identity,
}

impl MatchProjection {
    fn snapshot<T: VectorType>(
        self,
        query: &TqlQuery,
        var: &str,
        id: NodeId,
        mt: &MemTable<T>,
        memory: &QueryMemory,
    ) -> crate::Result<Node<T>> {
        if self == Self::Full || self == Self::Values && match &query.returns {
            ReturnClause::All => true,
            ReturnClause::Variables(names) => names.iter().any(|name| name == var),
            ReturnClause::Expressions(items) => items.iter().any(|item| matches!(&item.kind,
                ReturnExprKind::Var(name) | ReturnExprKind::Scalar(TqlExpr::Variable(name)) if name == var)),
        } {
            return memory.snapshot(id, mt);
        }
        memory.retain(256)?;
        let needs_payload = self == Self::Values
            && (query
                .order_by
                .iter()
                .any(|order| expr_reads_payload(&order.expr, var))
                || matches!(&query.returns, ReturnClause::Expressions(items)
                if items.iter().any(|item| return_reads_payload(&item.kind, var))));
        let payload = if needs_payload {
            let _decode = memory.temporary(mt.payload_query_peak(id)?)?;
            let payload = mt
                .try_get_payload(id)?
                .ok_or(TriviumError::NodeNotFound(id))?;
            memory.retain(crate::storage::payload_store::query_clone_peak(&payload))?;
            (*payload).clone()
        } else {
            serde_json::Value::Null
        };
        Ok(Node {
            id,
            vector: Vec::new(),
            edges: Vec::new(),
            payload,
        })
    }
}

struct EdgeBindingRow<T> {
    nodes: HashMap<String, Node<T>>,
    edge: Option<EdgeView>,
    anchor: NodeId,
}

fn record_scan_advice<T: VectorType>(
    control: Option<&QueryControl>,
    path: &AccessPath,
    filter: Option<&Filter>,
    structural: bool,
    mt: &MemTable<T>,
) {
    use crate::index::property::PropertyIndexKind as Kind;
    let Some(slot) = control.and_then(|control| control.scan_advice.as_ref()) else {
        return;
    };
    let Some(filter) = filter else { return };
    if !matches!(path, AccessPath::FullNodeScan | AccessPath::ColdPayloadScan) {
        return;
    }
    slot.get_or_init(|| {
        let definitions = mt.property_indexes().index_definitions();
        let mut advice = std::collections::BTreeSet::new();
        let mut pending = vec![filter];
        while let Some(filter) = pending.pop() {
            let (field, kind) = match filter {
                Filter::And(items) | Filter::Or(items) => {
                    pending.extend(items);
                    continue;
                }
                Filter::Eq(field, _) => (field, Kind::Hash),
                Filter::Gt(field, _)
                | Filter::Gte(field, _)
                | Filter::Lt(field, _)
                | Filter::Lte(field, _)
                | Filter::Range(field, ..) => (field, Kind::Ordered),
                Filter::Contains(field, _) => (field, Kind::Ngram),
                _ => continue,
            };
            if !(structural && field == "id")
                && !definitions.iter().any(|(existing, fields)| {
                    (*existing == kind || (kind == Kind::Hash && *existing == Kind::Bitmap))
                        && fields.as_slice() == std::slice::from_ref(field)
                })
            {
                advice.insert((field.clone(), kind));
            }
        }
        advice.into_iter().collect()
    });
}

fn scoped_match_plan<T: VectorType>(
    query: &TqlQuery,
    pattern: &TqlPattern,
    mt: &MemTable<T>,
    optional: bool,
    limits: &ExecutionContext,
) -> crate::query::planner::MatchPlan {
    let Some(scope) = &limits.graph else {
        let paged = query.limit.is_some()
            || query.offset.is_some()
            || matches!(
                limits.row_overflow,
                crate::database::RowOverflowPolicy::Break
            );
        let mut plan = plan_match_scan(pattern, mt, optional, !paged);
        record_scan_advice(
            limits.query_control.as_ref(),
            &plan.access_path,
            plan.pattern
                .nodes
                .first()
                .and_then(|node| node.filter.as_ref()),
            true,
            mt,
        );
        plan.candidates.sort_unstable();
        return plan;
    };
    let graph = limits.graph(mt);
    let mut access = pattern
        .nodes
        .first()
        .and_then(|node| node.filter.as_ref())
        .map(|filter| plan_match_node_filter(filter, mt));
    let mut candidates = match &mut access {
        Some(plan)
            if !matches!(
                plan.access_path,
                AccessPath::FullNodeScan | AccessPath::ColdPayloadScan
            ) =>
        {
            plan.candidates.retain(|id| graph.contains(*id));
            std::mem::take(&mut plan.candidates)
        }
        _ => graph.all_node_ids(),
    };
    candidates.sort_unstable();
    crate::query::planner::MatchPlan {
        access_path: access
            .map(|plan| plan.access_path)
            .filter(|path| !matches!(path, AccessPath::FullNodeScan | AccessPath::ColdPayloadScan))
            .unwrap_or_else(|| AccessPath::NamedGraphMembers {
                graph_ids: scope.revisions.keys().cloned().collect(),
            }),
        estimated_rows: candidates.len(),
        reversed: false,
        pattern: pattern.clone(),
        candidates,
    }
}

fn expr_reads_payload(expr: &TqlExpr, binding: &str) -> bool {
    match expr {
        TqlExpr::Property { var, field } => var == binding && field != "id",
        TqlExpr::Binary { left, right, .. } => {
            expr_reads_payload(left, binding) || expr_reads_payload(right, binding)
        }
        TqlExpr::Coalesce(values) => values.iter().any(|expr| expr_reads_payload(expr, binding)),
        TqlExpr::IsNull { expr, .. } => expr_reads_payload(expr, binding),
        _ => false,
    }
}

fn return_reads_payload(kind: &ReturnExprKind, binding: &str) -> bool {
    match kind {
        ReturnExprKind::Property(var, field) => var == binding && field != "id",
        ReturnExprKind::Aggregate(_, inner) => return_reads_payload(inner, binding),
        ReturnExprKind::Scalar(expr) => expr_reads_payload(expr, binding),
        ReturnExprKind::Var(_) => false,
    }
}

fn predicate_reads_payload(predicate: &Predicate, binding: &str, default: Option<&str>) -> bool {
    match predicate {
        Predicate::Compare { left, right, .. } => {
            expr_reads_payload(left, binding) || expr_reads_payload(right, binding)
        }
        Predicate::DocFilter { var, .. } => var.as_deref().or(default) == Some(binding),
        Predicate::And(a, b) | Predicate::Or(a, b) => {
            predicate_reads_payload(a, binding, default)
                || predicate_reads_payload(b, binding, default)
        }
        Predicate::Not(inner) => predicate_reads_payload(inner, binding, default),
    }
}

fn collect_single_edge_rows<T: VectorType>(
    query: &TqlQuery,
    pattern: &TqlPattern,
    mt: &MemTable<T>,
    limits: &ExecutionContext,
    memory: &QueryMemory,
    projection: MatchProjection,
) -> Result<Vec<EdgeBindingRow<T>>, TriviumError> {
    if let Some(rank) = &query.rank {
        let mut collector = RankAnchors::new(rank, mt, limits, |row: &EdgeBindingRow<T>| {
            (&row.nodes, row.edge.as_ref())
        })?;
        visit_single_edge_rows(
            query,
            pattern,
            mt,
            limits,
            memory,
            MatchProjection::Identity,
            &mut collector,
        )
        .map_err(|error| limits.error(error, QueryErrorStage::Execute, SourceSelector::Entry))?;
        let mut rows = collector.score(mt)?;
        for row in &mut rows {
            for (var, node) in &mut row.nodes {
                *node = projection.snapshot(query, var, node.id, mt, memory)?;
            }
        }
        return Ok(rows);
    }
    let mut expanded = Vec::new();
    visit_single_edge_rows(
        query,
        pattern,
        mt,
        limits,
        memory,
        projection,
        &mut expanded,
    )
    .map_err(|error| limits.error(error, QueryErrorStage::Execute, SourceSelector::Entry))?;
    Ok(expanded)
}

fn visit_single_edge_rows<T: VectorType>(
    query: &TqlQuery,
    pattern: &TqlPattern,
    mt: &MemTable<T>,
    limits: &ExecutionContext,
    memory: &QueryMemory,
    projection: MatchProjection,
    expanded: &mut impl matching::MatchSink<EdgeBindingRow<T>>,
) -> Result<(), TriviumError> {
    if pattern.edges.len() != 1 || pattern.edges[0].hop_range.is_some() || pattern.nodes.len() != 2
    {
        return Err(TriviumError::QueryExecution(
            "具名边要求单跳模式 (Named edges require a single-hop pattern)".into(),
        ));
    }
    let (row_limit, user_limited) =
        requested_row_limit(query, requires_full_input(query, false), limits, mt)?;
    let scan_limit = row_limit.saturating_add(usize::from(!user_limited));
    if scan_limit == 0 || query.limit == Some(0) {
        return Ok(());
    }
    let optional = matches!(query.entry, QueryEntry::OptionalMatch { .. });
    let graph = limits.graph(mt);
    let plan = scoped_match_plan(query, pattern, mt, optional, limits);
    let left = &plan.pattern.nodes[0];
    let right = &plan.pattern.nodes[1];
    let edge_pattern = &plan.pattern.edges[0];
    let edge_var = edge_pattern
        .var
        .as_deref()
        .ok_or_else(|| TriviumError::QueryExecution("缺少边变量 (Missing edge variable)".into()))?;
    let candidates: Box<dyn Iterator<Item = NodeId> + '_> = if matches!(
        plan.access_path,
        AccessPath::FullNodeScan | AccessPath::ColdPayloadScan
    ) {
        Box::new(mt.active_node_ids())
    } else {
        Box::new(plan.candidates.iter().copied())
    };
    let scope = returning::Scope {
        memory,
        query,
        mt,
        limits,
        pipeline: None,
    };
    let count_only = counts_match_rows(query);
    let snapshot_endpoint = |id, var: &str| projection.snapshot(query, var, id, mt, memory);
    let mut predicate_vars = Vec::new();
    let default_node = pattern.nodes.iter().find_map(|node| node.var.as_deref());
    if let Some(predicate) = &query.predicate {
        super::tql_parser::predicate_vars(predicate, &mut predicate_vars, false, default_node);
    }
    let predicate_endpoints = [left, right].map(|endpoint| {
        endpoint
            .var
            .as_ref()
            .filter(|var| predicate_vars.contains(var))
            .map(|var| {
                (
                    var,
                    query
                        .predicate
                        .as_ref()
                        .is_some_and(|p| predicate_reads_payload(p, var, default_node)),
                )
            })
    });
    let need_edge = !count_only || predicate_vars.iter().any(|var| var == edge_var);
    let mut budget = matching::WorkBudget::new(MAX_BUDGET, limits.query_control.as_ref());
    'anchors: for start in candidates {
        budget.step()?;
        if let Some(filter) = &left.filter
            && !matches_filter_with_id(filter, start, mt, memory)?
        {
            continue;
        }
        let mut matched = false;
        let mut neighbors = matching::Neighbors::new(&graph, start, edge_pattern.direction);
        while let Some((source, edge)) =
            neighbors.next(&graph, &edge_pattern.labels, &mut budget)?
        {
            let target = edge.target_id;
            let graph_id = graph.edge_graph_id(source, edge);
            let end = if source == start { target } else { source };
            if left.var.is_some() && left.var == right.var && start != end {
                continue;
            }
            if let Some(filter) = &right.filter
                && !matches_filter_with_id(filter, end, mt, memory)?
            {
                continue;
            }
            let mut nodes = HashMap::new();
            let mut view = None;
            if query.predicate.is_some() || !count_only {
                let mut edge_lease = None;
                if need_edge {
                    let edge_bytes = edge
                        .label
                        .len()
                        .saturating_add(graph_id.map_or(0, str::len))
                        .saturating_add(crate::storage::payload_store::query_clone_peak(
                            &edge.metadata,
                        ))
                        .saturating_add(256);
                    edge_lease = Some(memory.temporary(edge_bytes)?);
                    view = Some(EdgeView {
                        graph_id: graph_id.map(str::to_owned),
                        source_id: source,
                        target_id: target,
                        label: edge.label.clone(),
                        weight: edge.weight,
                        metadata: edge.metadata.clone(),
                    });
                }
                if let Some(predicate) = &query.predicate {
                    // 谓词只访问端点身份与属性。候选的凭证随本次判定释放。
                    let mut leases = Vec::new();
                    for (endpoint, id) in predicate_endpoints.iter().zip([start, end]) {
                        if let Some((var, needs_payload)) = *endpoint {
                            leases.push(memory.temporary(256)?);
                            let payload = if needs_payload {
                                leases.push(memory.temporary(mt.payload_query_peak(id)?)?);
                                let payload = mt
                                    .try_get_payload(id)?
                                    .ok_or(TriviumError::NodeNotFound(id))?;
                                (*payload).clone()
                            } else {
                                serde_json::Value::Null
                            };
                            nodes.insert(
                                var.clone(),
                                Node {
                                    id,
                                    payload,
                                    vector: Vec::new(),
                                    edges: Vec::new(),
                                },
                            );
                        }
                    }
                    let input =
                        returning::Input::Nodes(&nodes, view.as_ref().map(|e| (edge_var, e)));
                    if !returning::matches_predicate(
                        predicate,
                        &input,
                        &scope,
                        default_node.and_then(|var| nodes.get(var)),
                    ) {
                        continue;
                    }
                    nodes.clear();
                }
                if !count_only {
                    if let Some(lease) = edge_lease {
                        lease.retain();
                    }
                    for (endpoint, id) in [(left, start), (right, end)] {
                        if let Some(var) = &endpoint.var {
                            nodes.insert(var.clone(), snapshot_endpoint(id, var)?);
                        }
                    }
                } else {
                    view = None;
                }
            }
            matched = true;
            expanded.emit(EdgeBindingRow {
                nodes,
                edge: view,
                anchor: if plan.reversed { end } else { start },
            })?;
            if expanded.len() >= scan_limit {
                break 'anchors;
            }
        }
        if optional && !matched {
            let mut nodes = HashMap::new();
            if !count_only && let Some(var) = &left.var {
                nodes.insert(var.clone(), snapshot_endpoint(start, var)?);
            }
            expanded.emit(EdgeBindingRow {
                nodes,
                edge: None,
                anchor: start,
            })?;
            if expanded.len() >= scan_limit {
                break;
            }
        }
    }
    expanded.truncate(admit_input_rows(query, mt, limits, expanded.len())?);
    Ok(())
}

fn apply_offset_limit<T>(rows: &mut Vec<T>, offset: Option<usize>, limit: Option<usize>) {
    if let Some(offset) = offset {
        if offset >= rows.len() {
            rows.clear();
        } else {
            rows.drain(..offset);
        }
    }
    if let Some(limit) = limit {
        rows.truncate(limit);
    }
}

fn pipeline_kind_value<T: VectorType>(
    kind: &ReturnExprKind,
    row: &crate::query::pipeline::NodeRow,
    mt: &MemTable<T>,
    memory: &QueryMemory,
) -> Result<TqlValue<T>, TriviumError> {
    match kind {
        ReturnExprKind::Var(var) => runtime_to_tql_value(
            eval_pipeline_row_expr(&TqlExpr::Variable(var.clone()), row, mt),
            mt,
            memory,
        ),
        ReturnExprKind::Property(var, field) => runtime_to_tql_value(
            eval_pipeline_row_expr(
                &TqlExpr::Property {
                    var: var.clone(),
                    field: field.clone(),
                },
                row,
                mt,
            ),
            mt,
            memory,
        ),
        ReturnExprKind::Scalar(expr) => {
            runtime_to_tql_value(eval_pipeline_row_expr(expr, row, mt), mt, memory)
        }
        ReturnExprKind::Aggregate(_, _) => Err(TriviumError::QueryExecution(
            "不允许嵌套聚合 (Nested aggregation is not supported)".into(),
        )),
    }
}

struct TqlScopeProjection {
    projection: WithStage,
    primary: Option<String>,
}

// 作用域内部的指标键独立于用户变量，和绑定快照共用内存计量及行身份。
const CURRENT_BINDING: &str = "\0current";
// 关系匹配的每一行在普通投影中保留重数；节点集仍按绑定归一化。
pub(super) const MATCH_ROW: &str = "\0match_row";
const MATCH_ANCHOR: &str = "\0anchor";

#[derive(Clone, Copy, Debug)]
enum BoundMetric {
    Similarity,
    Path,
    PathStrength,
    PathCount,
    PathTruncated,
    PathRank,
    Depth,
    GraphScore,
    TextScore,
    DiversityScore,
    ResidualScore,
    Topic,
    TopicScore,
    Community,
    PairLeft,
    PairRight,
    Graph(crate::query::pipeline::GraphMetric),
}

impl BoundMetric {
    const ALL: [Self; 28] = [
        Self::Similarity,
        Self::Path,
        Self::PathStrength,
        Self::PathCount,
        Self::PathTruncated,
        Self::PathRank,
        Self::Depth,
        Self::GraphScore,
        Self::TextScore,
        Self::DiversityScore,
        Self::ResidualScore,
        Self::Topic,
        Self::TopicScore,
        Self::Community,
        Self::PairLeft,
        Self::PairRight,
        Self::Graph(crate::query::pipeline::GraphMetric::PageRank),
        Self::Graph(crate::query::pipeline::GraphMetric::Degree),
        Self::Graph(crate::query::pipeline::GraphMetric::Betweenness),
        Self::Graph(crate::query::pipeline::GraphMetric::SaPpr),
        Self::Graph(crate::query::pipeline::GraphMetric::HarmonicCentrality),
        Self::Graph(crate::query::pipeline::GraphMetric::WeightedDistance),
        Self::Graph(crate::query::pipeline::GraphMetric::NodeSimilarity),
        Self::Graph(crate::query::pipeline::GraphMetric::CoreNumber),
        Self::Graph(crate::query::pipeline::GraphMetric::TriangleCount),
        Self::Graph(crate::query::pipeline::GraphMetric::ClusteringCoefficient),
        Self::Graph(crate::query::pipeline::GraphMetric::Authority),
        Self::Graph(crate::query::pipeline::GraphMetric::Hub),
    ];

    fn key(self, var: &str) -> String {
        format!("\0{var}:{self:?}")
    }

    fn clear_snapshot(var: &str, values: &mut BTreeMap<String, RuntimeValue>) {
        let prefix = format!("\0{var}:");
        values.retain(|key, _| !key.starts_with(&prefix));
    }

    fn score(
        self,
        row: &crate::query::pipeline::NodeRow,
    ) -> Option<crate::query::pipeline::ScoreValue> {
        match self {
            Self::Similarity => row.similarity,
            Self::GraphScore => row.graph_score,
            Self::TextScore => row.text_score,
            Self::DiversityScore => row.diversity_score,
            Self::ResidualScore => row.residual_score,
            Self::TopicScore => row.topic_score,
            Self::PathStrength => row.path_strength,
            Self::Graph(metric) => row.graph_metric(metric),
            _ => None,
        }
    }

    fn value(self, row: &crate::query::pipeline::NodeRow, var: &str) -> RuntimeValue {
        if let Some(bindings) = &row.bindings
            && !matches!(bindings.get(var), Some(RuntimeValue::Node(_)))
        {
            return RuntimeValue::Null;
        }
        if var != current_binding(row) {
            return row
                .bindings
                .as_ref()
                .and_then(|values| values.get(&self.key(var)))
                .cloned()
                .unwrap_or(RuntimeValue::Null);
        }
        match self {
            Self::Depth => row.provenance.min_depth.map(|v| runtime_u64(v as u64)),
            Self::Topic => row.topic_id.map(runtime_u64),
            Self::Community => row.community_id.map(runtime_u64),
            Self::PairLeft => row.pair.map(|v| runtime_u64(v.0)),
            Self::PairRight => row.pair.map(|v| runtime_u64(v.1)),
            Self::Path => row.path.clone().map(RuntimeValue::Path),
            Self::PathCount => row.path_count.map(|count| runtime_u64(count as u64)),
            Self::PathTruncated => row.path_strength.map(|score| {
                RuntimeValue::Bool(score.kind == crate::query::pipeline::ScoreKind::Approximate)
            }),
            Self::PathRank => row.path_rank.map(|rank| runtime_u64(rank as u64)),
            metric => metric.score(row).map(|s| RuntimeValue::Float(s.value)),
        }
        .unwrap_or(RuntimeValue::Null)
    }

    fn copy_all(
        row: &crate::query::pipeline::NodeRow,
        from: &str,
        to: &str,
        values: &mut BTreeMap<String, RuntimeValue>,
    ) {
        use crate::query::pipeline::ScoreKind;
        Self::clear_snapshot(to, values);
        let source_prefix = format!("\0{from}:");
        if from != current_binding(row) {
            if let Some(bindings) = &row.bindings {
                for (key, value) in bindings
                    .range(source_prefix.clone()..)
                    .take_while(|(key, _)| key.starts_with(&source_prefix))
                {
                    values.insert(
                        format!("\0{to}:{}", &key[source_prefix.len()..]),
                        value.clone(),
                    );
                }
            }
            return;
        }
        for metric in Self::ALL {
            let value = metric.value(row, from);
            if !matches!(value, RuntimeValue::Null) {
                let key = metric.key(to);
                if let Some(score) = metric.score(row)
                    && score.kind != ScoreKind::Exact
                {
                    values.insert(
                        format!("{key}:approx"),
                        RuntimeValue::Bool(score.kind == ScoreKind::Approximate),
                    );
                }
                values.insert(key, value);
            }
        }
    }
}

fn current_binding(row: &crate::query::pipeline::NodeRow) -> &str {
    match row
        .bindings
        .as_ref()
        .and_then(|values| values.get(CURRENT_BINDING))
    {
        Some(RuntimeValue::Str(name)) => name,
        _ => "_",
    }
}

fn activate_projected_metrics(
    row: &mut crate::query::pipeline::NodeRow,
    primary: &str,
    values: &BTreeMap<String, RuntimeValue>,
) {
    use crate::query::pipeline::{ScoreKind, ScoreValue};
    let score = |metric: BoundMetric| {
        let key = metric.key(primary);
        let Some(RuntimeValue::Float(value)) = values.get(&key) else {
            return None;
        };
        let kind = match values.get(&format!("{key}:approx")) {
            Some(RuntimeValue::Bool(true)) => ScoreKind::Approximate,
            Some(RuntimeValue::Bool(false)) => ScoreKind::DepthBounded,
            _ => ScoreKind::Exact,
        };
        Some(ScoreValue {
            value: *value,
            kind,
        })
    };
    let count = |metric: BoundMetric| match values.get(&metric.key(primary)) {
        Some(RuntimeValue::Int(value)) => usize::try_from(*value).ok(),
        Some(RuntimeValue::UInt(value)) => usize::try_from(*value).ok(),
        _ => None,
    };
    row.similarity = score(BoundMetric::Similarity);
    row.path = match values.get(&BoundMetric::Path.key(primary)) {
        Some(RuntimeValue::Path(path)) => Some(path.clone()),
        _ => None,
    };
    row.path_strength = score(BoundMetric::PathStrength);
    let unsigned = |metric: BoundMetric| match values.get(&metric.key(primary)) {
        Some(RuntimeValue::Int(value)) => u64::try_from(*value).ok(),
        Some(RuntimeValue::UInt(value)) => Some(*value),
        _ => None,
    };
    row.provenance.min_depth = count(BoundMetric::Depth);
    row.topic_id = unsigned(BoundMetric::Topic);
    row.community_id = unsigned(BoundMetric::Community);
    row.pair = unsigned(BoundMetric::PairLeft).zip(unsigned(BoundMetric::PairRight));
    row.graph_score = score(BoundMetric::GraphScore);
    row.text_score = score(BoundMetric::TextScore);
    row.diversity_score = score(BoundMetric::DiversityScore);
    row.residual_score = score(BoundMetric::ResidualScore);
    row.topic_score = score(BoundMetric::TopicScore);
    row.graph_metrics.clear();
    for metric in BoundMetric::ALL {
        if let BoundMetric::Graph(name) = metric
            && let Some(value) = score(metric)
        {
            row.graph_metrics.insert(name, value);
        }
    }
    row.path_count = count(BoundMetric::PathCount);
    row.path_rank = count(BoundMetric::PathRank);
}

struct TqlMatchSource {
    query: TqlQuery,
    limits: ExecutionContext,
}

impl<T: VectorType> crate::query::pipeline::PipelineOperator<T> for TqlMatchSource {
    fn name(&self) -> &'static str {
        "match_source"
    }
    fn apply(
        &self,
        _input: crate::query::pipeline::NodeSet,
        context: &mut crate::query::pipeline::PipelineContext<'_, T>,
    ) -> Result<crate::query::pipeline::NodeSet, TriviumError> {
        use crate::query::pipeline::{BindingValue, NodeRow, NodeSet};
        let mt = context.memtable;
        let memory = if self.limits.graph.is_some() {
            let memory = QueryMemory::new(context.document_memory_limit()?, mt);
            memory.include_external(mt.resident_memory_bytes());
            memory
        } else {
            QueryMemory::new(self.limits.memory_limit, mt)
        };
        let pattern = match &self.query.entry {
            QueryEntry::Match { pattern } | QueryEntry::OptionalMatch { pattern } => pattern,
            _ => {
                return Err(TriviumError::QueryExecution(
                    "MATCH 来源类型无效 (Invalid MATCH source type)".into(),
                ));
            }
        };
        let rows = if pattern.edges.iter().any(|edge| edge.var.is_some()) {
            collect_single_edge_rows(
                &self.query,
                pattern,
                mt,
                &self.limits,
                &memory,
                MatchProjection::Identity,
            )?
        } else {
            execute_binding_rows(&self.query, mt, &self.limits, &memory, MatchProjection::Identity)?
                .0
                .into_iter()
                .map(|nodes| {
                    let anchor = pattern
                        .nodes
                        .first()
                        .and_then(|node| node.var.as_ref())
                        .and_then(|name| nodes.get(name))
                        .map(|node| node.id)
                        .ok_or_else(|| TriviumError::QueryExecution("MATCH 管线来源缺少锚点身份 (MATCH pipeline source has no anchor identity)".into()))?;
                    Ok(EdgeBindingRow { nodes, edge: None, anchor })
                })
                .collect::<Result<Vec<_>, TriviumError>>()?
        };
        let mut output = Vec::with_capacity(rows.len());
        for source in rows {
            let mut bindings = BTreeMap::from([
                ("_".into(), BindingValue::Node(source.anchor)),
                (MATCH_ROW.into(), BindingValue::Bool(true)),
            ]);
            for node in &pattern.nodes {
                if let Some(name) = &node.var
                    && name != MATCH_ANCHOR
                {
                    bindings.insert(
                        name.clone(),
                        source
                            .nodes
                            .get(name)
                            .map_or(BindingValue::Null, |node| BindingValue::Node(node.id)),
                    );
                }
            }
            for edge in &pattern.edges {
                if let Some(name) = &edge.var {
                    bindings.insert(
                        name.clone(),
                        source
                            .edge
                            .clone()
                            .map_or(BindingValue::Null, BindingValue::Edge),
                    );
                }
            }
            let mut row = NodeRow::new(source.anchor);
            row.bindings = Some(Arc::new(bindings));
            output.push(row);
        }
        Ok(NodeSet::from_rows(output))
    }
}

impl<T: VectorType> crate::query::pipeline::PipelineOperator<T> for TqlScopeProjection {
    fn workspace_rows(&self, _mt: &MemTable<T>, input: usize) -> usize {
        input
    }
    fn name(&self) -> &'static str {
        "scope_projection"
    }
    fn apply(
        &self,
        mut input: crate::query::pipeline::NodeSet,
        context: &mut crate::query::pipeline::PipelineContext<'_, T>,
    ) -> Result<crate::query::pipeline::NodeSet, TriviumError> {
        for row in input.rows_mut() {
            // 同一 WITH 的所有右值读取进入阶段时的环境，再同时安装新作用域。
            let mut values = BTreeMap::new();
            for item in &self.projection.items {
                let (value, source) = projected_value(&item.expr, row, context.memtable);
                if let Some(source) = source {
                    BoundMetric::copy_all(row, source, &item.alias, &mut values);
                }
                values.insert(item.alias.clone(), value);
            }
            if row
                .bindings
                .as_ref()
                .is_some_and(|bindings| bindings.contains_key(MATCH_ROW))
            {
                values.insert(MATCH_ROW.into(), RuntimeValue::Bool(true));
            }
            if let Some(primary) = &self.primary {
                if let Some(RuntimeValue::Node(id)) = values.get(primary) {
                    row.id = *id;
                }
                activate_projected_metrics(row, primary, &values);
                BoundMetric::clear_snapshot(primary, &mut values);
                values.insert(CURRENT_BINDING.into(), RuntimeValue::Str(primary.clone()));
            }
            row.bindings = Some(Arc::new(values));
        }
        if input.estimated_bytes() > context.budget.max_node_set_bytes {
            return Err(TriviumError::QueryExecution(
                "WITH 投影超过内存预算 (WITH projection exceeds memory budget)".into(),
            ));
        }
        Ok(input)
    }
}

struct TqlBoundRank<T: VectorType> {
    name: String,
    rank: crate::query::pipeline::ExactRerank<T>,
}

impl<T: VectorType> crate::query::pipeline::PipelineOperator<T> for TqlBoundRank<T> {
    fn name(&self) -> &'static str {
        "exact_rerank"
    }

    fn apply(
        &self,
        input: crate::query::pipeline::NodeSet,
        context: &mut crate::query::pipeline::PipelineContext<'_, T>,
    ) -> crate::Result<crate::query::pipeline::NodeSet> {
        use crate::query::pipeline::NodeRow;
        let name = self.name.as_str();
        let target = |row: &NodeRow| match row.bindings.as_deref() {
            Some(values) => match values.get(name) {
                Some(RuntimeValue::Node(id)) => Some(*id),
                _ => None,
            },
            None => (name == "_").then_some(row.id),
        };
        let key = BoundMetric::Similarity.key(name);
        let quality = format!("{key}:approx");
        let score = |row: &NodeRow| {
            if current_binding(row) == name {
                row.similarity.map(|s| s.value)
            } else {
                row.bindings.as_deref().and_then(|v| match v.get(&key) {
                    Some(RuntimeValue::Float(score)) => Some(*score),
                    _ => None,
                })
            }
        };
        let mut ranked = self.rank.apply_by(
            input,
            context,
            target,
            |row, value| {
                if current_binding(row) == name {
                    row.document_score = None;
                    row.similarity = Some(value);
                } else if let Some(values) = row.bindings.as_mut() {
                    let values = Arc::make_mut(values);
                    values.remove(&quality);
                    values.insert(key.clone(), RuntimeValue::Float(value.value));
                }
            },
            |left, right| {
                score(right)
                    .unwrap_or(f64::NEG_INFINITY)
                    .total_cmp(&score(left).unwrap_or(f64::NEG_INFINITY))
                    .then_with(|| target(left).cmp(&target(right)))
                    .then_with(|| left.id.cmp(&right.id))
                    .then_with(|| crate::query::pipeline::compare_bindings(left, right))
            },
        )?;
        ranked.mark_ranked();
        Ok(ranked)
    }
}

// 空绑定可以继续参与标量投影、过滤和计数；消费节点的算子只接收实际绑定的节点。
struct TqlBoundNodes {
    name: String,
}

impl<T: VectorType> crate::query::pipeline::PipelineOperator<T> for TqlBoundNodes {
    fn name(&self) -> &'static str {
        "bound_nodes"
    }
    fn workspace_rows(&self, _: &MemTable<T>, input: usize) -> usize {
        input
    }
    fn apply(
        &self,
        mut input: crate::query::pipeline::NodeSet,
        _: &mut crate::query::pipeline::PipelineContext<'_, T>,
    ) -> crate::Result<crate::query::pipeline::NodeSet> {
        input.retain_rows(|row| matches!(row.bindings.as_deref().and_then(|values| values.get(&self.name)), Some(RuntimeValue::Node(id)) if *id == row.id));
        Ok(input)
    }
}

struct TqlOutputBinding<T: VectorType> {
    ranked: bool,
    set_operation: bool,
    per_node: bool,
    inner: Box<dyn crate::query::pipeline::PipelineOperator<T>>,
    name: String,
}
impl<T: VectorType> crate::query::pipeline::PipelineOperator<T> for TqlOutputBinding<T> {
    fn workspace_rows(&self, mt: &MemTable<T>, input: usize) -> usize {
        self.inner.workspace_rows(mt, input).max(input)
    }
    fn uses_graph(&self) -> bool {
        self.inner.uses_graph()
    }
    fn name(&self) -> &'static str {
        self.inner.name()
    }
    fn apply(
        &self,
        input: crate::query::pipeline::NodeSet,
        context: &mut crate::query::pipeline::PipelineContext<'_, T>,
    ) -> Result<crate::query::pipeline::NodeSet, TriviumError> {
        let mut origins = BTreeMap::<NodeId, Vec<_>>::new();
        let mut input_rows = input.into_rows();
        for row in &mut input_rows {
            if let Some(bindings) = &row.bindings {
                let mut bindings = bindings.as_ref().clone();
                let active = current_binding(row);
                BoundMetric::copy_all(row, active, active, &mut bindings);
                if self.set_operation {
                    bindings.remove(MATCH_ROW);
                }
                let bindings = Arc::new(bindings);
                if !self.set_operation {
                    origins.entry(row.id).or_default().push(bindings.clone());
                }
                row.bindings = Some(bindings);
            }
        }
        let output = self.inner.apply(
            crate::query::pipeline::NodeSet::from_rows(input_rows),
            context,
        )?;
        let mut rows = Vec::new();
        for row in output.into_rows() {
            let inherited = if row.bindings.is_some() {
                if self.per_node {
                    origins.get(&row.id)
                } else {
                    None
                }
            } else {
                row.path
                    .as_ref()
                    .and_then(|path| path.first())
                    .and_then(|source| origins.get(source))
                    .or_else(|| match row.provenance.source_ids.as_slice() {
                        [source] => origins.get(source),
                        [] => origins.get(&row.id),
                        _ => None,
                    })
            }
            .cloned()
            .unwrap_or_default();
            let candidates = if inherited.is_empty() {
                vec![row]
            } else {
                inherited
                    .into_iter()
                    .map(|bindings| {
                        let mut inherited = row.clone();
                        inherited.bindings = Some(bindings);
                        inherited
                    })
                    .collect()
            };
            for mut row in candidates {
                let bindings = row
                    .bindings
                    .get_or_insert_with(|| Arc::new(BTreeMap::new()));
                let bindings = Arc::make_mut(bindings);
                BoundMetric::clear_snapshot(&self.name, bindings);
                bindings.insert(self.name.clone(), RuntimeValue::Node(row.id));
                bindings.insert(CURRENT_BINDING.into(), RuntimeValue::Str(self.name.clone()));
                rows.push(row);
            }
        }
        let mut output = crate::query::pipeline::NodeSet::from_rows(rows);
        if self.ranked {
            // 融合排名与独立排名一样，后续投影即使丢弃评分列也要保留行序。
            output.mark_ranked();
        }
        Ok(output)
    }
}

struct TqlSetCombineOperator {
    ids: Vec<NodeId>,
    operation: TqlSetOperation,
}

impl<T: VectorType> crate::query::pipeline::PipelineOperator<T> for TqlSetCombineOperator {
    fn name(&self) -> &'static str {
        "tql_set_combine"
    }

    fn apply(
        &self,
        input: crate::query::pipeline::NodeSet,
        context: &mut crate::query::pipeline::PipelineContext<'_, T>,
    ) -> Result<crate::query::pipeline::NodeSet, TriviumError> {
        let mut right_ids: BTreeSet<_> = self.ids.iter().copied().collect();
        if let Some(id) = right_ids.iter().find(|id| !context.memtable.contains(**id)) {
            return Err(TriviumError::QueryExecution(format!(
                "集合运算节点 {id} 不存在 (Set operation node {id} does not exist)"
            )));
        }
        let operation = match self.operation {
            TqlSetOperation::Union => {
                // IDS 只提供节点身份；交叠的节点沿用左侧已有的绑定与分数。
                for row in input.rows() {
                    right_ids.remove(&row.id);
                }
                crate::query::pipeline::SetOperation::Union
            }
            TqlSetOperation::Intersect | TqlSetOperation::Except => {
                let keep = matches!(self.operation, TqlSetOperation::Intersect);
                let mut rows = input.into_rows();
                rows.retain(|row| right_ids.contains(&row.id) == keep);
                return Ok(crate::query::pipeline::NodeSet::from_set_rows(rows));
            }
        };
        Ok(crate::query::pipeline::combine_sets(
            input,
            crate::query::pipeline::NodeSet::from_ids(right_ids),
            operation,
        ))
    }
}

fn property_index_strategy(
    operator: &crate::query::cascades::PhysicalOperator,
) -> Option<crate::query::pipeline::PropertyIndexStrategy> {
    use crate::query::cascades::PhysicalOperator;
    use crate::query::pipeline::PropertyIndexStrategy;
    match operator {
        PhysicalOperator::PropertyHashLookup => Some(PropertyIndexStrategy::Hash),
        PhysicalOperator::PropertyOrderedLookup => Some(PropertyIndexStrategy::Ordered),
        PhysicalOperator::PropertyCompositeLookup => Some(PropertyIndexStrategy::Composite),
        PhysicalOperator::PropertyBitmapLookup => Some(PropertyIndexStrategy::Bitmap),
        PhysicalOperator::PropertyIndexIntersection => Some(PropertyIndexStrategy::Intersection),
        _ => None,
    }
}

struct PipelinePredicateFilter {
    predicate: Predicate,
    default_node: Option<String>,
}

fn numeric_equality_keys(value: &serde_json::Value) -> Vec<serde_json::Value> {
    let mut keys = vec![value.clone()];
    let Some(number) = value.as_number() else {
        return keys;
    };
    let Some(float) = number.as_f64() else {
        return keys;
    };
    // TQL 数值相等跨整数和浮点表示；属性索引仍保留 JSON 的类型键。
    let mut candidates = Vec::with_capacity(3);
    if let Some(candidate) = serde_json::Number::from_f64(float) {
        candidates.push(candidate);
    }
    if float.fract() == 0.0 {
        if (i64::MIN as f64..-(i64::MIN as f64)).contains(&float) {
            candidates.push(serde_json::Number::from(float as i64));
        }
        if (0.0..18_446_744_073_709_551_616.0).contains(&float) {
            candidates.push(serde_json::Number::from(float as u64));
        }
    }
    for candidate in candidates {
        if crate::filter::numeric_ordering(number, &candidate) == std::cmp::Ordering::Equal {
            let candidate = serde_json::Value::Number(candidate);
            if !keys.contains(&candidate) {
                keys.push(candidate);
            }
        }
    }
    keys
}

struct TqlNumericIndexFilter {
    equalities: Vec<(String, serde_json::Value)>,
}

impl<T: VectorType> crate::query::pipeline::PipelineOperator<T> for TqlNumericIndexFilter {
    fn workspace_rows(&self, _mt: &MemTable<T>, input: usize) -> usize {
        input
    }
    fn name(&self) -> &'static str {
        "tql_numeric_index_filter"
    }

    fn apply(
        &self,
        mut input: crate::query::pipeline::NodeSet,
        context: &mut crate::query::pipeline::PipelineContext<'_, T>,
    ) -> Result<crate::query::pipeline::NodeSet, TriviumError> {
        for (field, value) in &self.equalities {
            let postings: Option<Vec<_>> = numeric_equality_keys(value)
                .iter()
                .map(|key| context.memtable.property_posting(field, key))
                .collect();
            if let Some(postings) = postings {
                input.retain_rows(|row| postings.iter().any(|posting| posting.contains(row.id)));
            }
        }
        Ok(input)
    }
}

impl<T: VectorType> crate::query::pipeline::PipelineOperator<T> for PipelinePredicateFilter {
    fn workspace_rows(&self, _mt: &MemTable<T>, input: usize) -> usize {
        input
    }
    fn name(&self) -> &'static str {
        "tql_pipeline_filter"
    }

    fn apply(
        &self,
        mut input: crate::query::pipeline::NodeSet,
        context: &mut crate::query::pipeline::PipelineContext<'_, T>,
    ) -> Result<crate::query::pipeline::NodeSet, TriviumError> {
        input.retain_rows(|row| {
            eval_pipeline_row_predicate(
                &self.predicate,
                row,
                context.memtable,
                self.default_node.as_deref(),
            )
        });
        Ok(input)
    }
}

// 节点指标属于产生该节点的绑定；即便两个绑定指向同一 ID，指标也可能不同。
fn projected_value<'a, T: VectorType>(
    expr: &'a TqlExpr,
    row: &crate::query::pipeline::NodeRow,
    mt: &MemTable<T>,
) -> (RuntimeValue, Option<&'a str>) {
    if let TqlExpr::Coalesce(items) = expr {
        return items
            .iter()
            .map(|item| projected_value(item, row, mt))
            .find(|(value, _)| !matches!(value, RuntimeValue::Null))
            .unwrap_or((RuntimeValue::Null, None));
    }
    let value = eval_pipeline_row_expr(expr, row, mt);
    let source = match (expr, &value) {
        (TqlExpr::Variable(name), RuntimeValue::Node(_)) => Some(name.as_str()),
        _ => None,
    };
    (value, source)
}

fn eval_pipeline_row_expr<T: VectorType>(
    expr: &TqlExpr,
    row: &crate::query::pipeline::NodeRow,
    mt: &MemTable<T>,
) -> RuntimeValue {
    match expr {
        TqlExpr::Variable(var) => row
            .bindings
            .as_ref()
            .and_then(|bindings| bindings.get(var))
            .cloned()
            .unwrap_or_else(|| {
                if row.bindings.is_none() && var == "_" {
                    RuntimeValue::Node(row.id)
                } else {
                    RuntimeValue::Null
                }
            }),
        TqlExpr::Property { var, field } => {
            if let Some(value) = row.bindings.as_ref().and_then(|bindings| bindings.get(var)) {
                return runtime_property(value, field, mt);
            }
            if row.bindings.is_some() || var != "_" {
                return RuntimeValue::Null;
            }
            if field == "id" {
                runtime_u64(row.id)
            } else {
                mt.get_payload(row.id)
                    .map(|payload| json_to_runtime(&payload[field]))
                    .unwrap_or(RuntimeValue::Null)
            }
        }
        TqlExpr::Similarity { var } => BoundMetric::Similarity.value(row, var),
        TqlExpr::Depth { var } => BoundMetric::Depth.value(row, var),
        TqlExpr::GraphScore { var } => BoundMetric::GraphScore.value(row, var),
        TqlExpr::TextScore { var } => BoundMetric::TextScore.value(row, var),
        TqlExpr::DiversityScore { var } => BoundMetric::DiversityScore.value(row, var),
        TqlExpr::ResidualScore { var } => BoundMetric::ResidualScore.value(row, var),
        TqlExpr::Topic { var } => BoundMetric::Topic.value(row, var),
        TqlExpr::TopicScore { var } => BoundMetric::TopicScore.value(row, var),
        TqlExpr::Community { var } => BoundMetric::Community.value(row, var),
        TqlExpr::PairLeft { var } => BoundMetric::PairLeft.value(row, var),
        TqlExpr::PairRight { var } => BoundMetric::PairRight.value(row, var),
        TqlExpr::GraphMetric { var, metric } => {
            crate::query::pipeline::graph_metric_from_name(metric)
                .map_or(RuntimeValue::Null, |metric| {
                    BoundMetric::Graph(metric).value(row, var)
                })
        }
        TqlExpr::PathStrength { var } => BoundMetric::PathStrength.value(row, var),
        TqlExpr::PathCount { var } => BoundMetric::PathCount.value(row, var),
        TqlExpr::PathTruncated { var } => BoundMetric::PathTruncated.value(row, var),
        TqlExpr::Path { var } => BoundMetric::Path.value(row, var),
        TqlExpr::PathLength { var } => match BoundMetric::Path.value(row, var) {
            RuntimeValue::Path(path) => runtime_u64(path.len().saturating_sub(1) as u64),
            _ => RuntimeValue::Null,
        },
        TqlExpr::PathRank { var } => BoundMetric::PathRank.value(row, var),
        TqlExpr::Binary { left, op, right } => eval_binary(
            eval_pipeline_row_expr(left, row, mt),
            *op,
            eval_pipeline_row_expr(right, row, mt),
        ),
        TqlExpr::Coalesce(values) => values
            .iter()
            .map(|value| eval_pipeline_row_expr(value, row, mt))
            .find(|value| !matches!(value, RuntimeValue::Null))
            .unwrap_or(RuntimeValue::Null),
        TqlExpr::IsNull { expr, negated } => RuntimeValue::Bool(
            matches!(eval_pipeline_row_expr(expr, row, mt), RuntimeValue::Null) != *negated,
        ),
        TqlExpr::Parameter(_) => RuntimeValue::Null,
        TqlExpr::Literal(literal) => lit_to_runtime(literal),
    }
}

fn eval_pipeline_row_predicate<T: VectorType>(
    predicate: &Predicate,
    row: &crate::query::pipeline::NodeRow,
    mt: &MemTable<T>,
    default_node: Option<&str>,
) -> bool {
    match predicate {
        Predicate::Compare { left, op, right } => compare_runtime(
            &eval_pipeline_row_expr(left, row, mt),
            op,
            &eval_pipeline_row_expr(right, row, mt),
        ),
        Predicate::DocFilter { var, filter } => {
            let Some(name) = var.as_deref().or(default_node) else {
                return false;
            };
            let implicit = RuntimeValue::Node(row.id);
            let bound = match row.bindings.as_deref() {
                Some(values) => values.get(name),
                None if name == "_" => Some(&implicit),
                None => None,
            };
            match bound {
                Some(RuntimeValue::Node(id)) => mt
                    .get_payload(*id)
                    .is_some_and(|payload| filter.matches(&payload)),
                Some(RuntimeValue::Edge(edge)) => filter.matches(&edge_json(edge)),
                Some(RuntimeValue::Json(value)) => filter.matches(value),
                _ => false,
            }
        }
        Predicate::And(left, right) => {
            eval_pipeline_row_predicate(left, row, mt, default_node)
                && eval_pipeline_row_predicate(right, row, mt, default_node)
        }
        Predicate::Or(left, right) => {
            eval_pipeline_row_predicate(left, row, mt, default_node)
                || eval_pipeline_row_predicate(right, row, mt, default_node)
        }
        Predicate::Not(inner) => !eval_pipeline_row_predicate(inner, row, mt, default_node),
    }
}

fn runtime_to_tql_value<T: VectorType>(
    value: RuntimeValue,
    mt: &MemTable<T>,
    memory: &QueryMemory,
) -> Result<TqlValue<T>, TriviumError> {
    Ok(match value {
        RuntimeValue::Int(value) => TqlValue::Int(value),
        RuntimeValue::UInt(value) => TqlValue::UInt(value),
        RuntimeValue::Float(value) => TqlValue::Float(value),
        RuntimeValue::Str(value) => TqlValue::String(value),
        RuntimeValue::Bool(value) => TqlValue::Bool(value),
        RuntimeValue::Path(value) => TqlValue::Path(value),
        RuntimeValue::Json(value) => json_to_tql_value(value),
        RuntimeValue::Node(id) => TqlValue::Node(memory.snapshot(id, mt)?),
        RuntimeValue::Edge(edge) => TqlValue::Edge(edge),
        RuntimeValue::Null => TqlValue::Null,
    })
}

fn rank_vector<T: VectorType>(rank: &RankClause, mt: &MemTable<T>) -> Result<Vec<T>, TriviumError> {
    if rank.vector.len() != mt.dim() {
        return Err(TriviumError::DimensionMismatch {
            expected: mt.dim(),
            got: rank.vector.len(),
        });
    }
    let query_vector: Vec<T> = rank
        .vector
        .iter()
        .map(T::from_json_number)
        .collect::<Result<Vec<_>, _>>()?;
    crate::vector::validate_query_vector(&query_vector, mt.dim())?;
    Ok(query_vector)
}

type RankBindings<T, R> = fn(&R) -> (&HashMap<String, Node<T>>, Option<&EdgeView>);

struct RankAnchors<'a, T, R> {
    rank: &'a RankClause,
    query_vector: Vec<T>,
    limits: &'a ExecutionContext,
    bindings: RankBindings<T, R>,
    canonical: BTreeMap<NodeId, (Vec<NodeId>, R)>,
    seen: usize,
}

impl<'a, T: VectorType, R> RankAnchors<'a, T, R> {
    fn new(
        rank: &'a RankClause,
        mt: &MemTable<T>,
        limits: &'a ExecutionContext,
        bindings: RankBindings<T, R>,
    ) -> crate::Result<Self> {
        let query_vector = rank_vector(rank, mt)
            .map_err(|error| limits.error(error, QueryErrorStage::Plan, SourceSelector::Rank))?;
        Ok(Self {
            rank,
            query_vector,
            limits,
            bindings,
            canonical: BTreeMap::new(),
            seen: 0,
        })
    }
}

impl<T, R> matching::MatchSink<R> for RankAnchors<'_, T, R> {
    fn len(&self) -> usize {
        self.seen
    }
    fn truncate(&mut self, limit: usize) {
        // RANK 需要完整输入；行超限已由 admit_input_rows 拒绝。
        debug_assert!(limit >= self.seen);
    }
    fn emit(&mut self, row: R) -> crate::Result<()> {
        self.admit(row).map_err(|error| {
            self.limits
                .error(error, QueryErrorStage::Plan, SourceSelector::Rank)
        })
    }
}

impl<T, R> RankAnchors<'_, T, R> {
    fn admit(&mut self, row: R) -> crate::Result<()> {
        self.limits.check_cancelled()?;
        let (nodes, edge) = (self.bindings)(&row);
        let anchor = nodes
            .get(&self.rank.var)
            .ok_or_else(|| {
                TriviumError::QueryExecution(format!(
                    "RANK 变量 {} 未在 MATCH 中绑定 (Unbound MATCH ranking variable)",
                    self.rank.var
                ))
            })?
            .id;
        if self.canonical.len() >= MAX_BUDGET && !self.canonical.contains_key(&anchor) {
            return Err(TriviumError::QueryExecution(format!(
                "GraphFirst 锚点超过上限 (GraphFirst anchor limit exceeded): {MAX_BUDGET}"
            )));
        }
        self.seen += 1;
        let mut variables: Vec<(&str, NodeId)> = nodes
            .iter()
            .map(|(var, node)| (var.as_str(), node.id))
            .collect();
        variables.sort_unstable();
        let binding_key: Vec<NodeId> = variables.into_iter().map(|(_, id)| id).collect();
        match self.canonical.entry(anchor) {
            std::collections::btree_map::Entry::Vacant(entry) => {
                entry.insert((binding_key, row));
            }
            std::collections::btree_map::Entry::Occupied(mut entry) => {
                let (key, previous) = entry.get();
                if binding_key
                    .cmp(key)
                    .then_with(|| {
                        edge.map(EdgeView::identity)
                            .cmp(&(self.bindings)(previous).1.map(EdgeView::identity))
                    })
                    .is_lt()
                {
                    entry.insert((binding_key, row));
                }
            }
        }
        Ok(())
    }
}

impl<T: VectorType, R> RankAnchors<'_, T, R> {
    fn score(self, mt: &MemTable<T>) -> crate::Result<Vec<R>> {
        let limits = self.limits;
        let rank_error = |error| limits.error(error, QueryErrorStage::Plan, SourceSelector::Rank);
        let top_k = self.rank.top_k;
        // 分数和节点身份构成全序。仅保留前 K 行，输出过程逐行响应取消。
        let mut ranked = BTreeMap::new();
        #[cfg(feature = "test-hooks")]
        crate::test_hooks::hit(crate::test_hooks::ConcurrencyPoint::GraphFirstScore);
        let scorer = crate::index::exact::QueryScorer::new(&self.query_vector);
        for (anchor_id, (_, row)) in self.canonical {
            limits.check_cancelled().map_err(rank_error)?;
            let vector = mt
                .get_vector(anchor_id)
                .ok_or_else(|| {
                    TriviumError::QueryExecution(format!(
                        "排名锚点缺少向量 (Ranking anchor has no vector): {anchor_id}"
                    ))
                })
                .map_err(rank_error)?;
            let score = scorer.score(vector);
            if score.is_finite() {
                let candidate = crate::index::exact::Candidate {
                    score,
                    id: anchor_id,
                };
                if ranked.len() < top_k
                    || ranked
                        .last_key_value()
                        .is_some_and(|(worst, _)| candidate < *worst)
                {
                    if ranked.len() == top_k {
                        ranked.pop_last();
                    }
                    ranked.insert(candidate, row);
                }
            }
        }
        let mut output = Vec::with_capacity(ranked.len());
        for row in ranked.into_values() {
            limits.check_cancelled().map_err(rank_error)?;
            output.push(row);
        }
        Ok(output)
    }
}

// ═══════════════════════════════════════════════════════════════════════
//  FIND 执行路径
// ═══════════════════════════════════════════════════════════════════════

fn find_projects_only_identity(query: &TqlQuery) -> bool {
    let ReturnClause::Expressions(items) = &query.returns else {
        return false;
    };
    let identity = |kind: &ReturnExprKind| matches!(kind, ReturnExprKind::Property(var, field) if var == "_" && field == "id");
    query.rank.is_none()
        && items.iter().all(|item| identity(&item.kind) || is_count_star(&item.kind)
            || matches!(&item.kind, ReturnExprKind::Aggregate(AggFunc::Count, inner) if identity(inner)))
        && query.order_by.iter().all(|order| match &order.expr {
            TqlExpr::Property { var, field } => var == "_" && field == "id",
            TqlExpr::Variable(var) => items.iter().any(|item| return_column_name(item) == *var),
            _ => false,
        })
}

fn find_bitmap<'a, 'm, T: VectorType>(
    filter: &Filter,
    mt: &'a MemTable<T>,
    memory: &'m QueryMemory<'_>,
    leases: &mut Vec<memory::Temporary<'m>>,
    mut field_used: impl FnMut(&str),
) -> crate::Result<Option<super::planner::bitmap::Expression<'a>>> {
    if !matches!(
        filter,
        Filter::And(..) | Filter::Or(..) | Filter::In(..) | Filter::Nin(..) | Filter::Ne(..)
    ) {
        return Ok(None);
    }
    let expression = super::planner::bitmap::Expression::compile(filter, mt, &mut |field| {
        let bytes = size_of::<roaring::treemap::Iter<'_>>().saturating_add(256);
        leases.push(memory.temporary(bytes)?);
        field_used(field);
        Ok::<_, TriviumError>(())
    })?;
    if expression.is_none() {
        leases.clear();
    }
    Ok(expression)
}

fn execute_find<T: VectorType>(
    filter: &Filter,
    query: &TqlQuery,
    mt: &MemTable<T>,
    row_limit: usize,
    control: Option<&QueryControl>,
    memory: &QueryMemory,
    values_only: bool,
) -> Result<(TqlResult<T>, bool), TriviumError> {
    if row_limit == 0 || query.limit == Some(0) {
        return Ok((Vec::new(), false));
    }
    let mut results = Vec::new();
    let cursor = find_ordered_field(query).and_then(|(field, desc)| {
        let bound = super::planner::ordered_range(filter)
            .filter(|(name, ..)| *name == field)
            .map(|(_, op, inclusive, value)| (op, inclusive, value));
        mt.property_indexes().ordered_cursor(field, desc, bound)
    });
    let ordered_output = cursor.is_some();
    let mut filter_covered = false;
    // 单一等值和范围保留原有的有序/哈希入口；组合位图直接流入谓词及分页。
    let mut bitmap_leases = Vec::new();
    let bitmap = if cursor.is_none() {
        find_bitmap(filter, mt, memory, &mut bitmap_leases, |_| {})?
    } else {
        None
    };
    let mut page_lease = None;
    let candidate_ids: Box<dyn Iterator<Item = NodeId> + '_> = if let Some(cursor) = cursor {
        Box::new(cursor)
    } else if let Some(expression) = &bitmap {
        expression.ids(mt)
    } else {
        let mut plan = plan_find_filter(query, filter, mt, row_limit, &mut page_lease, |bytes| {
            memory.temporary(bytes)
        })?;
        record_scan_advice(control, &plan.access_path, Some(filter), false, mt);
        filter_covered = query.predicate.is_none()
            && matches!(
                (&plan.access_path, filter),
                (AccessPath::PropertyIndex { field: indexed }, Filter::Eq(field, _)) if indexed == field
            );
        if matches!(
            plan.access_path,
            AccessPath::FullNodeScan | AccessPath::ColdPayloadScan
        ) {
            Box::new(mt.active_node_ids())
        } else {
            // 未指定顺序时，所有访问路径统一按实体身份分页。
            plan.candidates.sort_unstable();
            Box::new(plan.candidates.into_iter())
        }
    };
    let fields = match &query.returns {
        ReturnClause::Expressions(items)
            if values_only
                && query.rank.is_none()
                && items
                    .iter()
                    .all(|item| matches!(&item.kind, ReturnExprKind::Property(..))) =>
        {
            Some(items)
        }
        _ => None,
    };
    let identities_only = filter_covered && values_only && find_projects_only_identity(query);
    for (scanned, id) in candidate_ids.enumerate() {
        if scanned & 0xff == 0
            && let Some(control) = control
        {
            control.check()?;
        }

        let node = if identities_only {
            if !mt.contains(id) {
                continue;
            }
            memory.retain(256)?;
            Node {
                id,
                payload: serde_json::Value::Null,
                vector: Vec::new(),
                edges: Vec::new(),
            }
        } else {
            let _decode = memory.temporary(mt.payload_query_peak(id)?)?;
            let payload = match mt.try_get_payload(id)? {
                Some(p) => p,
                None => continue,
            };

            // 索引已完整覆盖简单等值条件时，只读取 Payload 供投影使用。
            if !filter_covered && !filter.matches(&payload) {
                continue;
            }

            // WHERE 二次过滤（FIND 场景下 var=None 作用于当前节点）
            if let Some(pred) = &query.predicate
                && !eval_predicate_single(pred, id, &payload)
            {
                continue;
            }

            if let Some(fields) = fields {
                let projected = if query.order_by.is_empty() {
                    memory.retain(256)?;
                    let mut selected = serde_json::Map::new();
                    for item in fields {
                        if let ReturnExprKind::Property(var, field) = &item.kind
                            && var == "_"
                            && field != "id"
                            && !selected.contains_key(field)
                            && let Some(value) = payload.get(field)
                        {
                            memory.retain(field.len().saturating_add(128).saturating_add(
                                crate::storage::payload_store::query_clone_peak(value),
                            ))?;
                            selected.insert(field.clone(), value.clone());
                        }
                    }
                    serde_json::Value::Object(selected)
                } else {
                    // 排序可以读取未投影字段和别名对象。
                    memory.retain(
                        crate::storage::payload_store::query_clone_peak(&payload)
                            .saturating_add(256),
                    )?;
                    (*payload).clone()
                };
                Node {
                    id,
                    payload: projected,
                    vector: Vec::new(),
                    edges: Vec::new(),
                }
            } else {
                memory.retain(memory::node_bytes(id, mt)?)?;
                let Some(node) = build_node_with_payload(id, payload, mt) else {
                    continue;
                };
                node
            }
        };

        // FIND 的节点身份固定绑定到 _，返回列和聚合分别从同一个输入求值。
        let row = HashMap::from([("_".to_owned(), node)]);
        results.push(row);
        if results.len() >= row_limit {
            break;
        }
    }

    Ok((results, ordered_output))
}
fn plan_find_filter<T: VectorType, L>(
    query: &TqlQuery,
    filter: &Filter,
    mt: &MemTable<T>,
    row_limit: usize,
    page_lease: &mut Option<L>,
    admit: impl FnMut(usize) -> crate::Result<L>,
) -> crate::Result<NodeAccessPlan> {
    let candidate_limit = if query.predicate.is_none() {
        row_limit
    } else {
        usize::MAX
    };
    super::planner::try_plan_filter(filter, Some(candidate_limit), mt, page_lease, admit)
}

fn find_ordered_field(query: &TqlQuery) -> Option<(&str, bool)> {
    if query.order_by.len() != 1 || query.rank.is_some() {
        return None;
    }
    let order = &query.order_by[0];
    let TqlExpr::Property { var, field } = &order.expr else {
        return None;
    };
    // 返回别名先在投影作用域求值，事实字段的索引须先证明排序等价。
    let projected = match &query.returns {
        ReturnClause::Expressions(items) => items
            .iter()
            .rev()
            .find(|item| return_column_name(item) == *var),
        _ => None,
    };
    let is_node = projected.map_or(
        var == "_",
        |item| matches!(&item.kind, ReturnExprKind::Var(name) if name == "_"),
    );
    if !is_node {
        return None;
    }
    if field == "id" {
        return None;
    }
    Some((field, order.descending))
}

fn find_ordered_find_plan<T: VectorType>(
    query: &TqlQuery,
    mt: &MemTable<T>,
) -> Option<super::planner::NodeAccessPlan> {
    let (field, descending) = find_ordered_field(query)?;
    mt.property_indexes()
        .has_exact_ordered_index(field)
        .then(|| NodeAccessPlan {
            access_path: AccessPath::OrderedPropertyIndex {
                field: field.into(),
                descending,
            },
            estimated_rows: mt.node_count(),
            candidates: Vec::new(),
        })
}

// ═══════════════════════════════════════════════════════════════════════
//  MATCH 执行路径
// ═══════════════════════════════════════════════════════════════════════

fn visit_matches<T: VectorType>(
    pattern: &TqlPattern,
    query: &TqlQuery,
    mt: &MemTable<T>,
    row_limit: usize,
    optional: bool,
    limits: &ExecutionContext,
    memory: &QueryMemory,
    projection: MatchProjection,
    results: &mut impl matching::MatchSink<HashMap<String, Node<T>>>,
) -> Result<(), TriviumError> {
    if query.limit == Some(0) || row_limit == 0 {
        return Ok(());
    }
    // 建立变量映射
    let mut var_map: HashMap<String, usize> = HashMap::new();
    for node_pat in &pattern.nodes {
        if let Some(var) = &node_pat.var {
            let next_idx = var_map.len();
            var_map.entry(var.clone()).or_insert(next_idx);
        }
    }

    // 代表行及排序可引用 RETURN 以外的变量；分别保留各变量的身份或所需字段。
    let return_vars = if counts_match_rows(query) {
        Vec::new()
    } else {
        var_map.keys().cloned().collect::<Vec<_>>()
    };

    let graph = limits.graph(mt);
    let match_plan = scoped_match_plan(query, pattern, mt, optional, limits);
    let planned_pattern = &match_plan.pattern;
    let full_scan = matches!(
        match_plan.access_path,
        AccessPath::FullNodeScan | AccessPath::ColdPayloadScan
    );
    let start_candidates: Box<dyn Iterator<Item = NodeId> + '_> = if full_scan {
        Box::new(mt.active_node_ids())
    } else {
        Box::new(match_plan.candidates.into_iter())
    };

    let step_budget = if pattern.edges.is_empty() {
        usize::MAX
    } else {
        MAX_BUDGET
    };

    let _workspace = memory.temporary(matching::workspace_bytes(
        planned_pattern,
        graph.node_count(),
    )?)?;
    let mut budget = matching::WorkBudget::new(step_budget, limits.query_control.as_ref());
    for start_id in start_candidates {
        limits.check_cancelled()?;
        if let Some(filter) = &planned_pattern.nodes[0].filter
            && !matches_filter_with_id(filter, start_id, mt, memory)?
        {
            continue;
        }
        let result_start = results.len();
        let mut env = vec![None; var_map.len()];
        let cont = matching::walk(
            mt,
            &graph,
            planned_pattern,
            query.predicate.as_ref(),
            &return_vars,
            &|var, id| projection.snapshot(query, var, id, mt, memory),
            &var_map,
            &mut env,
            start_id,
            results,
            &mut budget,
            row_limit,
            memory,
        )?;
        if !cont {
            break;
        }
        if optional && results.len() == result_start {
            let mut row = HashMap::new();
            if let Some(var) = &pattern.nodes[0].var
                && return_vars.contains(var)
                && let node = projection.snapshot(query, var, start_id, mt, memory)?
            {
                row.insert(var.clone(), node);
            }
            results.emit(row)?;
            if results.len() >= row_limit {
                break;
            }
        }
    }

    Ok(())
}

// ═══════════════════════════════════════════════════════════════════════
//  SEARCH 执行路径 (桥接到向量管线)
// ═══════════════════════════════════════════════════════════════════════

fn shorthand_search_filter(query: &TqlQuery) -> Option<&Filter> {
    match (&query.entry, &query.predicate) {
        (QueryEntry::Search { expand: None, .. }, Some(Predicate::DocFilter { var, filter }))
            if query.pipeline.is_empty() && var.as_deref().is_none_or(|name| name == "_") =>
        {
            Some(filter)
        }
        _ => None,
    }
}

fn lower_shorthand_search<T: VectorType>(
    vector: &[serde_json::Number],
    top_k: usize,
    expand: Option<&ExpandClause>,
    search_filter: Option<&Filter>,
    mt: &MemTable<T>,
) -> Result<Vec<Box<dyn crate::query::pipeline::PipelineOperator<T>>>, TriviumError> {
    if let Some(filter) = search_filter {
        use crate::query::pipeline::{
            ExactRerank, FilteredNodeScanSource, NodeIdsSource, PayloadFilter, PipelineOperator,
        };
        let plan = plan_filter_with_limit(filter, Some(usize::MAX), mt);
        let mut stages: Vec<Box<dyn PipelineOperator<T>>> = match plan.access_path {
            AccessPath::FullNodeScan | AccessPath::ColdPayloadScan => {
                vec![Box::new(FilteredNodeScanSource {
                    filter: filter.clone(),
                })]
            }
            _ => vec![
                Box::new(NodeIdsSource {
                    ids: plan.candidates,
                }),
                Box::new(PayloadFilter {
                    filter: filter.clone(),
                }),
            ],
        };
        stages.push(Box::new(ExactRerank {
            query: vector
                .iter()
                .map(T::from_json_number)
                .collect::<Result<_, _>>()?,
            top_k: Some(top_k),
        }));
        return Ok(stages);
    }
    crate::query::pipeline::lower_search_entry(vector, top_k, expand)
}

// ═══════════════════════════════════════════════════════════════════════
//  统一 Predicate 评估器
// ═══════════════════════════════════════════════════════════════════════

/// 在多变量环境下评估谓词（MATCH 场景）
fn eval_predicate_env<T: VectorType>(
    pred: &Predicate,
    env: &[Option<u64>],
    var_map: &HashMap<String, usize>,
    mt: &MemTable<T>,
    memory: &QueryMemory,
) -> crate::Result<bool> {
    Ok(match pred {
        Predicate::Compare { left, op, right } => {
            let mut values = Vec::new();
            let lhs = eval_tql_expr(left, env, var_map, mt, memory, &mut values)?;
            let rhs = eval_tql_expr(right, env, var_map, mt, memory, &mut values)?;
            compare_runtime(&lhs, op, &rhs)
        }
        Predicate::DocFilter { var, filter } => {
            let id = match var {
                Some(name) => var_map.get(name).and_then(|&slot| env[slot]),
                None => env.iter().copied().flatten().next(),
            };
            match id {
                Some(id) => mt.matches_payload_filter(id, filter)?,
                None => false,
            }
        }
        Predicate::And(a, b) => {
            eval_predicate_env(a, env, var_map, mt, memory)?
                && eval_predicate_env(b, env, var_map, mt, memory)?
        }
        Predicate::Or(a, b) => {
            eval_predicate_env(a, env, var_map, mt, memory)?
                || eval_predicate_env(b, env, var_map, mt, memory)?
        }
        Predicate::Not(inner) => !eval_predicate_env(inner, env, var_map, mt, memory)?,
    })
}

/// 在单节点上下文中评估谓词（FIND / SEARCH 场景）
fn eval_predicate_single(pred: &Predicate, id: NodeId, payload: &serde_json::Value) -> bool {
    match pred {
        Predicate::Compare { left, op, right } => {
            // 单节点场景下，属性访问的 var 被忽略，直接用当前 id
            let lval = eval_tql_expr_single(left, id, payload);
            let rval = eval_tql_expr_single(right, id, payload);
            compare_runtime(&lval, op, &rval)
        }

        Predicate::DocFilter { filter, .. } => filter.matches(payload),

        Predicate::And(a, b) => {
            eval_predicate_single(a, id, payload) && eval_predicate_single(b, id, payload)
        }
        Predicate::Or(a, b) => {
            eval_predicate_single(a, id, payload) || eval_predicate_single(b, id, payload)
        }
        Predicate::Not(inner) => !eval_predicate_single(inner, id, payload),
    }
}

// ═══════════════════════════════════════════════════════════════════════
//  表达式求值 & 比较
// ═══════════════════════════════════════════════════════════════════════

fn tql_value_runtime<T>(value: &TqlValue<T>) -> RuntimeValue {
    match value {
        TqlValue::Node(value) => RuntimeValue::Node(value.id),
        TqlValue::Edge(value) => RuntimeValue::Edge(value.clone()),
        TqlValue::Path(value) => RuntimeValue::Path(value.clone()),
        TqlValue::Int(value) => RuntimeValue::Int(*value),
        TqlValue::UInt(value) => RuntimeValue::UInt(*value),
        TqlValue::Float(value) => RuntimeValue::Float(*value),
        TqlValue::String(value) => RuntimeValue::Str(value.clone()),
        TqlValue::Bool(value) => RuntimeValue::Bool(*value),
        TqlValue::List(value) => RuntimeValue::Json(serde_json::Value::Array(value.clone())),
        TqlValue::Object(value) => RuntimeValue::Json(serde_json::Value::Object(value.clone())),
        TqlValue::Null => RuntimeValue::Null,
    }
}

// 求值与工作区准入共用借用视图，保留内建字段优先级，并只在准入后复制数据。
enum EdgeField<'a> {
    Id(NodeId),
    Weight(f32),
    Text(&'a str),
    Json(&'a serde_json::Value),
    Null,
}

impl<'a> EdgeField<'a> {
    fn select(edge: &'a EdgeView, field: &str) -> Self {
        match field {
            "source" | "source_id" => Self::Id(edge.source_id),
            "target" | "target_id" => Self::Id(edge.target_id),
            "weight" => Self::Weight(edge.weight),
            "label" => Self::Text(&edge.label),
            "graph_id" => edge.graph_id.as_deref().map_or(Self::Null, Self::Text),
            "metadata" => Self::Json(&edge.metadata),
            key => edge.metadata.get(key).map_or(Self::Null, Self::Json),
        }
    }

    fn into_value(self) -> RuntimeValue {
        match self {
            Self::Id(id) => runtime_u64(id),
            Self::Weight(weight) => RuntimeValue::Float(f64::from(weight)),
            Self::Text(s) => RuntimeValue::Str(s.to_owned()),
            Self::Json(value) => json_to_runtime(value),
            Self::Null => RuntimeValue::Null,
        }
    }

    fn clone_peak(&self) -> usize {
        match self {
            Self::Text(s) => s.len().saturating_add(64),
            Self::Json(value) => crate::storage::payload_store::query_clone_peak(value),
            _ => 64,
        }
    }
}

fn runtime_property<T: VectorType>(
    value: &RuntimeValue,
    field: &str,
    mt: &MemTable<T>,
) -> RuntimeValue {
    match value {
        RuntimeValue::Node(id) if field == "id" => runtime_u64(*id),
        RuntimeValue::Node(id) => mt
            .get_payload(*id)
            .map_or(RuntimeValue::Null, |value| json_to_runtime(&value[field])),
        RuntimeValue::Json(value) => json_to_runtime(&value[field]),
        RuntimeValue::Edge(edge) => EdgeField::select(edge, field).into_value(),
        _ => RuntimeValue::Null,
    }
}

fn eval_tql_expr<'a, T: VectorType>(
    expr: &TqlExpr,
    env: &[Option<u64>],
    var_map: &HashMap<String, usize>,
    mt: &MemTable<T>,
    memory: &'a QueryMemory<'a>,
    retained: &mut Vec<memory::Temporary<'a>>,
) -> crate::Result<RuntimeValue> {
    Ok(match expr {
        TqlExpr::Variable(var) => var_map
            .get(var)
            .and_then(|index| env.get(*index))
            .copied()
            .flatten()
            .map_or(RuntimeValue::Null, RuntimeValue::Node),
        TqlExpr::Parameter(_) => RuntimeValue::Null,
        TqlExpr::Binary { left, op, right } => eval_binary(
            eval_tql_expr(left, env, var_map, mt, memory, retained)?,
            *op,
            eval_tql_expr(right, env, var_map, mt, memory, retained)?,
        ),
        TqlExpr::Coalesce(values) => {
            for expr in values {
                let value = eval_tql_expr(expr, env, var_map, mt, memory, retained)?;
                if !matches!(value, RuntimeValue::Null) {
                    return Ok(value);
                }
            }
            RuntimeValue::Null
        }
        TqlExpr::IsNull { expr, negated } => RuntimeValue::Bool(
            matches!(
                eval_tql_expr(expr, env, var_map, mt, memory, retained)?,
                RuntimeValue::Null
            ) != *negated,
        ),
        TqlExpr::Path { .. }
        | TqlExpr::PathLength { .. }
        | TqlExpr::PathRank { .. }
        | TqlExpr::PairLeft { .. }
        | TqlExpr::PairRight { .. } => RuntimeValue::Null,
        TqlExpr::Similarity { .. }
        | TqlExpr::GraphScore { .. }
        | TqlExpr::GraphMetric { .. }
        | TqlExpr::TextScore { .. }
        | TqlExpr::DiversityScore { .. }
        | TqlExpr::ResidualScore { .. }
        | TqlExpr::Topic { .. }
        | TqlExpr::TopicScore { .. }
        | TqlExpr::Depth { .. }
        | TqlExpr::PathStrength { .. }
        | TqlExpr::PathCount { .. }
        | TqlExpr::PathTruncated { .. }
        | TqlExpr::Community { .. } => RuntimeValue::Null,
        TqlExpr::Property { var, field } => {
            if let Some(&idx) = var_map.get(var)
                && let Some(id) = env[idx]
            {
                if field == "id" {
                    return Ok(runtime_u64(id));
                }
                let decoding = memory.temporary(mt.payload_query_peak(id)?)?;
                if let Some(payload) = mt.try_get_payload(id)? {
                    let value = json_to_runtime(&payload[field]);
                    if matches!(value, RuntimeValue::Json(_) | RuntimeValue::Str(_)) {
                        retained.push(decoding);
                    }
                    return Ok(value);
                }
            }
            RuntimeValue::Null
        }
        TqlExpr::Literal(lit) => lit_to_runtime(lit),
    })
}

fn eval_tql_expr_single(expr: &TqlExpr, id: NodeId, payload: &serde_json::Value) -> RuntimeValue {
    match expr {
        TqlExpr::Variable(var) if var == "_" => RuntimeValue::Node(id),
        TqlExpr::Variable(var) => json_to_runtime(&payload[var]),
        TqlExpr::Parameter(_) => RuntimeValue::Null,
        TqlExpr::Binary { left, op, right } => eval_binary(
            eval_tql_expr_single(left, id, payload),
            *op,
            eval_tql_expr_single(right, id, payload),
        ),
        TqlExpr::Coalesce(values) => values
            .iter()
            .map(|value| eval_tql_expr_single(value, id, payload))
            .find(|value| !matches!(value, RuntimeValue::Null))
            .unwrap_or(RuntimeValue::Null),
        TqlExpr::IsNull { expr, negated } => RuntimeValue::Bool(
            matches!(eval_tql_expr_single(expr, id, payload), RuntimeValue::Null) != *negated,
        ),
        TqlExpr::Similarity { .. }
        | TqlExpr::GraphScore { .. }
        | TqlExpr::GraphMetric { .. }
        | TqlExpr::TextScore { .. }
        | TqlExpr::DiversityScore { .. }
        | TqlExpr::ResidualScore { .. }
        | TqlExpr::Topic { .. }
        | TqlExpr::TopicScore { .. }
        | TqlExpr::Depth { .. }
        | TqlExpr::PathStrength { .. }
        | TqlExpr::PathCount { .. }
        | TqlExpr::PathTruncated { .. }
        | TqlExpr::Community { .. }
        | TqlExpr::Path { .. }
        | TqlExpr::PathLength { .. }
        | TqlExpr::PathRank { .. }
        | TqlExpr::PairLeft { .. }
        | TqlExpr::PairRight { .. } => RuntimeValue::Null,
        TqlExpr::Property { field, .. } => {
            if field == "id" {
                return runtime_u64(id);
            }
            json_to_runtime(&payload[field])
        }
        TqlExpr::Literal(lit) => lit_to_runtime(lit),
    }
}

fn json_to_runtime(v: &serde_json::Value) -> RuntimeValue {
    match v {
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                RuntimeValue::Int(i)
            } else if let Some(value) = n.as_u64() {
                RuntimeValue::UInt(value)
            } else {
                RuntimeValue::Float(n.as_f64().unwrap_or(0.0))
            }
        }
        serde_json::Value::String(s) => RuntimeValue::Str(s.clone()),
        serde_json::Value::Bool(b) => RuntimeValue::Bool(*b),
        serde_json::Value::Array(_) | serde_json::Value::Object(_) => RuntimeValue::Json(v.clone()),
        serde_json::Value::Null => RuntimeValue::Null,
    }
}

fn lit_to_runtime(lit: &TqlLiteral) -> RuntimeValue {
    match lit {
        TqlLiteral::Int(n) => RuntimeValue::Int(*n),
        TqlLiteral::UInt(n) => RuntimeValue::UInt(*n),
        TqlLiteral::Float(f) => RuntimeValue::Float(*f),
        TqlLiteral::Str(s) => RuntimeValue::Str(s.clone()),
        TqlLiteral::Bool(b) => RuntimeValue::Bool(*b),
        TqlLiteral::Null => RuntimeValue::Null,
    }
}

pub(super) fn runtime_u64(value: u64) -> RuntimeValue {
    i64::try_from(value).map_or(RuntimeValue::UInt(value), RuntimeValue::Int)
}

fn runtime_number(value: &RuntimeValue) -> Option<serde_json::Number> {
    match value {
        RuntimeValue::Int(v) => Some((*v).into()),
        RuntimeValue::UInt(v) => Some((*v).into()),
        RuntimeValue::Float(v) => serde_json::Number::from_f64(*v),
        _ => None,
    }
}

fn edge_json(edge: &EdgeView) -> serde_json::Value {
    let mut value = edge.query_json(edge.source_id.into(), edge.target_id.into());
    if let Some(object) = value.as_object_mut() {
        object.remove("type");
    }
    value
}

/// 容器按完整内容比较，其中所有数字共用精确数值比较。
fn compare_json(left: &serde_json::Value, right: &serde_json::Value) -> std::cmp::Ordering {
    use serde_json::Value;
    let kind = |value: &Value| match value {
        Value::Null => 0,
        Value::Bool(_) => 1,
        Value::Number(_) => 2,
        Value::String(_) => 3,
        Value::Array(_) => 4,
        Value::Object(_) => 5,
    };
    match (left, right) {
        (Value::Null, Value::Null) => std::cmp::Ordering::Equal,
        (Value::Bool(a), Value::Bool(b)) => a.cmp(b),
        (Value::Number(a), Value::Number(b)) => crate::filter::numeric_ordering(a, b),
        (Value::String(a), Value::String(b)) => a.cmp(b),
        (Value::Array(a), Value::Array(b)) => a
            .iter()
            .zip(b)
            .map(|(a, b)| compare_json(a, b))
            .find(|order| !order.is_eq())
            .unwrap_or_else(|| a.len().cmp(&b.len())),
        (Value::Object(a), Value::Object(b)) => a
            .iter()
            .collect::<BTreeMap<_, _>>()
            .into_iter()
            .zip(b.iter().collect::<BTreeMap<_, _>>())
            .map(|((ka, va), (kb, vb))| ka.cmp(kb).then_with(|| compare_json(va, vb)))
            .find(|order| !order.is_eq())
            .unwrap_or_else(|| a.len().cmp(&b.len())),
        _ => kind(left).cmp(&kind(right)),
    }
}

fn integer_runtime(value: i128) -> RuntimeValue {
    if value < 0 {
        i64::try_from(value).map_or(RuntimeValue::Null, RuntimeValue::Int)
    } else {
        u64::try_from(value).map_or(RuntimeValue::Null, runtime_u64)
    }
}

fn eval_binary(left: RuntimeValue, op: TqlBinaryOp, right: RuntimeValue) -> RuntimeValue {
    let integer = |value: &RuntimeValue| match value {
        RuntimeValue::Int(v) => Some(i128::from(*v)),
        RuntimeValue::UInt(v) => Some(i128::from(*v)),
        _ => None,
    };
    if op != TqlBinaryOp::Divide
        && let (Some(left), Some(right)) = (integer(&left), integer(&right))
    {
        let value = match op {
            TqlBinaryOp::Add => left.checked_add(right),
            TqlBinaryOp::Subtract => left.checked_sub(right),
            TqlBinaryOp::Multiply => left.checked_mul(right),
            TqlBinaryOp::Divide => None,
        };
        return value.map_or(RuntimeValue::Null, integer_runtime);
    }
    let Some(left) = runtime_number(&left).and_then(|n| n.as_f64()) else {
        return RuntimeValue::Null;
    };
    let Some(right) = runtime_number(&right).and_then(|n| n.as_f64()) else {
        return RuntimeValue::Null;
    };
    let value = match op {
        TqlBinaryOp::Add => left + right,
        TqlBinaryOp::Subtract => left - right,
        TqlBinaryOp::Multiply => left * right,
        TqlBinaryOp::Divide if right != 0.0 => left / right,
        TqlBinaryOp::Divide => return RuntimeValue::Null,
    };
    if value.is_finite() {
        RuntimeValue::Float(value)
    } else {
        RuntimeValue::Null
    }
}

fn compare_runtime(lhs: &RuntimeValue, op: &TqlCompOp, rhs: &RuntimeValue) -> bool {
    if let (Some(left), Some(right)) = (runtime_number(lhs), runtime_number(rhs)) {
        return cmp_ord(
            &crate::filter::numeric_ordering(&left, &right),
            op,
            &std::cmp::Ordering::Equal,
        );
    }
    match (lhs, rhs) {
        (RuntimeValue::Path(a), RuntimeValue::Path(b)) => match op {
            TqlCompOp::Eq => a == b,
            TqlCompOp::Ne => a != b,
            _ => false,
        },
        (RuntimeValue::Node(a), RuntimeValue::Node(b)) => match op {
            TqlCompOp::Eq => a == b,
            TqlCompOp::Ne => a != b,
            _ => false,
        },
        (RuntimeValue::Edge(a), RuntimeValue::Edge(b)) => {
            let equal = (&a.graph_id, a.source_id, a.target_id, &a.label)
                == (&b.graph_id, b.source_id, b.target_id, &b.label);
            match op {
                TqlCompOp::Eq => equal,
                TqlCompOp::Ne => !equal,
                _ => false,
            }
        }
        (RuntimeValue::Json(a), RuntimeValue::Json(b))
            if std::mem::discriminant(a) == std::mem::discriminant(b) =>
        {
            match op {
                TqlCompOp::Eq => compare_json(a, b).is_eq(),
                TqlCompOp::Ne => !compare_json(a, b).is_eq(),
                _ => false,
            }
        }
        (RuntimeValue::Str(a), RuntimeValue::Str(b)) => cmp_ord(a, op, b),
        (RuntimeValue::Bool(a), RuntimeValue::Bool(b)) => match op {
            TqlCompOp::Eq => a == b,
            TqlCompOp::Ne => a != b,
            _ => false,
        },
        _ => false,
    }
}

fn cmp_ord<T: Ord>(a: &T, op: &TqlCompOp, b: &T) -> bool {
    match op {
        TqlCompOp::Eq => a == b,
        TqlCompOp::Ne => a != b,
        TqlCompOp::Gt => a > b,
        TqlCompOp::Gte => a >= b,
        TqlCompOp::Lt => a < b,
        TqlCompOp::Lte => a <= b,
    }
}

// ═══════════════════════════════════════════════════════════════════════
//  谓词校验与排序
// ═══════════════════════════════════════════════════════════════════════

/// 带 id 感知的 Filter 匹配：将节点的结构 id 注入到 payload 匹配逻辑中
fn matches_filter_with_id<T: VectorType>(
    filter: &Filter,
    node_id: NodeId,
    mt: &MemTable<T>,
    memory: &QueryMemory,
) -> crate::Result<bool> {
    if filter.field_name() == Some("id") {
        return Ok(filter.matches(&serde_json::json!({"id":node_id})));
    }
    match filter {
        Filter::And(filters) | Filter::Or(filters) => {
            let conjunction = matches!(filter, Filter::And(_));
            for child in filters {
                let matched = matches_filter_with_id(child, node_id, mt, memory)?;
                if matched != conjunction {
                    return Ok(matched);
                }
            }
            Ok(conjunction)
        }
        _ => {
            let _decode = memory.temporary(mt.payload_query_peak(node_id)?)?;
            Ok(mt
                .try_get_payload(node_id)?
                .is_some_and(|payload| filter.matches(&payload)))
        }
    }
}

fn extract_order_key<T>(expr: &TqlExpr, row: &HashMap<String, Node<T>>) -> RuntimeValue {
    match expr {
        TqlExpr::Variable(var) => row
            .get(var)
            .or_else(|| row.get("_"))
            .map_or(RuntimeValue::Null, |node| RuntimeValue::Node(node.id)),
        TqlExpr::Parameter(_)
        | TqlExpr::Similarity { .. }
        | TqlExpr::GraphScore { .. }
        | TqlExpr::GraphMetric { .. }
        | TqlExpr::TextScore { .. }
        | TqlExpr::DiversityScore { .. }
        | TqlExpr::ResidualScore { .. }
        | TqlExpr::Topic { .. }
        | TqlExpr::TopicScore { .. }
        | TqlExpr::Depth { .. }
        | TqlExpr::PathStrength { .. }
        | TqlExpr::PathCount { .. }
        | TqlExpr::PathTruncated { .. }
        | TqlExpr::Community { .. }
        | TqlExpr::Path { .. }
        | TqlExpr::PathLength { .. }
        | TqlExpr::PathRank { .. }
        | TqlExpr::PairLeft { .. }
        | TqlExpr::PairRight { .. } => RuntimeValue::Null,
        TqlExpr::Binary { left, op, right } => eval_binary(
            extract_order_key(left, row),
            *op,
            extract_order_key(right, row),
        ),
        TqlExpr::Coalesce(values) => values
            .iter()
            .map(|value| extract_order_key(value, row))
            .find(|value| !matches!(value, RuntimeValue::Null))
            .unwrap_or(RuntimeValue::Null),
        TqlExpr::IsNull { expr, negated } => RuntimeValue::Bool(
            matches!(extract_order_key(expr, row), RuntimeValue::Null) != *negated,
        ),
        TqlExpr::Property { var, field } => {
            if let Some(node) = row.get(var) {
                if field == "id" {
                    return runtime_u64(node.id);
                }
                return json_to_runtime(&node.payload[field]);
            }
            // FIND/SEARCH 场景下节点绑定到 "_"
            if let Some(node) = row.get("_") {
                if field == "id" {
                    return runtime_u64(node.id);
                }
                return json_to_runtime(&node.payload[field]);
            }
            RuntimeValue::Null
        }
        TqlExpr::Literal(lit) => lit_to_runtime(lit),
    }
}

pub(crate) fn compare_for_sort(a: &RuntimeValue, b: &RuntimeValue) -> std::cmp::Ordering {
    if let (Some(left), Some(right)) = (runtime_number(a), runtime_number(b)) {
        return crate::filter::numeric_ordering(&left, &right);
    }
    match (a, b) {
        (RuntimeValue::Bool(a), RuntimeValue::Bool(b)) => a.cmp(b),
        (RuntimeValue::Path(a), RuntimeValue::Path(b)) => a.cmp(b),
        (RuntimeValue::Json(a), RuntimeValue::Json(b)) => compare_json(a, b),
        (RuntimeValue::Node(a), RuntimeValue::Node(b)) => a.cmp(b),
        (RuntimeValue::Edge(a), RuntimeValue::Edge(b)) => (
            &a.graph_id,
            a.source_id,
            a.target_id,
            &a.label,
        )
            .cmp(&(&b.graph_id, b.source_id, b.target_id, &b.label)),
        (RuntimeValue::Str(a), RuntimeValue::Str(b)) => a.cmp(b),
        (RuntimeValue::Null, RuntimeValue::Null) => std::cmp::Ordering::Equal,
        (RuntimeValue::Null, _) => std::cmp::Ordering::Greater, // NULL 排最后
        (_, RuntimeValue::Null) => std::cmp::Ordering::Less,
        _ => runtime_sort_kind(a).cmp(&runtime_sort_kind(b)),
    }
}

fn runtime_sort_kind(value: &RuntimeValue) -> u8 {
    match value {
        RuntimeValue::Int(_) | RuntimeValue::UInt(_) | RuntimeValue::Float(_) => 0,
        RuntimeValue::Str(_) => 1,
        RuntimeValue::Bool(_) => 2,
        RuntimeValue::Json(serde_json::Value::Array(_)) => 3,
        RuntimeValue::Json(_) => 4,
        RuntimeValue::Node(_) => 5,
        RuntimeValue::Edge(_) => 6,
        RuntimeValue::Path(_) => 7,
        RuntimeValue::Null => 8,
    }
}

fn build_node_with_payload<T: VectorType>(
    id: NodeId,
    payload: std::sync::Arc<serde_json::Value>,
    mt: &MemTable<T>,
) -> Option<Node<T>> {
    let vector = mt.get_vector(id)?;
    let edges = mt
        .get_edges(id)
        .map(|edges| edges.to_vec())
        .unwrap_or_default();
    Some(Node {
        id,
        vector: vector.to_vec(),
        payload: (*payload).clone(),
        edges,
    })
}

// ═══════════════════════════════════════════════════════════════════════
//  Phase 2: 聚合 + DISTINCT + 辅助函数
// ═══════════════════════════════════════════════════════════════════════

fn aggregate_numbers(
    func: AggFunc,
    values: impl Iterator<Item = serde_json::Number>,
) -> serde_json::Value {
    let values = values.collect::<Vec<_>>();
    if values.is_empty() {
        return serde_json::Value::Null;
    }
    if func == AggFunc::Min || func == AggFunc::Max {
        let selected = values.into_iter().reduce(|left, right| {
            let order = crate::filter::numeric_ordering(&left, &right);
            if (func == AggFunc::Min && order.is_gt()) || (func == AggFunc::Max && order.is_lt()) {
                right
            } else {
                left
            }
        });
        return selected.map_or(serde_json::Value::Null, serde_json::Value::Number);
    }
    if func == AggFunc::Sum
        && values
            .iter()
            .all(|value| value.as_i64().is_some() || value.as_u64().is_some())
    {
        let sum = values.iter().try_fold(0i128, |sum, value| {
            sum.checked_add(
                value
                    .as_i64()
                    .map(i128::from)
                    .or_else(|| value.as_u64().map(i128::from))?,
            )
        });
        return match sum.map(integer_runtime) {
            Some(RuntimeValue::Int(value)) => serde_json::json!(value),
            Some(RuntimeValue::UInt(value)) => serde_json::json!(value),
            _ => serde_json::Value::Null,
        };
    }
    let mut sum = crate::numeric::ExactSum::default();
    for value in &values {
        sum.push_number(value);
    }
    let result = sum.into_f64(if func == AggFunc::Avg {
        values.len()
    } else {
        1
    });
    serde_json::Number::from_f64(result).map_or(serde_json::Value::Null, serde_json::Value::Number)
}

// ═══════════════════════════════════════════════════════════════════════
//  EXPLAIN 查询计划生成
// ═══════════════════════════════════════════════════════════════════════

/// 生成查询执行计划（不执行查询），返回单行结果
fn collect_cross_modal_origins(
    predicate: &Predicate,
    output: &mut Vec<(String, serde_json::Value)>,
) {
    match predicate {
        Predicate::Compare {
            left: TqlExpr::Property { field, .. },
            op: TqlCompOp::Eq,
            right: TqlExpr::Literal(value),
        }
        | Predicate::Compare {
            left: TqlExpr::Literal(value),
            op: TqlCompOp::Eq,
            right: TqlExpr::Property { field, .. },
        } if field != "id" => output.push((field.clone(), value.to_json())),
        Predicate::And(left, right) => {
            collect_cross_modal_origins(left, output);
            collect_cross_modal_origins(right, output);
        }
        _ => {}
    }
}

fn generate_explain_plan<T: VectorType>(
    query: &TqlQuery,
    mt: &MemTable<T>,
    actual: Option<(usize, f64, Option<PipelineExecutionProfile>)>,
    mut find_plan: Option<NodeAccessPlan>,
    limits: &ExecutionContext,
) -> TqlResult<T> {
    let mut plan = serde_json::Map::new();

    if let Some(scope) = &query.graph_scope {
        plan.insert(
            "graph_scope".into(),
            scope.value().unwrap_or(serde_json::Value::Null),
        );
    }
    if let Some(graph) = &limits.graph {
        plan.insert("graph_revisions".into(), serde_json::json!(graph.revisions));
        plan.insert(
            "selected_graph_stats".into(),
            serde_json::json!(graph.stats),
        );
    }
    if let QueryEntry::Documents { request } = &query.entry {
        plan.insert(
            "document_source".into(),
            request.value().unwrap_or(serde_json::Value::Null),
        );
    }

    // 入口类型
    let (entry_type, entry_detail) = match &query.entry {
        QueryEntry::Pelorus { .. } => ("SEARCH PELORUS".to_owned(), "Poincaré".to_owned()),
        QueryEntry::Candidates { .. } => (
            "CANDIDATES".to_owned(),
            "指定候选精确评分 (Exact candidate search)".to_owned(),
        ),
        QueryEntry::Documents { .. } => (
            "DOCUMENTS".to_owned(),
            "文档分组与来源证据 (Document groups and source evidence)".to_owned(),
        ),
        QueryEntry::Find { filter } => ("FIND".to_string(), format!("{:?}", filter)),
        QueryEntry::Match { pattern } => {
            let detail = format_pattern_detail(pattern);
            ("MATCH".to_string(), detail)
        }
        QueryEntry::OptionalMatch { pattern } => {
            let detail = format_pattern_detail(pattern);
            ("OPTIONAL MATCH".to_string(), detail)
        }
        QueryEntry::Search { top_k, expand, .. } => {
            let detail = if expand.is_some() {
                format!("TOP {} + EXPAND", top_k)
            } else {
                format!("TOP {}", top_k)
            };
            ("SEARCH".to_string(), detail)
        }
        QueryEntry::Text { clause } => (
            format!("TEXT {:?}", clause.kind),
            format!("TOP {}", clause.top_k),
        ),
    };
    plan.insert("entry".into(), serde_json::json!(entry_type));
    plan.insert("detail".into(), serde_json::json!(entry_detail));

    let search_filter = shorthand_search_filter(query);
    let executed = actual.as_ref().and_then(|(_, _, profile)| profile.as_ref());
    let (access_path, estimated_rows, reversed) = match &query.entry {
        QueryEntry::Find { filter } => {
            let planned = executed
                .and_then(|profile| profile.find_plan.as_ref())
                .unwrap_or_else(|| {
                    find_plan
                        .get_or_insert_with(|| plan_filter_with_limit(filter, Some(usize::MAX), mt))
                });
            record_scan_advice(
                limits.query_control.as_ref(),
                &planned.access_path,
                Some(filter),
                false,
                mt,
            );
            (planned.access_path.clone(), planned.estimated_rows, false)
        }
        QueryEntry::Match { pattern } => {
            let planned = scoped_match_plan(query, pattern, mt, false, limits);
            (
                planned.access_path,
                planned.estimated_rows,
                planned.reversed,
            )
        }
        QueryEntry::OptionalMatch { pattern } => {
            let planned = scoped_match_plan(query, pattern, mt, true, limits);
            (planned.access_path, planned.estimated_rows, false)
        }
        QueryEntry::Search { .. } => search_filter.map_or_else(
            || (AccessPath::FullNodeScan, mt.node_count(), false),
            |filter| {
                let planned = plan_filter_with_limit(filter, Some(usize::MAX), mt);
                (planned.access_path, planned.estimated_rows, false)
            },
        ),
        QueryEntry::Candidates { request } => {
            let estimate = super::tql_candidates::estimate(request);
            (
                AccessPath::Candidates {
                    grouped: estimate.grouped,
                },
                estimate.rows,
                false,
            )
        }
        QueryEntry::Text { .. } | QueryEntry::Documents { .. } | QueryEntry::Pelorus { .. } => {
            (AccessPath::FullNodeScan, mt.node_count(), false)
        }
    };
    plan.insert(
        "access_path".into(),
        serde_json::to_value(&access_path).unwrap_or(serde_json::Value::Null),
    );
    let strategy = match &access_path {
        AccessPath::Candidates { grouped } => format!("exact_candidate_search (grouped={grouped})"),
        AccessPath::NamedGraphMembers { graph_ids } => {
            format!("named_graph_members ({})", graph_ids.join(", "))
        }
        AccessPath::PrimaryKey { .. } => "id_shortcut O(1)".to_owned(),
        AccessPath::PropertyIndex { field } => format!("property_index ({field})"),
        AccessPath::OrderedPropertyIndex { field, descending } => {
            format!("ordered_property_index ({field}, descending={descending})")
        }
        AccessPath::CompositePropertyIndex { fields } => {
            format!("composite_property_index ({})", fields.join(", "))
        }
        AccessPath::BitmapPropertyIndex { fields } => {
            format!("bitmap_property_index ({})", fields.join(", "))
        }
        AccessPath::NgramPropertyIndex { field } => {
            format!("ngram_property_index ({field})")
        }
        AccessPath::PropertyIndexIntersection { fields } => {
            format!("property_index_intersection ({})", fields.join(", "))
        }
        AccessPath::EdgeLabelIndex { labels } => {
            format!("label_index pushdown (labels: [{}])", labels.join(", "))
        }
        AccessPath::EmptyResult => "empty_result".to_owned(),
        AccessPath::ColdPayloadScan => "cold_payload_scan".to_owned(),
        AccessPath::FullNodeScan => "full_scan".to_owned(),
    };
    plan.insert("candidate_strategy".into(), serde_json::json!(strategy));
    plan.insert("estimated_rows".into(), serde_json::json!(estimated_rows));
    plan.insert("reversed".into(), serde_json::json!(reversed));
    if !query.pipeline.is_empty()
        || matches!(
            query.entry,
            QueryEntry::Documents { .. }
                | QueryEntry::Pelorus { .. }
                | QueryEntry::Candidates { .. }
        )
    {
        let planned;
        let cascades = if let Some(profile) = executed {
            &profile.plan
        } else {
            planned = crate::query::cascades::optimize_pipeline_scoped(
                query,
                mt,
                crate::query::cascades::OptimizerBudget::default(),
                false,
                limits.graph.as_ref().map(|graph| &graph.stats),
                find_plan.as_ref(),
            );
            &planned
        };
        plan.insert("optimizer".into(), serde_json::json!("cascades_memo"));
        plan.insert(
            "optimizer_status".into(),
            serde_json::to_value(cascades.status).unwrap_or(serde_json::Value::Null),
        );
        plan.insert(
            "memo_groups".into(),
            serde_json::json!(cascades.groups.len()),
        );
        plan.insert(
            "explored_expressions".into(),
            serde_json::json!(cascades.explored_expressions),
        );
        plan.insert(
            "pruned_expressions".into(),
            serde_json::json!(cascades.pruned_expressions),
        );
        plan.insert(
            "total_estimated_cost".into(),
            serde_json::json!(cascades.total_estimated_cost),
        );
        plan.insert(
            "pipeline_stages".into(),
            serde_json::to_value(&cascades.stages).unwrap_or(serde_json::Value::Null),
        );
        let mut origins = Vec::new();
        for stage in &query.pipeline {
            if let PipelineStage::Filter(predicate) = stage {
                collect_cross_modal_origins(predicate, &mut origins);
            }
        }
        origins.sort_by(|left, right| {
            left.0
                .cmp(&right.0)
                .then_with(|| left.1.to_string().cmp(&right.1.to_string()))
        });
        origins.dedup();
        let cross_modal = origins
            .into_iter()
            .filter_map(|(field, value)| {
                mt.cross_modal_stats(&field, &value).map(
                    |stats| serde_json::json!({"field": field, "value": value, "stats": stats}),
                )
            })
            .collect::<Vec<_>>();
        plan.insert("cross_modal_stats".into(), serde_json::json!(cross_modal));
        plan.insert(
            "optimizer_rules".into(),
            serde_json::to_value(&cascades.rules).unwrap_or(serde_json::Value::Null),
        );
        plan.insert(
            "exact_rerank_after".into(),
            serde_json::json!(cascades.exact_rerank_after),
        );
    }
    if let QueryEntry::Search { vector, top_k, .. } = &query.entry {
        let estimated_candidates = if search_filter.is_some() {
            estimated_rows
        } else {
            top_k.saturating_mul(8).max(64).min(mt.node_count())
        };
        plan.insert(
            "filter_before_top_k".into(),
            serde_json::json!(search_filter.is_some()),
        );
        let estimated_temp_bytes =
            estimated_candidates.saturating_mul(std::mem::size_of::<(NodeId, f32)>());
        let estimated_vector_page_reads = estimated_candidates
            .saturating_mul(vector.len())
            .saturating_mul(std::mem::size_of::<T>())
            .div_ceil(4096);
        plan.insert(
            "vector_access_path".into(),
            serde_json::json!(if search_filter.is_none() && mt.quiver().is_some() {
                "ann_post_filter"
            } else {
                "exact_fallback"
            }),
        );
        plan.insert(
            "estimated_candidates".into(),
            serde_json::json!(estimated_candidates),
        );
        plan.insert(
            "estimated_temp_bytes".into(),
            serde_json::json!(estimated_temp_bytes),
        );
        plan.insert(
            "estimated_vector_page_reads".into(),
            serde_json::json!(estimated_vector_page_reads),
        );
        plan.insert(
            "estimated_payload_page_reads".into(),
            serde_json::json!(estimated_candidates),
        );
        plan.insert("estimated_graph_page_reads".into(), serde_json::json!(0));
        plan.insert("temporary_spill".into(), serde_json::json!(false));
    }

    // WHERE 谓词
    if let Some(pred) = &query.predicate {
        plan.insert("predicate".into(), serde_json::json!(format!("{:?}", pred)));
    } else {
        plan.insert("predicate".into(), serde_json::json!("none"));
    }

    // RETURN 信息
    let return_info = match &query.returns {
        ReturnClause::All => "ALL (*)".to_string(),
        ReturnClause::Variables(vars) => format!("variables: [{}]", vars.join(", ")),
        ReturnClause::Expressions(exprs) => {
            let descs: Vec<String> = exprs.iter().map(format_return_expr).collect();
            format!("expressions: [{}]", descs.join(", "))
        }
    };
    plan.insert("return".into(), serde_json::json!(return_info));

    // 优化提示
    let mut optimizations = Vec::new();
    if matches!(access_path, AccessPath::PrimaryKey { .. }) {
        optimizations.push("ID O(1) shortcut");
    }
    if matches!(access_path, AccessPath::EdgeLabelIndex { .. }) {
        optimizations.push("label index pushdown");
    }
    if matches!(
        access_path,
        AccessPath::PropertyIndex { .. }
            | AccessPath::OrderedPropertyIndex { .. }
            | AccessPath::NgramPropertyIndex { .. }
            | AccessPath::PropertyIndexIntersection { .. }
    ) {
        optimizations.push("property index candidates");
    }
    if reversed {
        optimizations.push("MATCH start reversal");
    }
    if let ReturnClause::Expressions(exprs) = &query.returns {
        let prunable = get_prunable_vars(exprs);
        if !prunable.is_empty() {
            optimizations.push("projection pruning");
        }
        if exprs.iter().any(|e| e.distinct) {
            optimizations.push("DISTINCT dedup");
        }
        if exprs.iter().any(|e| is_aggregate(&e.kind)) {
            optimizations.push("aggregation");
        }
    }
    let ordered_find = matches!(&query.entry, QueryEntry::Find { .. })
        && matches!((&access_path, find_ordered_field(query)),
            (AccessPath::OrderedPropertyIndex { field, descending }, Some((order_field, order_descending)))
                if field == order_field && *descending == order_descending);
    if query.limit.is_some()
        && query.pipeline.is_empty()
        && !requires_full_input(query, ordered_find)
    {
        optimizations.push("LIMIT early termination");
    }
    if query.rank.is_some() {
        optimizations.push("GraphFirst exact anchor ranking");
    }
    plan.insert("optimizations".into(), serde_json::json!(optimizations));

    // 统计信息
    plan.insert("total_nodes".into(), serde_json::json!(mt.node_count()));
    if let Some(lim) = query.limit {
        plan.insert("limit".into(), serde_json::json!(lim));
    }
    if let Some(off) = query.offset {
        plan.insert("offset".into(), serde_json::json!(off));
    }
    if !query.order_by.is_empty() {
        plan.insert(
            "order_by_count".into(),
            serde_json::json!(query.order_by.len()),
        );
    }

    plan.insert(
        "property_index_stats".into(),
        serde_json::to_value(mt.property_index_stats()).unwrap_or(serde_json::Value::Null),
    );
    if matches!(
        query.entry,
        QueryEntry::Match { .. } | QueryEntry::OptionalMatch { .. }
    ) {
        plan.insert(
            "graph_stats".into(),
            serde_json::to_value(mt.graph_stats()).unwrap_or(serde_json::Value::Null),
        );
        plan.insert(
            "traversal_budget".into(),
            serde_json::json!({
                "max_visited_nodes": MAX_BUDGET,
                "max_examined_edges": MAX_BUDGET,
                "max_frontier_size": MAX_BUDGET,
                "exhaustion_policy": "error",
            }),
        );
    }
    if let Some((actual_rows, elapsed_ms, pipeline_profile)) = actual {
        plan.insert("analyze".into(), serde_json::json!(true));
        plan.insert("actual_rows".into(), serde_json::json!(actual_rows));
        plan.insert("elapsed_ms".into(), serde_json::json!(elapsed_ms));
        if let Some(profile) = pipeline_profile {
            plan.insert(
                "planning_profile".into(),
                serde_json::to_value(&profile.plan.planning_profile)
                    .unwrap_or(serde_json::Value::Null),
            );
            plan.insert(
                "estimated_memo_bytes".into(),
                serde_json::json!(profile.plan.estimated_memo_bytes),
            );
            let mut stages = profile
                .metrics
                .iter()
                .enumerate()
                .map(|(index, metrics)| {
                    let planned = profile.plan.stages.get(index);
                    let estimated_rows = planned.map_or(0, |stage| stage.estimated_rows);
                    let error_ratio = if estimated_rows == 0 {
                        None
                    } else {
                        Some(metrics.output_rows as f64 / estimated_rows as f64)
                    };
                    serde_json::json!({
                        "operator": metrics.operator,
                        "input_rows": metrics.input_rows,
                        "actual_rows": metrics.output_rows,
                        "estimated_rows": estimated_rows,
                        "estimate_error_ratio": error_ratio,
                        "elapsed_ns": metrics.elapsed_ns,
                        "node_set_bytes": metrics.node_set_bytes,
                        "vector_read_bytes": metrics.vector_read_bytes,
                        "payload_lookups": metrics.payload_lookups,
                        "payload_parsed_bytes": metrics.payload_parsed_bytes,
                        "visited_nodes": metrics.visited_nodes,
                        "examined_edges": metrics.examined_edges,
                        "estimate_source": planned.map(|stage| stage.estimate_source),
                        "estimate_confidence": planned.map(|stage| stage.estimate_confidence),
                    })
                })
                .collect::<Vec<_>>();
            stages.extend(profile.return_actuals);
            plan.insert("pipeline_stage_actuals".into(), serde_json::json!(stages));
        }
    } else {
        plan.insert("analyze".into(), serde_json::json!(false));
    }

    // 封装为单行结果
    let plan_node = Node {
        id: 0,
        vector: Vec::new(),
        payload: serde_json::Value::Object(plan),
        edges: Vec::new(),
    };
    let mut row = HashMap::new();
    row.insert("plan".to_string(), plan_node);
    vec![row]
}

/// 格式化 Pattern 详情
fn format_pattern_detail(pattern: &TqlPattern) -> String {
    let mut parts = Vec::new();
    for (i, node) in pattern.nodes.iter().enumerate() {
        let var = node.var.as_deref().unwrap_or("_");
        let filter = if node.filter.is_some() {
            " {filter}"
        } else {
            ""
        };
        parts.push(format!("({}{})", var, filter));

        if i < pattern.edges.len() {
            let edge = &pattern.edges[i];
            let labels = if edge.labels.is_empty() {
                String::new()
            } else {
                format!(":{}", edge.labels.join("|"))
            };
            let hops = if let Some(hop) = &edge.hop_range {
                format!("*{}..{}", hop.min, hop.max)
            } else {
                String::new()
            };
            let var = edge.var.as_deref().unwrap_or("");
            let (left, right) = match edge.direction {
                EdgeDirection::Forward => ("-", "->"),
                EdgeDirection::Backward => ("<-", "-"),
                EdgeDirection::Both => ("-", "-"),
            };
            parts.push(format!("{left}[{var}{labels}{hops}]{right}"));
        }
    }
    parts.join("")
}

/// 格式化 ReturnExpr 为可读字符串
fn format_return_expr(expr: &ReturnExpr) -> String {
    let mut s = String::new();
    if expr.distinct {
        s.push_str("DISTINCT ");
    }
    s.push_str(&format_return_expr_kind(&expr.kind));
    if let Some(alias) = &expr.alias {
        s.push_str(&format!(" AS {}", alias));
    }
    s
}

fn format_tql_expr(expr: &TqlExpr) -> String {
    match expr {
        TqlExpr::Variable(var) => var.clone(),
        TqlExpr::Property { var, field } => format!("{var}.{field}"),
        TqlExpr::Similarity { var } => format!("similarity({var})"),
        TqlExpr::GraphScore { var } => format!("graph_score({var})"),
        TqlExpr::GraphMetric { var, metric } => format!("{metric}({var})"),
        TqlExpr::TextScore { var } => format!("text_score({var})"),
        TqlExpr::DiversityScore { var } => format!("diversity_score({var})"),
        TqlExpr::ResidualScore { var } => format!("residual_score({var})"),
        TqlExpr::Topic { var } => format!("topic({var})"),
        TqlExpr::TopicScore { var } => format!("topic_score({var})"),
        TqlExpr::Depth { var } => format!("depth({var})"),
        TqlExpr::PathStrength { var } => format!("path_strength({var})"),
        TqlExpr::PathCount { var } => format!("path_count({var})"),
        TqlExpr::PathTruncated { var } => format!("path_truncated({var})"),
        TqlExpr::Community { var } => format!("community({var})"),
        TqlExpr::Path { var } => format!("path({var})"),
        TqlExpr::PathLength { var } => format!("path_length({var})"),
        TqlExpr::PathRank { var } => format!("path_rank({var})"),
        TqlExpr::PairLeft { var } => format!("pair_left({var})"),
        TqlExpr::PairRight { var } => format!("pair_right({var})"),
        TqlExpr::Parameter(name) => format!("${name}"),
        TqlExpr::Binary { left, op, right } => format!(
            "({} {:?} {})",
            format_tql_expr(left),
            op,
            format_tql_expr(right)
        ),
        TqlExpr::Coalesce(values) => format!(
            "coalesce({})",
            values
                .iter()
                .map(format_tql_expr)
                .collect::<Vec<_>>()
                .join(", ")
        ),
        TqlExpr::IsNull { expr, negated } => format!(
            "{} IS {}NULL",
            format_tql_expr(expr),
            if *negated { "NOT " } else { "" }
        ),
        TqlExpr::Literal(value) => value.to_json().to_string(),
    }
}

pub(crate) fn return_column_name(item: &ReturnExpr) -> String {
    item.alias
        .clone()
        .unwrap_or_else(|| format_return_expr_kind(&item.kind))
}

/// 从投影和作用域取得结果列，即使查询没有命中也可用于输出表头。
pub fn result_columns(query: &TqlQuery) -> Vec<String> {
    if query.explain {
        return vec!["plan".into()];
    }
    match &query.returns {
        ReturnClause::Variables(names) => return names.clone(),
        ReturnClause::Expressions(items) => return items.iter().map(return_column_name).collect(),
        ReturnClause::All => {}
    }
    let mut columns = BTreeSet::new();
    if let QueryEntry::Match { pattern } | QueryEntry::OptionalMatch { pattern } = &query.entry {
        if !query.pipeline.is_empty() {
            columns.insert("_".into());
        }
        columns.extend(pattern.nodes.iter().filter_map(|node| node.var.clone()));
        columns.extend(pattern.edges.iter().filter_map(|edge| edge.var.clone()));
    } else {
        columns.insert("_".into());
        if matches!(query.entry, QueryEntry::Documents { .. }) {
            columns.insert("document".into());
        }
        if let QueryEntry::Candidates { request } = &query.entry {
            columns = super::tql_candidates::columns(request).collect();
        }
    }
    for stage in &query.pipeline {
        if let PipelineStage::With(with) = stage {
            columns = with.items.iter().map(|item| item.alias.clone()).collect();
        } else if let Some(name) = stage.node_output() {
            columns.insert(name.to_owned());
        }
    }
    columns.into_iter().collect()
}

pub(crate) fn validate_return_columns(returns: &ReturnClause) -> Result<(), TriviumError> {
    validate_return_columns_at(returns).map_err(|(_, error)| error)
}

pub(crate) fn validate_return_columns_at(
    returns: &ReturnClause,
) -> Result<(), (usize, TriviumError)> {
    let names = match returns {
        ReturnClause::All => return Ok(()),
        ReturnClause::Variables(vars) => vars.clone(),
        ReturnClause::Expressions(items) => items.iter().map(return_column_name).collect(),
    };
    let mut seen = HashSet::new();
    for (index, name) in names.into_iter().enumerate() {
        if !seen.insert(name.clone()) {
            return Err((
                index,
                TriviumError::QueryExecution(format!(
                    "返回列名重复：{name}；请使用不同的 AS 别名 (Duplicate return column {name}; use distinct AS aliases)"
                )),
            ));
        }
    }
    Ok(())
}

fn format_return_expr_kind(kind: &ReturnExprKind) -> String {
    match kind {
        ReturnExprKind::Var(v) => v.clone(),
        ReturnExprKind::Property(v, f) => format!("{}.{}", v, f),
        ReturnExprKind::Scalar(expr) => format_tql_expr(expr),
        ReturnExprKind::Aggregate(func, inner) => {
            format!("{:?}({})", func, format_return_expr_kind(inner))
        }
    }
}

// ═══════════════════════════════════════════════════════════════════════
//  投影裁剪
// ═══════════════════════════════════════════════════════════════════════

/// 找出"仅通过属性访问引用"的变量（可安全裁剪 vector + edges）
///
/// 规则：
/// - 如果一个变量出现在 Var(v) 中 → 完整引用，不可裁剪
/// - 如果一个变量只出现在 Property(v, field) 中 → 仅属性引用，可裁剪
/// - 聚合内部递归检查
fn get_prunable_vars(exprs: &[ReturnExpr]) -> Vec<String> {
    let mut full_vars: HashSet<String> = HashSet::new(); // 完整引用
    let mut prop_vars: HashSet<String> = HashSet::new(); // 属性引用

    for expr in exprs {
        classify_vars(&expr.kind, &mut full_vars, &mut prop_vars);
    }

    // 可裁剪 = 仅属性引用，未被完整引用
    prop_vars.difference(&full_vars).cloned().collect()
}

fn classify_vars(
    kind: &ReturnExprKind,
    full_vars: &mut HashSet<String>,
    prop_vars: &mut HashSet<String>,
) {
    match kind {
        ReturnExprKind::Var(v) => {
            full_vars.insert(v.clone());
        }
        ReturnExprKind::Property(v, _) => {
            prop_vars.insert(v.clone());
        }
        ReturnExprKind::Scalar(expr) => {
            let mut vars = Vec::new();
            super::tql_parser::collect_expr_vars(expr, &mut vars, false);
            full_vars.extend(vars);
        }
        ReturnExprKind::Aggregate(_, inner) => {
            classify_vars(inner, full_vars, prop_vars);
        }
    }
}

// ═══════════════════════════════════════════════════════════════════════
//  DML 写操作执行器
// ═══════════════════════════════════════════════════════════════════════

/// 执行 TQL 写操作，生成 MutationOp 指令列表
///
/// 返回的指令由 Database 层逐条应用（含 WAL）。
/// 对于 CREATE 操作，InsertNode 指令中的 var 字段用于后续 LinkEdge 的变量解析。
pub fn execute_tql_mutation<T: VectorType>(
    mutation: &TqlMutation,
    mt: &MemTable<T>,
) -> Result<Vec<MutationOp<T>>, TriviumError> {
    execute_tql_mutation_with_limits(mutation, mt, TqlLimits::default())
}

pub fn execute_tql_mutation_with_limits<T: VectorType>(
    mutation: &TqlMutation,
    mt: &MemTable<T>,
    limits: TqlLimits,
) -> Result<Vec<MutationOp<T>>, TriviumError> {
    execute_tql_mutation_with_source(mutation, mt, limits, None, None)
}

pub(crate) fn execute_tql_mutation_with_source<T: VectorType>(
    mutation: &TqlMutation,
    mt: &MemTable<T>,
    limits: TqlLimits,
    max_operations: Option<usize>,
    source: Option<Arc<TqlSource>>,
) -> Result<Vec<MutationOp<T>>, TriviumError> {
    let mut context = ExecutionContext {
        graph: None,
        limits: limits.with_request(),
        source,
        focus: None,
    };
    context.row_overflow = crate::database::RowOverflowPolicy::Throw;
    // 会话的匹配工作集和写指令分别计数，语法项数不参与任一预算。
    context.max_query_rows = Some(max_operations.map_or(0, |limit| {
        context
            .max_query_rows
            .filter(|&rows| rows > 0)
            .map_or(limit, |rows| rows.min(limit))
    }));
    let result = execute_tql_mutation_planned(mutation, mt, &context, max_operations);
    result.map_err(|error| context.error(error, QueryErrorStage::Plan, SourceSelector::Action))
}

/// 每条实际写指令在分配前计费；匹配行数仍由查询预算独立限制。
fn admit_write_operation(limit: Option<usize>, used: usize) -> Result<(), TriviumError> {
    if let Some(limit) = limit
        && used >= limit
    {
        return Err(TriviumError::ResourceBudgetExceeded {
            resource: "console_operations",
            requested: 1,
            used,
            limit,
        });
    }
    Ok(())
}

fn execute_tql_mutation_planned<T: VectorType>(
    mutation: &TqlMutation,
    mt: &MemTable<T>,
    limits: &ExecutionContext,
    max_operations: Option<usize>,
) -> Result<Vec<MutationOp<T>>, TriviumError> {
    let memory = QueryMemory::new(limits.memory_limit, mt);
    limits.check_cancelled()?;
    match &mutation.action {
        MutationAction::Create(create) => execute_create(
            create,
            &mutation.source,
            mt,
            limits,
            &memory,
            max_operations,
        ),
        MutationAction::Set(assignments) => execute_set(
            assignments,
            &mutation.source,
            mt,
            limits,
            &memory,
            max_operations,
        ),
        MutationAction::SetVector { var, vector } => execute_set_vector(
            var,
            vector,
            &mutation.source,
            mt,
            limits,
            &memory,
            max_operations,
        ),
        MutationAction::Delete { vars, detach } => execute_delete(
            vars,
            *detach,
            &mutation.source,
            mt,
            limits,
            &memory,
            max_operations,
        ),
    }
}

/// CREATE 指令生成
fn execute_create<T: VectorType>(
    create: &CreateAction,
    source: &Option<MutationSource>,
    mt: &MemTable<T>,
    limits: &ExecutionContext,
    memory: &QueryMemory,
    max_operations: Option<usize>,
) -> Result<Vec<MutationOp<T>>, TriviumError> {
    if let Some(source) = source {
        for node in &create.nodes {
            if let Some(var) = &node.var
                && source
                    .pattern
                    .edges
                    .iter()
                    .any(|edge| edge.var.as_ref() == Some(var))
            {
                return Err(limits.error(TriviumError::QueryExecution(format!(
                    "CREATE 的节点名称 {var} 已绑定为边 (CREATE node name {var} is bound to an edge)"
                )), QueryErrorStage::Plan, SourceSelector::Action));
            }
            if node
                .payload
                .as_object()
                .is_some_and(|fields| !fields.is_empty())
                && let Some(var) = &node.var
                && source
                    .pattern
                    .nodes
                    .iter()
                    .any(|bound| bound.var.as_ref() == Some(var))
            {
                return Err(TriviumError::QueryExecution(format!(
                    "请使用 SET 修改已绑定节点 {var} (Use SET to modify bound node {var})"
                )));
            }
        }
    }
    let matches = if let Some(source) = source {
        let query = build_match_query(&source.pattern, source.predicate.as_ref());
        execute_tql_context(&query, mt, limits.for_entry())?
    } else {
        vec![HashMap::new()]
    };
    retain_mutation_rows(&matches, mt, memory)?;
    let mut ops = Vec::new();
    for (row_index, matched) in matches.iter().enumerate() {
        // 每条匹配拥有独立的新建变量作用域，边端点始终引用该行的新节点。
        let mut created = HashMap::new();
        for (node_index, node) in create.nodes.iter().enumerate() {
            if node
                .var
                .as_ref()
                .is_some_and(|var| matched.contains_key(var))
            {
                continue;
            }
            admit_write_operation(max_operations, ops.len())?;
            let scoped = format!("__create_{row_index}_{node_index}");
            if let Some(var) = &node.var {
                created.insert(var.clone(), scoped.clone());
            }
            memory.retain(
                crate::storage::payload_store::query_clone_peak(&node.payload)
                    .saturating_add(mt.dim().saturating_mul(std::mem::size_of::<T>()))
                    .saturating_add(512),
            )?;
            ops.push(MutationOp::InsertNode {
                var: scoped,
                vector: vec![T::default(); mt.dim()],
                payload: node.payload.clone(),
            });
        }
        for edge in &create.edges {
            admit_write_operation(max_operations, ops.len())?;
            let endpoint = |var: &str| -> Result<NodeId, TriviumError> {
                if let Some(node) = matched.get(var) {
                    Ok(node.id)
                } else if created.contains_key(var) {
                    Ok(0)
                } else {
                    Err(TriviumError::QueryExecution(format!(
                        "CREATE 引用了未定义变量 {var} (CREATE references undefined variable {var})"
                    )))
                }
            };
            let src_id = endpoint(&edge.src_var)?;
            let dst_id = endpoint(&edge.dst_var)?;
            let src_var = created.get(&edge.src_var).unwrap_or(&edge.src_var);
            let dst_var = created.get(&edge.dst_var).unwrap_or(&edge.dst_var);
            memory.retain(
                std::mem::size_of::<MutationOp<T>>()
                    .saturating_mul(3)
                    .saturating_add(edge.label.len())
                    .saturating_add(src_var.len())
                    .saturating_add(dst_var.len()),
            )?;
            ops.push(MutationOp::LinkEdge {
                src_id,
                dst_id,
                src_var: src_var.clone(),
                dst_var: dst_var.clone(),
                label: edge.label.clone(),
                weight: edge.weight,
            });
        }
    }

    Ok(ops)
}

fn execute_set_vector<T: VectorType>(
    var: &str,
    vector: &[serde_json::Number],
    source: &Option<MutationSource>,
    mt: &MemTable<T>,
    limits: &ExecutionContext,
    memory: &QueryMemory,
    max_operations: Option<usize>,
) -> Result<Vec<MutationOp<T>>, TriviumError> {
    if vector.len() != mt.dim() {
        return Err(TriviumError::DimensionMismatch {
            expected: mt.dim(),
            got: vector.len(),
        });
    }
    let source = source.as_ref().ok_or_else(|| {
        TriviumError::QueryParse("SET VECTOR requires a preceding MATCH clause".into())
    })?;
    validate_mutation_variable(var, source, limits, SourceSelector::Action)?;
    let query = build_match_query(&source.pattern, source.predicate.as_ref());
    let results = execute_tql_context(&query, mt, limits.for_entry())?;
    retain_mutation_rows(&results, mt, memory)?;
    let converted = vector
        .iter()
        .map(T::from_json_number)
        .collect::<Result<Vec<_>, _>>()?;
    let mut ids = BTreeSet::new();
    for id in results
        .iter()
        .filter_map(|row| row.get(var).map(|node| node.id))
    {
        if !ids.contains(&id) {
            admit_write_operation(max_operations, ids.len())?;
            ids.insert(id);
        }
    }
    memory.retain(
        ids.len()
            .saturating_mul(std::mem::size_of_val(converted.as_slice())),
    )?;
    Ok(ids
        .into_iter()
        .map(|id| MutationOp::UpdateVector {
            id,
            vector: converted.clone(),
        })
        .collect())
}

/// 名称校验独立于匹配结果，空库与空匹配集同样拒绝未绑定的写入目标。
fn validate_mutation_variable(
    variable: &str,
    source: &MutationSource,
    limits: &ExecutionContext,
    selector: SourceSelector,
) -> Result<(), TriviumError> {
    if source
        .pattern
        .nodes
        .iter()
        .any(|node| node.var.as_deref() == Some(variable))
    {
        return Ok(());
    }
    Err(limits.error(TriviumError::QueryExecution(format!(
        "写入目标 {variable} 必须是已绑定的节点变量 (Mutation target {variable} must be a bound node variable)"
    )), QueryErrorStage::Plan, selector))
}

/// SET 指令生成
fn execute_set<T: VectorType>(
    assignments: &[SetAssignment],
    source: &Option<MutationSource>,
    mt: &MemTable<T>,
    limits: &ExecutionContext,
    memory: &QueryMemory,
    max_operations: Option<usize>,
) -> Result<Vec<MutationOp<T>>, TriviumError> {
    let source = source
        .as_ref()
        .ok_or_else(|| TriviumError::QueryParse("SET requires a preceding MATCH clause".into()))?;
    for (index, assignment) in assignments.iter().enumerate() {
        validate_mutation_variable(
            &assignment.var,
            source,
            limits,
            SourceSelector::Assignment(index),
        )?;
        if assignment.field == "id" {
            return Err(limits.error(
                TriviumError::InvalidInput(
                    "节点标识是只读属性 (Node identity is read-only)".into(),
                ),
                QueryErrorStage::Plan,
                SourceSelector::Assignment(index),
            ));
        }
    }

    // DML 匹配集不能因查询行上限发生静默的部分写入。
    let query = build_match_query(&source.pattern, source.predicate.as_ref());
    let results = execute_tql_context(&query, mt, limits.for_entry())?;
    retain_mutation_rows(&results, mt, memory)?;

    // 同一节点的多字段及重复字段赋值按文本顺序合并，只生成一次替换。
    let mut payloads = BTreeMap::new();
    for (index, assign) in assignments.iter().enumerate() {
        for row in &results {
            (|| {
                let node = row.get(&assign.var).ok_or_else(|| {
                    TriviumError::QueryExecution(format!(
                        "SET 引用了未绑定变量 {} (SET references unbound variable {})",
                        assign.var, assign.var
                    ))
                })?;
                let used = payloads.len();
                let payload = match payloads.entry(node.id) {
                    std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
                    std::collections::btree_map::Entry::Vacant(entry) => {
                        admit_write_operation(max_operations, used)?;
                        entry.insert(node.payload.clone())
                    }
                };
                memory.retain(
                    crate::storage::payload_store::query_clone_peak(&assign.value)
                        .saturating_add(assign.field.len())
                        .saturating_add(256),
                )?;
                let object = payload.as_object_mut().ok_or_else(|| {
                    TriviumError::InvalidInput(
                        "SET 字段要求对象 Payload (SET fields requires an object Payload)".into(),
                    )
                })?;
                object.insert(assign.field.clone(), assign.value.clone());
                Ok(())
            })()
            .map_err(|error| {
                limits.error(
                    error,
                    QueryErrorStage::Plan,
                    SourceSelector::Assignment(index),
                )
            })?;
        }
    }
    let ops = payloads
        .into_iter()
        .map(|(id, payload)| MutationOp::UpdatePayload { id, payload })
        .collect();

    Ok(ops)
}

/// DELETE / DETACH DELETE 指令生成
fn execute_delete<T: VectorType>(
    vars: &[String],
    detach: bool,
    source: &Option<MutationSource>,
    mt: &MemTable<T>,
    limits: &ExecutionContext,
    memory: &QueryMemory,
    max_operations: Option<usize>,
) -> Result<Vec<MutationOp<T>>, TriviumError> {
    let source = source.as_ref().ok_or_else(|| {
        TriviumError::QueryParse("DELETE requires a preceding MATCH clause".into())
    })?;
    for variable in vars {
        validate_mutation_variable(variable, source, limits, SourceSelector::Action)?;
    }

    let query = build_match_query(&source.pattern, source.predicate.as_ref());
    let results = execute_tql_context(&query, mt, limits.for_entry())?;
    retain_mutation_rows(&results, mt, memory)?;

    let mut ops = Vec::new();
    let mut deleted: HashSet<NodeId> = HashSet::new();

    for row in &results {
        for var in vars {
            if let Some(node) = row.get(var)
                && !deleted.contains(&node.id)
            {
                admit_write_operation(max_operations, ops.len())?;
                deleted.insert(node.id);
                ops.push(MutationOp::DeleteNode {
                    id: node.id,
                    detach,
                });
            }
        }
    }

    Ok(ops)
}

/// 从 MutationSource 构建一个用于内部执行的 TqlQuery（RETURN *）
fn build_match_query(pattern: &TqlPattern, predicate: Option<&Predicate>) -> TqlQuery {
    TqlQuery {
        graph_scope: None,
        explain: false,
        analyze: false,
        entry: QueryEntry::Match {
            pattern: pattern.clone(),
        },
        pipeline: Vec::new(),
        predicate: predicate.cloned(),
        rank: None,
        returns: ReturnClause::All,
        order_by: Vec::new(),
        limit: None,
        offset: None,
    }
}

fn retain_mutation_rows<T: VectorType>(
    rows: &TqlResult<T>,
    mt: &MemTable<T>,
    memory: &QueryMemory,
) -> Result<(), TriviumError> {
    let bytes = rows
        .iter()
        .flat_map(|row| row.values())
        .try_fold(0usize, |sum, node| {
            sum.checked_add(
                memory::node_bytes(node.id, mt)?
                    .checked_mul(3)
                    .ok_or_else(memory::overflow)?,
            )
            .ok_or_else(memory::overflow)
        })?;
    memory.retain(bytes)
}
