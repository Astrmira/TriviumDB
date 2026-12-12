//! TQL (Trivium Query Language) 统一抽象语法树
//!
//! 合并 Cypher 图模式匹配和 MongoDB 文档过滤为统一 AST。
//! 支持查询入口：MATCH / OPTIONAL MATCH / FIND / SEARCH
//! 支持聚合函数：COUNT / SUM / AVG / MIN / MAX / COLLECT
//! 支持 DISTINCT 去重、AS 别名、EXPLAIN 查询计划

use crate::filter::Filter;

/// TQL 顶层查询 AST
#[derive(Debug, Clone)]
pub struct TqlQuery {
    /// 显式图作用域只约束图匹配与图算子，节点事实继续按全库身份读取。
    pub graph_scope: Option<Box<TqlJson>>,
    /// EXPLAIN 模式：输出查询计划而不执行
    pub explain: bool,
    /// EXPLAIN ANALYZE：执行查询并返回计划与实际观测。
    pub analyze: bool,
    /// 查询入口
    pub entry: QueryEntry,
    /// `WITH` 链形成的管线阶段。空数组表示旧单阶段查询。
    pub pipeline: Vec<PipelineStage>,
    /// WHERE 过滤（统一谓词）
    pub predicate: Option<Predicate>,
    /// MATCH 产生 anchor 后，在指定变量集合内执行精确向量排序。
    pub rank: Option<RankClause>,
    /// RETURN 投影
    pub returns: ReturnClause,
    /// ORDER BY
    pub order_by: Vec<OrderExpr>,
    /// LIMIT
    pub limit: Option<usize>,
    /// OFFSET
    pub offset: Option<usize>,
}

#[derive(Debug, Clone)]
pub struct RankClause {
    pub var: String,
    pub vector: Vec<serde_json::Number>,
    pub top_k: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TextSearchKind {
    Bm25,
    Ac,
    Hybrid,
}

#[derive(Debug, Clone)]
pub struct TextSearchClause {
    pub kind: TextSearchKind,
    pub query: String,
    pub top_k: usize,
    pub k1: f32,
    pub b: f32,
    pub ac_weight: f32,
}

#[derive(Debug, Clone)]
pub struct DiversifyStage {
    pub input: String,
    pub output: String,
    pub top_k: usize,
    pub quality_weight: f32,
}

#[derive(Debug, Clone)]
pub struct ResidualStage {
    pub input: String,
    pub output: String,
    pub vector: Vec<serde_json::Number>,
    pub top_k: usize,
    pub lambda: f32,
    pub threshold: f32,
    pub iterations: usize,
}

#[derive(Debug, Clone)]
pub struct TopicsStage {
    pub input: String,
    pub output: String,
    pub topics: usize,
    pub iterations: usize,
}

#[derive(Debug, Clone)]
pub struct SaPprStage {
    pub input: String,
    pub output: String,
    pub max_depth: usize,
    pub restart_alpha: f32,
    pub max_edges_per_node: usize,
    pub min_edge_weight: f32,
    pub labels: Option<Vec<String>>,
}

#[derive(Debug, Clone)]
pub enum PipelineStage {
    With(WithStage),
    Expand(PipelineExpandStage),
    Filter(Predicate),
    Rank(RankClause),
    Diversify(DiversifyStage),
    Residual(ResidualStage),
    Topics(TopicsStage),
    SaPpr(SaPprStage),
    GraphAlgorithm(GraphAlgorithmStage),
    AllPaths(AllPathsStage),
    ShortestPaths(ShortestPathsStage),
    WeightedPaths(WeightedPathsStage),
    YenPaths(YenPathsStage),
    NodeSimilarity(NodeSimilarityStage),
    SetCombine(SetCombineStage),
    Iterate(IterateStage),
}

impl PipelineStage {
    pub(crate) fn node_output(&self) -> Option<&str> {
        match self {
            Self::Expand(stage) => Some(&stage.output),
            Self::Diversify(stage) => Some(&stage.output),
            Self::Residual(stage) => Some(&stage.output),
            Self::Topics(stage) => Some(&stage.output),
            Self::SaPpr(stage) => Some(&stage.output),
            Self::GraphAlgorithm(stage) => Some(&stage.output),
            Self::AllPaths(stage) => Some(&stage.output),
            Self::ShortestPaths(stage) => Some(&stage.output),
            Self::WeightedPaths(stage) => Some(&stage.output),
            Self::YenPaths(stage) => Some(&stage.output),
            Self::NodeSimilarity(stage) => Some(&stage.output),
            Self::SetCombine(stage) => Some(&stage.output),
            Self::Iterate(stage) => Some(&stage.output),
            Self::With(_) | Self::Filter(_) | Self::Rank(_) => None,
        }
    }

    pub(crate) fn node_input(&self) -> Option<&str> {
        match self {
            Self::Expand(stage) => Some(&stage.input),
            Self::Rank(stage) => Some(&stage.var),
            Self::Diversify(stage) => Some(&stage.input),
            Self::Residual(stage) => Some(&stage.input),
            Self::Topics(stage) => Some(&stage.input),
            Self::SaPpr(stage) => Some(&stage.input),
            Self::GraphAlgorithm(stage) => Some(&stage.input),
            Self::AllPaths(stage) => Some(&stage.input),
            Self::ShortestPaths(stage) => Some(&stage.input),
            Self::WeightedPaths(stage) => Some(&stage.input),
            Self::YenPaths(stage) => Some(&stage.input),
            Self::NodeSimilarity(stage) => Some(&stage.input),
            Self::SetCombine(stage) => Some(&stage.input),
            Self::Iterate(stage) => Some(&stage.input),
            Self::With(_) | Self::Filter(_) => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GraphAlgorithmKind {
    PageRank,
    Wcc,
    Degree,
    LabelPropagation,
    Leiden,
    Betweenness,
    SaPpr,
    Scc,
    KCore,
    ArticulationPoints,
    TriangleCount,
    Hits,
    HarmonicCentrality,
}

#[derive(Debug, Clone)]
pub enum GraphSubsetSpec {
    Induced,
    Expand {
        hops: usize,
        labels: Option<Vec<String>>,
        direction: EdgeDirection,
    },
    Boundary {
        hops: usize,
        labels: Option<Vec<String>>,
        direction: EdgeDirection,
    },
}

#[derive(Debug, Clone)]
pub struct GraphAlgorithmStage {
    pub input: String,
    pub output: String,
    pub algorithm: GraphAlgorithmKind,
    pub subset: GraphSubsetSpec,
    pub label_filter: Option<String>,
}

#[derive(Debug, Clone)]
pub struct WithStage {
    pub items: Vec<WithItem>,
}

/// 规划和执行共用的节点身份作用域。只有直接投影节点的别名可以用行 ID 访问属性索引。
pub(crate) struct PipelineNodeScope<'a> {
    /// 行 ID 对应的物理节点，可为后续图算子预先选定。
    pub current: Option<&'a str>,
    /// 匿名文档条件沿用当前作用域内的逻辑节点，不受后续算子影响。
    pub default_node: Option<&'a str>,
    nodes: std::collections::BTreeSet<&'a str>,
}

pub(crate) fn is_node_projection(expr: &TqlExpr, known: &impl Fn(&str) -> bool) -> bool {
    match expr {
        TqlExpr::Variable(name) => known(name),
        TqlExpr::Coalesce(items) => {
            !items.is_empty() && items.iter().all(|item| is_node_projection(item, known))
        }
        _ => false,
    }
}

impl<'a> PipelineNodeScope<'a> {
    pub fn new(entry: &'a QueryEntry) -> Self {
        let mut nodes = std::collections::BTreeSet::from(["_"]);
        let mut current = Some("_");
        if let QueryEntry::Match { pattern } | QueryEntry::OptionalMatch { pattern } = entry {
            nodes.extend(pattern.nodes.iter().filter_map(|node| node.var.as_deref()));
            current = pattern
                .nodes
                .first()
                .and_then(|node| node.var.as_deref())
                .or(current);
        }
        Self {
            current,
            default_node: current,
            nodes,
        }
    }

    pub fn advance(&mut self, stage: &'a PipelineStage, rest: &'a [PipelineStage]) {
        if let PipelineStage::With(with) = stage {
            let preferred = rest
                .iter()
                .find(|next| !matches!(next, PipelineStage::Filter(_)))
                .and_then(PipelineStage::node_input);
            let projected = with
                .items
                .iter()
                .filter_map(|item| match &item.expr {
                    TqlExpr::Variable(var) if self.nodes.contains(var.as_str()) => {
                        Some((item.alias.as_str(), Some(var.as_str())))
                    }
                    expr if is_node_projection(expr, &|var| self.nodes.contains(var)) => {
                        Some((item.alias.as_str(), None))
                    }
                    _ => None,
                })
                .collect::<Vec<_>>();
            self.default_node = projected
                .iter()
                .find(|(_, var)| var.is_some() && *var == self.default_node)
                .or_else(|| projected.first())
                .map(|(alias, _)| *alias);
            self.current = preferred
                .filter(|name| projected.iter().any(|(alias, _)| alias == name))
                .or(self.default_node);
            self.nodes = projected.into_iter().map(|(alias, _)| alias).collect();
        } else if let Some(name) = stage.node_output() {
            self.nodes.insert(name);
            self.current = Some(name);
            self.default_node = Some(name);
        }
    }
}

#[derive(Debug, Clone)]
pub struct WithItem {
    pub expr: TqlExpr,
    pub alias: String,
}

#[derive(Debug, Clone)]
pub struct PipelineExpandStage {
    pub input: String,
    pub output: String,
    pub expand: ExpandClause,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PathAggregation {
    MaxProduct,
    SumProduct,
    AverageWeight,
}

#[derive(Debug, Clone)]
pub struct AllPathsStage {
    pub input: String,
    pub output: String,
    pub targets: Vec<u64>,
    pub max_depth: usize,
    pub max_paths: usize,
    pub aggregation: PathAggregation,
    pub label_sequence: Option<Vec<String>>,
    pub forbidden_nodes: Vec<u64>,
}

#[derive(Debug, Clone)]
pub struct ShortestPathsStage {
    pub input: String,
    pub output: String,
    pub targets: Vec<u64>,
    pub label: Option<String>,
}

#[derive(Debug, Clone)]
pub struct WeightedPathsStage {
    pub input: String,
    pub output: String,
    pub targets: Vec<u64>,
    pub label: Option<String>,
}

#[derive(Debug, Clone)]
pub struct YenPathsStage {
    pub input: String,
    pub output: String,
    pub targets: Vec<u64>,
    pub k: usize,
    pub label: Option<String>,
}

#[derive(Debug, Clone)]
pub struct NodeSimilarityStage {
    pub input: String,
    pub output: String,
    pub top_k: usize,
    pub cutoff: f64,
    pub label: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TqlSetOperation {
    Union,
    Intersect,
    Except,
}

#[derive(Debug, Clone)]
pub struct SetCombineStage {
    pub input: String,
    pub other_ids: Vec<u64>,
    pub output: String,
    pub operation: TqlSetOperation,
}

#[derive(Debug, Clone)]
pub struct IterateStage {
    pub input: String,
    pub output: String,
    pub expand: ExpandClause,
    pub max_iterations: usize,
    pub stop_on_fixed_point: bool,
}

/// 查询入口类型
#[derive(Debug, Clone)]
pub enum QueryEntry {
    /// 仅对调用方指定的节点或分组内节点执行精确评分。
    Candidates { request: TqlJson },
    /// 显式选择双曲度量和 Pelorus 来源。
    Pelorus { request: TqlJson },
    /// 文档读取协议作为可组合来源，包含文本、向量和混合召回。
    Documents { request: TqlJson },
    /// MATCH (a)-[:r]->(b)
    Match { pattern: TqlPattern },

    /// OPTIONAL MATCH (a)-[:r]->(b) — 左外连接语义
    OptionalMatch { pattern: TqlPattern },

    /// FIND {type: "event", heat: {$gt: 0.7}}
    Find { filter: Filter },

    /// SEARCH VECTOR [...] TOP k [EXPAND ...]
    Search {
        /// 已解析或 Prepared 绑定完成的连续查询向量。
        vector: Vec<serde_json::Number>,
        /// 尚待 Prepared 绑定的逐维参数槽 `(下标, 参数名)`。
        /// 执行前必须为空，因此不会进入向量检索热路径。
        vector_parameters: Vec<(usize, String)>,
        top_k: usize,
        expand: Option<ExpandClause>,
    },
    /// BM25、AC 或两者相加的文本召回入口。
    Text { clause: TextSearchClause },
}

/// 保留参数叶节点的结构化来源配置，与普通 Payload 字面量分别解析。
#[derive(Debug, Clone)]
pub enum TqlJson {
    Literal(serde_json::Value),
    Parameter(String),
    Array(Vec<TqlJson>),
    Object(std::collections::BTreeMap<String, TqlJson>),
}

impl TqlJson {
    pub fn value(&self) -> crate::Result<serde_json::Value> {
        match self {
            Self::Literal(value) => Ok(value.clone()),
            Self::Parameter(parameter) => Err(crate::TriviumError::MissingQueryParameter {
                parameter: parameter.clone(),
            }),
            Self::Array(values) => values.iter().map(Self::value).collect(),
            Self::Object(values) => values
                .iter()
                .map(|(key, value)| Ok((key.clone(), value.value()?)))
                .collect::<crate::Result<serde_json::Map<_, _>>>()
                .map(serde_json::Value::Object),
        }
    }
}

/// 图路径模式：交替的节点模式和边模式
#[derive(Debug, Clone)]
pub struct TqlPattern {
    pub nodes: Vec<TqlNodePattern>,
    pub edges: Vec<TqlEdgePattern>,
    // 布局: nodes[0] -edges[0]-> nodes[1] -edges[1]-> nodes[2] ...
    // 保证 nodes.len() == edges.len() + 1
}

/// 节点模式：(varName {doc_filter})
#[derive(Debug, Clone)]
pub struct TqlNodePattern {
    /// 绑定变量名（可选）
    pub var: Option<String>,
    /// 文档过滤条件（支持 Mongo 操作符，Q1 决策 B）
    pub filter: Option<Filter>,
}

/// 边遍历方向
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EdgeDirection {
    /// 正向：(a)-[]->(b)
    Forward,
    /// 反向：(a)<-[]-(b)  — "谁指向了 a"
    Backward,
    /// 双向：(a)-[]-(b)
    Both,
}

/// 边模式：-[:label1|label2*min..max]->
#[derive(Debug, Clone)]
pub struct TqlEdgePattern {
    /// 单跳边绑定变量。
    pub var: Option<String>,
    /// 边标签过滤（多标签 OR，Q2 决策 A）
    pub labels: Vec<String>,
    /// 可变长跳数范围（None 表示恰好 1 跳）
    pub hop_range: Option<HopRange>,
    /// 遍历方向
    pub direction: EdgeDirection,
}

/// 可变长跳数范围
#[derive(Debug, Clone, Copy)]
pub struct HopRange {
    pub min: usize,
    pub max: usize,
}

/// EXPAND 子句（SEARCH 入口专用）
#[derive(Debug, Clone)]
pub struct ExpandClause {
    /// 边标签过滤
    pub labels: Vec<String>,
    /// 跳数范围
    pub min_depth: usize,
    pub max_depth: usize,
    /// 默认正向；可显式指定反向或双向。
    pub direction: EdgeDirection,
}

// ═══════════════════════════════════════════════════════════════════════
//  统一谓词系统
// ═══════════════════════════════════════════════════════════════════════

/// 统一谓词表达式（合并 Cypher Condition + MongoDB Filter）
#[derive(Debug, Clone)]
pub enum Predicate {
    /// Cypher 风格比较: a.name == "Alice"
    Compare {
        left: TqlExpr,
        op: TqlCompOp,
        right: TqlExpr,
    },

    /// MongoDB 风格文档过滤，绑定到指定变量
    /// `boss MATCHES {level: {$in: ["director"]}}`
    DocFilter {
        /// 绑定变量（None = 作用于隐式上下文，如 FIND 场景）
        var: Option<String>,
        filter: Filter,
    },

    /// 逻辑与
    And(Box<Predicate>, Box<Predicate>),
    /// 逻辑或
    Or(Box<Predicate>, Box<Predicate>),
    /// 逻辑非
    Not(Box<Predicate>),
}

/// TQL 表达式
#[derive(Debug, Clone)]
pub enum TqlExpr {
    /// 节点集合、标量别名或节点变量引用。
    Variable(String),
    /// Prepared TQL 参数。
    Parameter(String),
    /// 确定性二元算术表达式。
    Binary {
        left: Box<TqlExpr>,
        op: TqlBinaryOp,
        right: Box<TqlExpr>,
    },
    /// 返回首个非空表达式。
    Coalesce(Vec<TqlExpr>),
    /// 空值判定。
    IsNull { expr: Box<TqlExpr>, negated: bool },
    /// 属性访问: a.name
    Property { var: String, field: String },
    /// 当前节点相对源查询向量的精确相似度。
    Similarity { var: String },
    /// 图算法分数列。
    GraphScore { var: String },
    /// 指定算法的有界命名图指标。
    GraphMetric { var: String, metric: String },
    /// 文本召回分数列。
    TextScore { var: String },
    /// DPP 选择时的边际多样性分数。
    DiversityScore { var: String },
    /// FISTA 残差召回分数。
    ResidualScore { var: String },
    /// NMF 主导主题编号。
    Topic { var: String },
    /// NMF 主导主题权重。
    TopicScore { var: String },
    /// 图扩展最小深度。
    Depth { var: String },
    /// 有界路径强度。
    PathStrength { var: String },
    /// 路径条数。
    PathCount { var: String },
    /// 有界简单路径是否受枚举上限截断。
    PathTruncated { var: String },
    /// 社区 ID。
    Community { var: String },
    /// 当前行携带的路径。
    Path { var: String },
    /// 当前行携带路径的边数。
    PathLength { var: String },
    /// Yen 路径排名，从 1 开始。
    PathRank { var: String },
    /// PairSet 左节点 ID。
    PairLeft { var: String },
    /// PairSet 右节点 ID。
    PairRight { var: String },
    /// 字面量值
    Literal(TqlLiteral),
}

impl TqlExpr {
    /// 排序中的指标参数先解析 RETURN 节点别名，再读取来源行上的指标。
    pub(super) fn metric_binding_mut(&mut self) -> Option<&mut String> {
        match self {
            Self::Depth { var }
            | Self::GraphScore { var }
            | Self::TextScore { var }
            | Self::DiversityScore { var }
            | Self::ResidualScore { var }
            | Self::Topic { var }
            | Self::TopicScore { var }
            | Self::Community { var }
            | Self::PairLeft { var }
            | Self::PairRight { var }
            | Self::Similarity { var }
            | Self::Path { var }
            | Self::PathStrength { var }
            | Self::PathCount { var }
            | Self::PathTruncated { var }
            | Self::PathLength { var }
            | Self::PathRank { var }
            | Self::GraphMetric { var, .. } => Some(var),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TqlBinaryOp {
    Add,
    Subtract,
    Multiply,
    Divide,
}

/// TQL 字面量
#[derive(Debug, Clone)]
pub enum TqlLiteral {
    Int(i64),
    UInt(u64),
    Float(f64),
    Str(String),
    Bool(bool),
    Null,
}

impl TqlLiteral {
    pub(super) fn to_json(&self) -> serde_json::Value {
        match self {
            TqlLiteral::Int(value) => (*value).into(),
            TqlLiteral::UInt(value) => (*value).into(),
            TqlLiteral::Float(value) => serde_json::Number::from_f64(*value)
                .map_or(serde_json::Value::Null, serde_json::Value::Number),
            TqlLiteral::Str(value) => value.clone().into(),
            TqlLiteral::Bool(value) => (*value).into(),
            TqlLiteral::Null => serde_json::Value::Null,
        }
    }
}

/// 比较运算符
#[derive(Debug, Clone, Copy)]
pub enum TqlCompOp {
    Eq,  // ==
    Ne,  // !=
    Gt,  // >
    Gte, // >=
    Lt,  // <
    Lte, // <=
}

// ═══════════════════════════════════════════════════════════════════════
//  投影与排序
// ═══════════════════════════════════════════════════════════════════════

/// RETURN 子句
#[derive(Debug, Clone)]
pub enum ReturnClause {
    /// RETURN *
    All,
    /// RETURN a, b
    Variables(Vec<String>),
    /// RETURN count(b), avg(b.age) AS avg_age, DISTINCT a.name
    Expressions(Vec<ReturnExpr>),
}

/// RETURN 表达式项
#[derive(Debug, Clone)]
pub struct ReturnExpr {
    pub kind: ReturnExprKind,
    pub alias: Option<String>,
    pub distinct: bool,
}

/// RETURN 表达式类型
#[derive(Debug, Clone)]
pub enum ReturnExprKind {
    /// 直接变量引用: a
    Var(String),
    /// 一等查询表达式，如 similarity(a)、depth(a)。
    Scalar(TqlExpr),
    /// 属性访问: a.name
    Property(String, String),
    /// 聚合函数: count(b), avg(b.age)
    Aggregate(AggFunc, Box<ReturnExprKind>),
}

/// 聚合函数类型
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum AggFunc {
    Count,
    Sum,
    Avg,
    Min,
    Max,
    Collect,
}

/// ORDER BY 表达式
#[derive(Debug, Clone)]
pub struct OrderExpr {
    pub expr: TqlExpr,
    pub descending: bool,
}

// ═══════════════════════════════════════════════════════════════════════
//  DML（写操作）AST
// ═══════════════════════════════════════════════════════════════════════

/// TQL 顶层语句：读查询 或 写操作
#[derive(Debug, Clone)]
pub enum TqlStatement {
    Query(TqlQuery),
    Mutation(TqlMutation),
}

/// TQL 写操作 AST
#[derive(Debug, Clone)]
pub struct TqlMutation {
    /// 可选前置 MATCH + WHERE（用于 SET / DELETE 定位目标节点）
    pub source: Option<MutationSource>,
    /// 写操作类型
    pub action: MutationAction,
}

/// 写操作的数据源（MATCH 定位）
#[derive(Debug, Clone)]
pub struct MutationSource {
    pub pattern: TqlPattern,
    pub predicate: Option<Predicate>,
}

/// 写操作类型
#[derive(Debug, Clone)]
pub enum MutationAction {
    /// CREATE ({name: "Alice"})
    /// CREATE (a)-[:knows]->(b)
    Create(CreateAction),
    /// SET a.name = "Bob", a.age = 30
    Set(Vec<SetAssignment>),
    /// SET VECTOR(a) = [0.1, 0.2]
    SetVector {
        var: String,
        vector: Vec<serde_json::Number>,
    },
    /// DELETE a
    Delete { vars: Vec<String>, detach: bool },
}

/// CREATE 操作
#[derive(Debug, Clone)]
pub struct CreateAction {
    /// 待创建的节点
    pub nodes: Vec<CreateNode>,
    /// 待创建的边（引用已 MATCH 的变量 或 本次 CREATE 的变量）
    pub edges: Vec<CreateEdge>,
}

/// CREATE 节点
#[derive(Debug, Clone)]
pub struct CreateNode {
    /// 绑定变量（可选，用于后续引用）
    pub var: Option<String>,
    /// 节点 payload
    pub payload: serde_json::Value,
}

/// CREATE 边
#[derive(Debug, Clone)]
pub struct CreateEdge {
    pub src_var: String,
    pub dst_var: String,
    pub label: String,
    pub weight: f32,
}

/// SET 赋值
#[derive(Debug, Clone)]
pub struct SetAssignment {
    pub var: String,
    pub field: String,
    pub value: serde_json::Value,
}
