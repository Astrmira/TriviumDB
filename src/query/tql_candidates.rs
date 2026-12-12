//! CANDIDATES 只负责来源配置和行绑定。校验、去重、评分和分组决胜均由精确检索内核负责。

use super::pipeline::{
    BindingValue, NodeRow, NodeSet, PipelineContext, PipelineOperator, ScoreKind, ScoreValue,
};
use super::tql_ast::TqlJson;
use super::tql_executor::{MATCH_ROW, runtime_u64};
use crate::graph::view::{GraphRead, GraphView};
use crate::index::exact;
use crate::storage::memtable::MemTable;
use crate::{CandidateGroup, CandidateSearchConfig, NodeId, Result, TriviumError, VectorType};
use serde_json::Number;
use std::collections::BTreeMap;
use std::sync::Arc;

fn invalid(error: serde_json::Error) -> TriviumError {
    TriviumError::InvalidInput(format!("候选来源无效 (Invalid candidate source): {error}"))
        .at_field("candidates")
}

fn config(request: &TqlJson, references: usize) -> Result<CandidateSearchConfig> {
    let TqlJson::Object(fields) = request else {
        return Err(TriviumError::InvalidInput(
            "候选来源必须是对象 (Candidate source must be an object)".into(),
        )
        .at_field("candidates"));
    };
    if fields.contains_key("ids") == fields.contains_key("groups") {
        return Err(TriviumError::InvalidInput(
            "候选来源须提供 ids 或 groups 其中之一 (Candidate source requires exactly one of ids or groups)".into()
        ).at_field("candidates"));
    }
    let mut options = serde_json::Map::new();
    for (key, value) in fields {
        if matches!(key.as_str(), "vector" | "ids" | "groups") {
            continue;
        }
        let TqlJson::Literal(value) = value else {
            return Err(TriviumError::InvalidInput(
                "候选选项必须是标量 (Candidate options must be scalar)".into(),
            )
            .at_field(key));
        };
        options.insert(key.clone(), value.clone());
    }
    let config: CandidateSearchConfig = serde_json::from_value(options.into()).map_err(invalid)?;
    config.validate_counts(array_len(fields.get("groups")), references)?;
    Ok(config)
}

fn array<D: serde::de::DeserializeOwned>(request: &TqlJson, key: &str) -> Result<Vec<D>> {
    let Some(value @ TqlJson::Array(_)) = field(request, key) else {
        return Err(TriviumError::InvalidInput(
            "候选来源字段必须是数组 (Candidate source field must be an array)".into(),
        )
        .at_field(key));
    };
    serde_json::from_value(value.value()?).map_err(invalid)
}

fn field<'a>(request: &'a TqlJson, key: &str) -> Option<&'a TqlJson> {
    match request {
        TqlJson::Object(fields) => fields.get(key),
        _ => None,
    }
}

fn array_len(value: Option<&TqlJson>) -> usize {
    match value {
        Some(TqlJson::Array(items)) => items.len(),
        _ => 0,
    }
}

pub(super) fn columns(request: &TqlJson) -> impl Iterator<Item = String> {
    ["node_id", "score"]
        .into_iter()
        .chain(field(request, "groups").map(|_| "group_id"))
        .map(str::to_owned)
}

/// 只读取容器长度，不为规划和估算复制 ID 或展开向量。
pub(super) struct Estimate {
    pub references: usize,
    pub rows: usize,
    pub grouped: bool,
    pub decode_bytes: usize,
}

pub(super) fn estimate(request: &TqlJson) -> Estimate {
    let groups = field(request, "groups");
    let mut references = array_len(field(request, "ids"));
    if let Some(TqlJson::Array(items)) = groups {
        for group in items {
            references = references.saturating_add(array_len(field(group, "ids")));
        }
    }
    let top_k = match field(request, "top_k") {
        Some(TqlJson::Literal(value)) => value.as_u64().and_then(|n| usize::try_from(n).ok()),
        _ => None,
    }
    .unwrap_or_else(|| CandidateSearchConfig::default().top_k);
    let rows = if groups.is_some() {
        array_len(groups)
    } else {
        references
    };
    // JSON 数组和解码后的原生数组短暂共存，组对象另含字段名和映射。
    let decode_bytes = references
        .saturating_mul(size_of::<serde_json::Value>() + size_of::<NodeId>())
        .saturating_add(array_len(groups).saturating_mul(size_of::<CandidateGroup>() + 512))
        .saturating_add(array_len(field(request, "vector")).saturating_mul(
            size_of::<serde_json::Value>() + size_of::<Number>() + size_of::<u64>(),
        ));
    Estimate {
        references,
        rows: rows.min(top_k),
        grouped: groups.is_some(),
        decode_bytes,
    }
}

enum Selection {
    Ids(Vec<NodeId>),
    Groups(Vec<CandidateGroup>),
}

pub(super) struct CandidateSource<T> {
    vector: Vec<T>,
    selection: Selection,
    config: CandidateSearchConfig,
    rows: usize,
}

impl<T: VectorType> CandidateSource<T> {
    pub(super) fn parse(
        request: &TqlJson,
        mt: &MemTable<T>,
        graph: Option<GraphView<'_, T>>,
        admit: impl FnOnce(usize) -> Result<()>,
    ) -> Result<(Self, Vec<Number>, Estimate)> {
        let estimate = estimate(request);
        let config = config(request, estimate.references)?;
        admit(estimate.decode_bytes)?;
        let literals: Vec<Number> = array(request, "vector")?;
        let vector = literals
            .iter()
            .map(T::from_json_number)
            .collect::<Result<Vec<_>>>()?;
        // 先按原始请求校验，再让命名图限定 Top-K 的参与者，防止越界输入被过滤掩盖。
        let (selection, rows) = if estimate.grouped {
            let mut groups: Vec<CandidateGroup> = array(request, "groups")?;
            exact::validate_grouped_candidates(mt, &vector, &groups, &config)?;
            if let Some(graph) = graph {
                for group in &mut groups {
                    crate::request::check_current()?;
                    group.ids.retain(|id| graph.contains(*id));
                }
            }
            let rows = groups.len().min(estimate.references);
            (Selection::Groups(groups), rows)
        } else {
            let mut ids: Vec<NodeId> = array(request, "ids")?;
            exact::validate_candidates(mt, &vector, &ids, &config)?;
            if let Some(graph) = graph {
                ids.retain(|id| graph.contains(*id));
            }
            let rows = ids.len().min(mt.active_vector_count());
            (Selection::Ids(ids), rows)
        };
        let rows = rows.min(config.top_k);
        Ok((
            Self {
                vector,
                selection,
                config,
                rows,
            },
            literals,
            estimate,
        ))
    }
}

fn row(node_id: NodeId, group_id: Option<u64>, score: f32) -> NodeRow {
    let mut row = NodeRow::new(node_id);
    let score = f64::from(score);
    row.similarity = Some(ScoreValue {
        kind: ScoreKind::Exact,
        value: score,
    });
    let mut bindings = BTreeMap::from([
        ("_".into(), BindingValue::Node(node_id)),
        ("node_id".into(), runtime_u64(node_id)),
        ("score".into(), BindingValue::Float(score)),
    ]);
    if let Some(group) = group_id {
        bindings.insert("group_id".into(), runtime_u64(group));
        // 与 MATCH 的多重绑定一样，投影即使省略组号也不能合并不同组。
        bindings.insert(MATCH_ROW.into(), BindingValue::Bool(true));
    }
    row.bindings = Some(Arc::new(bindings));
    row
}

impl<T: VectorType> PipelineOperator<T> for CandidateSource<T> {
    fn name(&self) -> &'static str {
        "exact_candidate_search"
    }

    fn workspace_rows(&self, _mt: &MemTable<T>, _input: usize) -> usize {
        self.rows
    }

    fn apply(&self, _input: NodeSet, context: &mut PipelineContext<'_, T>) -> Result<NodeSet> {
        let mt = context.memtable;
        let rows = match &self.selection {
            Selection::Ids(ids) => {
                let hits =
                    exact::search_candidates_metered(mt, &self.vector, ids, &self.config, || {
                        context.charge_vectors(1).map(|_| ())
                    })?;
                hits.into_iter()
                    .map(|hit| row(hit.node_id, None, hit.score))
                    .collect()
            }
            Selection::Groups(groups) => {
                let hits = exact::search_grouped_candidates_metered(
                    mt,
                    &self.vector,
                    groups,
                    &self.config,
                    || context.charge_vectors(1).map(|_| ()),
                )?;
                hits.into_iter()
                    .map(|hit| row(hit.node_id, Some(hit.group_id), hit.score))
                    .collect()
            }
        };
        Ok(NodeSet::ranked(rows))
    }
}
