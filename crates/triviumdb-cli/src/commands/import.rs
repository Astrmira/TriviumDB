//! `import` 子命令：从 JSONL 批量导入节点。
//!
//! 完整解析后在同一内核事务中插入节点并建立边，自动 ID 在提交预检时解析。

use std::fs::File;
use std::io::{BufRead, BufReader, Read};

use colored::Colorize;
use serde::Deserialize;
use serde_json::{Number, Value, value::RawValue};

use crate::CliResult;
use crate::db_handle::DbHandle;
use triviumdb::database::TxBuilder;
use triviumdb::node::Edge;
use triviumdb::{Database, TriviumError, VectorType};

#[derive(Deserialize)]
struct Record<'a> {
    #[serde(default, deserialize_with = "present")]
    id: Option<u64>,
    #[serde(default, deserialize_with = "present")]
    vector: Option<Vec<Number>>,
    #[serde(borrow)]
    payload: Option<&'a RawValue>,
    #[serde(default, borrow)]
    edges: Vec<&'a RawValue>,
}

// 缺失字段留给调用方定位，显式 null 仍须通过字段自身的类型校验。
fn present<'de, T: Deserialize<'de>, D: serde::Deserializer<'de>>(
    de: D,
) -> Result<Option<T>, D::Error> {
    T::deserialize(de).map(Some)
}

#[derive(Deserialize)]
struct RecordEdge<'a> {
    #[serde(default, borrow, alias = "graphId")]
    graph_id: Option<&'a RawValue>,
    target: u64,
    #[serde(default)]
    label: String,
    #[serde(default = "unit_weight")]
    weight: f64,
    #[serde(borrow)]
    metadata: Option<&'a RawValue>,
}

fn unit_weight() -> f64 {
    1.0
}

fn parse_object<'a, T: Deserialize<'a>>(
    text: &'a str,
    lineno: usize,
) -> Result<T, Box<dyn std::error::Error>> {
    // JSONL 的节点与边使用具名字段，serde 结构体默认也接受的定长数组不属于该协议。
    if !text.starts_with('{') {
        return Err(format!(
            "第 {lineno} 行的节点和边必须为对象 (Nodes and edges on line {lineno} must be objects)"
        )
        .into());
    }
    serde_json::from_str(text).map_err(|e| {
        format!("第 {lineno} 行 JSON 解析失败 (Invalid JSON on line {lineno}): {e}").into()
    })
}

fn fact(value: Option<&RawValue>, lineno: usize) -> Result<Value, Box<dyn std::error::Error>> {
    // 每份持久化事实独立解码，传输记录的包装层不占用其嵌套深度。
    Ok(value
        .map(|raw| serde_json::from_str(raw.get()))
        .transpose()
        .map_err(|e| {
            format!("第 {lineno} 行 JSON 事实无效 (Invalid JSON fact on line {lineno}): {e}")
        })?
        .unwrap_or(Value::Null))
}

pub fn run(
    handle: &mut DbHandle,
    file: File,
    input: &str,
    max_bytes: usize,
    max_ops: usize,
) -> CliResult {
    match handle {
        DbHandle::F32(database) => run_typed(database, file, input, false, max_bytes, max_ops),
        DbHandle::F16(database) => run_typed(database, file, input, false, max_bytes, max_ops),
        DbHandle::U64(database) => run_typed(database, file, input, true, max_bytes, max_ops),
    }
}

fn run_typed<T: VectorType + serde::Serialize + serde::de::DeserializeOwned>(
    database: &mut Database<T>,
    file: File,
    input: &str,
    integer_literals: bool,
    max_bytes: usize,
    max_ops: usize,
) -> CliResult {
    let PreparedImport {
        builder,
        inserted,
        linked,
        edge_records,
    } = prepare_import(file, integer_literals, max_bytes, max_ops).map_err(preflight_error)?;
    database.commit_tx(builder)?;
    super::checkpoint_after_commit(|| database.flush())?;
    println!(
        "{} 已导入 {inserted} 个节点、{linked} 条边（处理 {edge_records} 条边记录）/ Imported {inserted} nodes and {linked} edges ({edge_records} edge records processed) <- {input}",
        "✓".green().bold()
    );
    Ok(())
}

// 核心校验错误携带写入结果；CLI 语法与文件错误沿用命令诊断契约。
fn preflight_error(error: Box<dyn std::error::Error>) -> Box<dyn std::error::Error> {
    match error.downcast::<TriviumError>() {
        Ok(source) => Box::new(TriviumError::WriteFailure {
            source,
            write: triviumdb::error::WriteErrorInfo {
                phase: triviumdb::error::WritePhase::Validation,
                outcome: triviumdb::error::WriteOutcome::NotCommitted,
                transaction_consumed: None,
            },
        }),
        Err(command_error) => command_error,
    }
}

struct PreparedImport<T: VectorType> {
    builder: TxBuilder<T>,
    inserted: usize,
    linked: usize,
    edge_records: usize,
}

fn prepare_import<T: VectorType>(
    file: File,
    integer_literals: bool,
    max_bytes: usize,
    max_ops: usize,
) -> Result<PreparedImport<T>, Box<dyn std::error::Error>> {
    let size = usize::try_from(file.metadata()?.len()).unwrap_or(usize::MAX);
    let admit = |resource, used: usize, requested: usize, limit: usize| {
        if requested > limit.saturating_sub(used) {
            Err(TriviumError::ResourceBudgetExceeded {
                resource,
                used,
                requested,
                limit,
            })
        } else {
            Ok(())
        }
    };
    admit("import_input_bytes", 0, size, max_bytes)?;
    let mut reader = BufReader::new(file.take((max_bytes as u64).saturating_add(1)));
    let mut bytes = 0;
    let mut operations = 0;
    let mut line = String::new();
    let mut lineno = 0;

    let mut builder = TxBuilder::new();
    let mut outgoing_edges = Vec::new();
    loop {
        line.clear();
        let n = reader.read_line(&mut line)?;
        if n == 0 {
            break;
        }
        admit("import_input_bytes", bytes, n, max_bytes)?;
        bytes += n;
        lineno += 1;
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let record: Record<'_> = parse_object(trimmed, lineno)?;
        let added = 1usize.saturating_add(record.edges.len());
        admit("import_operations", operations, added, max_ops)?;
        operations += added;
        let numbers = record.vector.as_deref().ok_or_else(|| {
            TriviumError::InvalidInput(format!(
                "第 {lineno} 行缺少 vector 字段 (Missing vector field on line {lineno})"
            ))
            .at_field("vector")
        })?;
        let vector = parse_vector::<T>(numbers, lineno, integer_literals)?;
        let payload = fact(record.payload, lineno)?;
        triviumdb::document::validate_node_import_payload(&payload, lineno)?;
        if let Some(id) = record.id {
            builder.insert_with_id(id, &vector, payload);
        } else {
            builder.insert(&vector, payload);
        }
        let mut edges = Vec::with_capacity(record.edges.len());
        for (idx, raw) in record.edges.into_iter().enumerate() {
            let edge: RecordEdge<'_> = parse_object(raw.get(), lineno)?;
            if edge.graph_id.is_some() {
                return Err(TriviumError::InvalidInput(format!(
                    "第 {lineno} 行的 JSONL 边只支持默认图 (JSONL edges on line {lineno} must belong to the default graph)"
                )).at_field(&format!("edges[{idx}].graph_id")).into());
            }
            let weight = edge.weight as f32;
            if !weight.is_finite() {
                return Err(format!("第 {lineno} 行 edges[{idx}].weight 超出有限 f32 范围 (Non-finite f32 edge weight on line {lineno}, edge {idx})").into());
            }
            edges.push(Edge {
                target_id: edge.target,
                label: edge.label,
                weight,
                metadata: fact(edge.metadata, lineno)?,
            });
        }
        outgoing_edges.push(edges);
    }

    let inserted = outgoing_edges.len();
    let edge_records = operations - inserted;
    let mut linked = 0usize;
    // 原生向量直接缓冲到事务；完整解析后按插入序号连接本批节点。
    for (insert_index, edges) in outgoing_edges.into_iter().enumerate() {
        linked += edges
            .iter()
            .map(|edge| (edge.target_id, edge.label.as_str()))
            .collect::<std::collections::HashSet<_>>()
            .len();
        for edge in edges {
            builder.upsert_edge_from_insert(
                insert_index,
                edge.target_id,
                &edge.label,
                edge.weight,
                edge.metadata,
            );
        }
    }
    Ok(PreparedImport {
        builder,
        inserted,
        linked,
        edge_records,
    })
}

fn parse_vector<T: VectorType>(
    vector_array: &[Number],
    lineno: usize,
    integer_literals: bool,
) -> Result<Vec<T>, Box<dyn std::error::Error>> {
    if vector_array.is_empty() {
        return Err(format!(
            "第 {lineno} 行 vector 不能为空 (Line {lineno}: vector must be nonempty)"
        )
        .into());
    }
    let mut vector = Vec::with_capacity(vector_array.len());
    for (idx, value) in vector_array.iter().enumerate() {
        if integer_literals && !value.is_u64() {
            return Err(TriviumError::InvalidVector {
                reason: "u64 JSONL 分量须使用无符号整数字面量 (u64 JSONL components require unsigned integer literals)".into(),
            }.at_field(&format!("vector[{idx}]" )).into());
        }
        vector.push(
            T::from_json_number(value)
                .map_err(|error| error.at_field(&format!("vector[{idx}]")))?,
        );
    }
    Ok(vector)
}
