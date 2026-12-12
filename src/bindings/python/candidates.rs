//! 外部候选序列的有界转换。评分、去重与分组规则由内核统一执行。

use super::arguments::{
    integer_argument, integer_value, read_float, read_id, read_sequence, read_string,
};
use super::database::{PyTriviumDB, database_read};
use super::errors::{argument_input_error, to_py_error};
use super::vectors::with_query;
use crate::sdk::field_member;
use crate::{CandidateGroup, CandidateSearchConfig, TriviumError};
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyDict, PyList, PyTuple};

fn reject_boolean(value: &Bound<'_, PyAny>, field: &str) -> PyResult<()> {
    if value.is_instance_of::<PyBool>() {
        return Err(argument_input_error(
            pyo3::exceptions::PyTypeError::new_err(
                "候选检索参数不能是布尔值 (Candidate search arguments cannot be booleans)",
            ),
            field,
            None,
        ));
    }
    Ok(())
}

fn candidate_config(
    top_k: &Bound<'_, PyAny>,
    min_score: Option<&Bound<'_, PyAny>>,
    max_candidates: &Bound<'_, PyAny>,
) -> PyResult<CandidateSearchConfig> {
    let count = |value: &Bound<'_, PyAny>, field: &str| {
        reject_boolean(value, field)?;
        integer_value(value, field, None)
    };
    let config = CandidateSearchConfig {
        top_k: count(top_k, "top_k")?,
        min_score: min_score
            .map(|value| {
                reject_boolean(value, "min_score")?;
                read_float(value, "min_score")
            })
            .transpose()?,
        max_candidates: count(max_candidates, "max_candidates")?,
    };
    config.validate_counts(0, 0).map_err(to_py_error)?;
    Ok(config)
}

fn candidate_sequence<T>(
    value: &Bound<'_, PyAny>,
    field: &str,
    count: &mut usize,
    admit: impl Fn(usize) -> crate::Result<()>,
    mut parse: impl FnMut(&Bound<'_, PyAny>, &str) -> PyResult<T>,
) -> PyResult<Vec<T>> {
    // 只用内建列表和元组的真实长度预检。转换回调可能修改列表，逐项准入仍不可省略。
    if value.is_exact_instance_of::<PyList>() || value.is_exact_instance_of::<PyTuple>() {
        admit(count.saturating_add(value.len()?)).map_err(to_py_error)?;
    }
    read_sequence(value, field, |item, path| {
        crate::request::check_current().map_err(to_py_error)?;
        *count = count.saturating_add(1);
        admit(*count).map_err(to_py_error)?;
        parse(item, path)
    })
}

fn candidate_id(value: &Bound<'_, PyAny>, field: &str) -> PyResult<u64> {
    reject_boolean(value, field)?;
    read_id(value, field)
}

fn candidate_ids(
    value: &Bound<'_, PyAny>,
    field: &str,
    config: &CandidateSearchConfig,
    references: &mut usize,
) -> PyResult<Vec<u64>> {
    candidate_sequence(
        value,
        field,
        references,
        |total| config.validate_counts(0, total),
        candidate_id,
    )
}

fn candidate_group(
    value: &Bound<'_, PyAny>,
    field: &str,
    config: &CandidateSearchConfig,
    references: &mut usize,
) -> PyResult<CandidateGroup> {
    let dictionary = value
        .cast::<PyDict>()
        .map_err(|error| argument_input_error(error.into(), field, None))?;
    let mut group_id = None;
    let mut ids = None;
    for (key, value) in dictionary.iter() {
        match read_string(&key, field)?.as_str() {
            "group_id" => group_id = Some(value),
            "ids" => ids = Some(value),
            unknown => {
                return Err(to_py_error(
                    TriviumError::InvalidInput(
                        "未知的候选分组字段 (Unknown candidate group field)".into(),
                    )
                    .at_field(&field_member(field, unknown)),
                ));
            }
        }
    }
    let missing = |path: &str| {
        to_py_error(
            TriviumError::InvalidInput("缺少候选分组字段 (Missing candidate group field)".into())
                .at_field(path),
        )
    };
    let id_path = field_member(field, "group_id");
    let ids_path = field_member(field, "ids");
    let group_id = group_id.ok_or_else(|| missing(&id_path))?;
    let ids = ids.ok_or_else(|| missing(&ids_path))?;
    Ok(CandidateGroup {
        group_id: candidate_id(&group_id, &id_path)?,
        ids: candidate_ids(&ids, &ids_path, config, references)?,
    })
}

fn candidate_hit(py: Python<'_>, node_id: u64, score: f32) -> PyResult<Bound<'_, PyDict>> {
    let hit = PyDict::new(py);
    hit.set_item("node_id", node_id)?;
    hit.set_item("score", score)?;
    Ok(hit)
}

#[pymethods]
impl PyTriviumDB {
    /// 在给定节点 ID 中执行精确向量检索，只返回节点 ID 与分数。
    #[pyo3(signature = (query_vector, ids, top_k=integer_argument(5), min_score=None, max_candidates=integer_argument(100_000)), text_signature="($self, query_vector, ids, top_k=5, min_score=None, max_candidates=100000)")]
    fn search_candidates(
        slf: &Bound<'_, Self>,
        py: Python<'_>,
        query_vector: Bound<'_, PyAny>,
        ids: Bound<'_, PyAny>,
        top_k: Py<PyAny>,
        min_score: Option<&Bound<'_, PyAny>>,
        max_candidates: Py<PyAny>,
    ) -> PyResult<Vec<Py<PyDict>>> {
        let (_request, db) = database_read(slf)?;
        let config = candidate_config(top_k.bind(py), min_score, max_candidates.bind(py))?;
        let ids = candidate_ids(&ids, "ids", &config, &mut 0)?;
        let hits = dispatch!(db, inner => with_query(py, &query_vector, inner.dim(), |query| {
            inner.search_candidates(query, &ids, &config)
        }))?;
        hits.into_iter()
            .map(|hit| Ok(candidate_hit(py, hit.node_id, hit.score)?.unbind()))
            .collect()
    }

    /// 合并相同组 ID 的候选，每组只返回得分最高的节点。
    #[pyo3(signature = (query_vector, groups, top_k=integer_argument(5), min_score=None, max_candidates=integer_argument(100_000)), text_signature="($self, query_vector, groups, top_k=5, min_score=None, max_candidates=100000)")]
    fn search_grouped_candidates(
        slf: &Bound<'_, Self>,
        py: Python<'_>,
        query_vector: Bound<'_, PyAny>,
        groups: Bound<'_, PyAny>,
        top_k: Py<PyAny>,
        min_score: Option<&Bound<'_, PyAny>>,
        max_candidates: Py<PyAny>,
    ) -> PyResult<Vec<Py<PyDict>>> {
        let (_request, db) = database_read(slf)?;
        let config = candidate_config(top_k.bind(py), min_score, max_candidates.bind(py))?;
        let mut references = 0;
        let groups = candidate_sequence(
            &groups,
            "groups",
            &mut 0,
            |total| config.validate_counts(total, 0),
            |value, field| candidate_group(value, field, &config, &mut references),
        )?;
        let hits = dispatch!(db, inner => with_query(py, &query_vector, inner.dim(), |query| {
            inner.search_grouped_candidates(query, &groups, &config)
        }))?;
        hits.into_iter()
            .map(|hit| {
                let result = candidate_hit(py, hit.node_id, hit.score)?;
                result.set_item("group_id", hit.group_id)?;
                Ok(result.unbind())
            })
            .collect()
    }
}
