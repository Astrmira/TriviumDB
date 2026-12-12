//! 候选检索只转换输入与轻量结果，预算、去重、打分和排序由内核统一执行。

use super::arguments::{
    argument_object, array_items, node_id_to_js, parse_safe_usize, read_id, read_number,
    read_string,
};
use super::database::{DbBackend, TriviumDB};
use super::errors::{argument_input_error, to_napi_error};
use super::vectors::Batch;
use crate::sdk::field_member;
use crate::{CandidateGroup, CandidateSearchConfig};
use napi::{Env, JsObject, JsUnknown, ValueType};
use napi_derive::napi;

#[napi(object)]
pub struct JsCandidateHit {
    pub node_id: f64,
    pub score: f64,
}

#[napi(object)]
pub struct JsGroupedCandidateHit {
    pub group_id: f64,
    pub node_id: f64,
    pub score: f64,
}

fn checked_object(
    env: Env,
    value: JsUnknown,
    path: &str,
    allowed: &[&str],
) -> napi::Result<JsObject> {
    let object = argument_object(env, value, path, None)?;
    let prototype: JsUnknown = object.get_prototype()?;
    if prototype.get_type()? != ValueType::Null
        && !env.strict_equals(
            prototype,
            env.create_object()?.get_prototype::<JsUnknown>()?,
        )?
    {
        return Err(argument_input_error(
            env,
            path,
            "参数必须是普通对象 (Expected a plain object)",
            None,
        ));
    }
    let keys = object.get_all_property_names(
        napi::KeyCollectionMode::OwnOnly,
        napi::KeyFilter::AllProperties,
        napi::KeyConversion::NumbersToStrings,
    )?;
    for index in 0..keys.get_array_length()? {
        let key = read_string(env, keys.get_element(index)?, path)?;
        if !allowed.contains(&key.as_str()) {
            return Err(argument_input_error(
                env,
                &field_member(path, &key),
                "候选检索包含未知字段 (Unknown candidate search field)",
                None,
            ));
        }
    }
    Ok(object)
}

fn read_config(env: Env, value: JsUnknown) -> napi::Result<CandidateSearchConfig> {
    let mut config = CandidateSearchConfig::default();
    if value.get_type()? == ValueType::Undefined {
        return Ok(config);
    }
    let object = checked_object(env, value, "config", &["topK", "minScore", "maxCandidates"])?;
    for (name, target) in [
        ("topK", &mut config.top_k),
        ("maxCandidates", &mut config.max_candidates),
    ] {
        if object.has_own_property(name)? {
            let value = object.get_named_property::<JsUnknown>(name)?;
            if value.get_type()? != ValueType::Undefined {
                *target = parse_safe_usize(env, read_number(env, value, name)?, name)?;
            }
        }
    }
    if object.has_own_property("minScore")? {
        let value = object.get_named_property::<JsUnknown>("minScore")?;
        if !matches!(value.get_type()?, ValueType::Null | ValueType::Undefined) {
            config.min_score = Some(read_number(env, value, "minScore")? as f32);
        }
    }
    config
        .validate_counts(0, 0)
        .map_err(|e| to_napi_error(env, e))?;
    Ok(config)
}

fn read_ids(
    env: Env,
    value: JsUnknown,
    path: &str,
    config: &CandidateSearchConfig,
    total: &mut usize,
) -> napi::Result<Vec<u64>> {
    array_items(
        env,
        value,
        path,
        None,
        |length| {
            // 读取元素或为其分配缓冲前核对原始引用数，重复 ID 同样计入。
            *total = total.saturating_add(length);
            config
                .validate_counts(0, *total)
                .map_err(|e| to_napi_error(env, e))
        },
        |item, index| {
            crate::request::check_current().map_err(|e| to_napi_error(env, e))?;
            let field = field_member(path, &index.to_string());
            read_id(env, item, &field)
        },
    )
}

fn read_groups(
    env: Env,
    value: JsUnknown,
    config: &CandidateSearchConfig,
) -> napi::Result<Vec<CandidateGroup>> {
    let mut total = 0;
    array_items(
        env,
        value,
        "groups",
        None,
        |length| {
            config
                .validate_counts(length, 0)
                .map_err(|e| to_napi_error(env, e))
        },
        |item, index| {
            crate::request::check_current().map_err(|e| to_napi_error(env, e))?;
            let path = field_member("groups", &index.to_string());
            let group = checked_object(env, item, &path, &["groupId", "ids"])?;
            let required = |name: &str| {
                if !group.has_own_property(name)? {
                    return Err(argument_input_error(
                        env,
                        &field_member(&path, name),
                        "候选组缺少必需字段 (Required candidate group field missing)",
                        None,
                    ));
                }
                group.get_named_property::<JsUnknown>(name)
            };
            Ok(CandidateGroup {
                group_id: read_id(env, required("groupId")?, &field_member(&path, "groupId"))?,
                ids: read_ids(
                    env,
                    required("ids")?,
                    &field_member(&path, "ids"),
                    config,
                    &mut total,
                )?,
            })
        },
    )
}

// read_query 对普通数组包装一行，对类型化数组则在复制前要求恰好一行。
macro_rules! candidate_hits {
    ($this:expr, $env:expr, $vector:expr, $method:ident, $input:expr, $config:expr) => {{
        let query = Batch::read_query($env, $vector, $this.dim() as usize, &$this.dtype)?;
        let convert = |error| to_napi_error($env, error);
        match &$this.inner {
            DbBackend::F32(db) => {
                db.$method(&query.into_f32().map_err(convert)?[0], &$input, &$config)
            }
            DbBackend::F16(db) => {
                db.$method(&query.into_half().map_err(convert)?[0], &$input, &$config)
            }
            DbBackend::U64(db) => db.$method(
                &query.into_u64("queryVector").map_err(convert)?[0],
                &$input,
                &$config,
            ),
        }
        .map_err(convert)?
    }};
}

#[napi]
impl TriviumDB {
    #[napi]
    pub fn search_candidates(
        &self,
        env: Env,
        query_vector: JsUnknown,
        ids: JsUnknown,
        config: JsUnknown,
    ) -> napi::Result<Vec<JsCandidateHit>> {
        let config = read_config(env, config)?;
        let ids = read_ids(env, ids, "ids", &config, &mut 0)?;
        candidate_hits!(self, env, query_vector, search_candidates, ids, config)
            .into_iter()
            .map(|hit| {
                Ok(JsCandidateHit {
                    node_id: node_id_to_js(env, hit.node_id)?,
                    score: f64::from(hit.score),
                })
            })
            .collect()
    }

    #[napi]
    pub fn search_grouped_candidates(
        &self,
        env: Env,
        query_vector: JsUnknown,
        groups: JsUnknown,
        config: JsUnknown,
    ) -> napi::Result<Vec<JsGroupedCandidateHit>> {
        let config = read_config(env, config)?;
        let groups = read_groups(env, groups, &config)?;
        candidate_hits!(
            self,
            env,
            query_vector,
            search_grouped_candidates,
            groups,
            config
        )
        .into_iter()
        .map(|hit| {
            Ok(JsGroupedCandidateHit {
                group_id: node_id_to_js(env, hit.group_id)?,
                node_id: node_id_to_js(env, hit.node_id)?,
                score: f64::from(hit.score),
            })
        })
        .collect()
    }
}
