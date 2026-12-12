//! 文档JSON适配。来源、位置、事务和修订判定由存储内核提供。

use crate::document::{
    DocumentContextQuery, DocumentHybridOptions, DocumentReference, DocumentSearchQuery,
    DocumentVectorOptions, DocumentWrite,
};
use crate::{Database, Result, TriviumError, VectorType};
use serde::{Deserialize, Serialize, de::DeserializeOwned};

#[derive(Deserialize)]
#[serde(
    tag = "operation",
    rename_all = "snake_case",
    deny_unknown_fields,
    bound = ""
)]
enum Command<T: VectorType> {
    Parse {
        input: crate::document::parsing::DocumentParseInput,
    },
    PutParsed {
        document: crate::document::ParsedDocumentWrite<T>,
        expected_revision: Option<String>,
    },
    Ingest {
        input: crate::document::parsing::DocumentParseInput,
        root: crate::document::DocumentNode<T>,
        #[serde(default)]
        representations: Vec<crate::document::DocumentRepresentation<T>>,
        expected_revision: Option<String>,
    },
    BeginUpload {
        upload: crate::document::DocumentUploadBegin<T>,
    },
    AppendUpload {
        upload_id: String,
        batch: crate::document::DocumentUploadBatch<T>,
    },
    UploadStatus {
        upload_id: String,
    },
    ListUploads {
        document_id: Option<String>,
    },
    PublishUpload {
        upload_id: String,
    },
    AbortUpload {
        upload_id: String,
    },
    Put {
        document: DocumentWrite<T>,
        expected_revision: Option<String>,
    },
    Get {
        document_id: String,
    },
    Search {
        query: DocumentSearchQuery,
    },
    SearchVector {
        query: DocumentSearchQuery,
        #[serde(with = "crate::document::vector_values")]
        vector: Vec<T>,
        #[serde(default)]
        options: DocumentVectorOptions,
        #[serde(default)]
        pelorus: bool,
    },
    SearchHybrid {
        query: DocumentSearchQuery,
        #[serde(with = "crate::document::vector_values")]
        vector: Vec<T>,
        #[serde(default)]
        options: DocumentHybridOptions,
        #[serde(default)]
        pelorus: bool,
    },
    Context {
        query: DocumentContextQuery,
    },
    ClearIndex,
    Resolve {
        reference: DocumentReference,
    },
    Delete {
        document_id: String,
        expected_revision: String,
    },
}

/// 三端共享JSON入口。所有NodeId以规范十进制字符串表示。
pub fn request<T: VectorType + Serialize + DeserializeOwned>(
    db: &mut Database<T>,
    request_json: &str,
) -> Result<String> {
    db.check_request_admission()?;
    crate::request::check_current()?;
    let _request_workspace = db.reserve_request_workspace(request_json.len().saturating_mul(64))?;
    #[derive(Deserialize)]
    struct Header {
        operation: String,
    }
    // 命令、文档、块数组、块对象、节点对象共五层，业务 Payload 独立校验。
    const ENVELOPE_DEPTH: usize = 5;
    // 先读取操作名以保留写入准入与错误回执；具体字段随后按业务深度解码。
    let header: Header = serde_json::from_str(request_json).map_err(|error| {
        crate::document::invalid(
            "request_json",
            &format!("文档请求JSON无效 (Invalid document request JSON): {error}"),
        )
    })?;
    let is_write = matches!(
        header.operation.as_str(),
        "put"
            | "delete"
            | "put_parsed"
            | "ingest"
            | "begin_upload"
            | "append_upload"
            | "publish_upload"
            | "abort_upload"
    );
    if is_write {
        db.check_transaction_admission().map_err(|error| {
            error.with_write_info(crate::error::WriteErrorInfo::MAINTENANCE_ADMISSION)
        })?;
    }
    let result = (|| {
        if is_write || matches!(header.operation.as_str(), "search_vector" | "search_hybrid") {
            let value: serde_json::Value = if is_write {
                decode_document_write(request_json.as_bytes(), ENVELOPE_DEPTH)
            } else {
                crate::storage::payload_store::decode_envelope(
                    request_json.as_bytes(),
                    ENVELOPE_DEPTH,
                )
            }
            .map_err(|error| {
                crate::document::invalid(
                    "request_json",
                    &format!("文档请求JSON无效 (Invalid document request JSON): {error}"),
                )
            })?;
            for path in [
                "/vector",
                "/document/root/vector",
                "/root/vector",
                "/upload/root/vector",
            ] {
                if let Some(vector) = value.pointer(path) {
                    validate_vector::<T>(vector, path)?;
                }
            }
            for path in [
                "/document/blocks",
                "/batch/blocks",
                "/document/representations",
                "/representations",
            ] {
                if let Some(blocks) = value.pointer(path).and_then(serde_json::Value::as_array) {
                    for (index, block) in blocks.iter().enumerate() {
                        if let Some(vector) = block.pointer("/node/vector") {
                            validate_vector::<T>(vector, &format!("{path}/{index}/node/vector"))?;
                        }
                    }
                }
            }
        }
        let command: Command<T> =
            crate::storage::payload_store::decode_envelope(request_json.as_bytes(), ENVELOPE_DEPTH)
                .map_err(|error| {
                    TriviumError::InvalidInput(format!(
                        "文档请求JSON无效 (Invalid document request JSON): {error}"
                    ))
                    .at_field("request_json")
                })?;
        match command {
            Command::Parse { input } => encode(db, &db.parse_document(&input)?),
            Command::PutParsed {
                document,
                expected_revision,
            } => {
                let result = db
                    .put_parsed_document(document, expected_revision.as_deref())
                    .map_err(super::errors::direct_write_error)?;
                encode(db, &result).map_err(|error| error.with_write_info(db.response_write_info()))
            }
            Command::Ingest {
                input,
                root,
                representations,
                expected_revision,
            } => {
                let result = db
                    .ingest_document(&input, root, representations, expected_revision.as_deref())
                    .map_err(super::errors::direct_write_error)?;
                encode(db, &result).map_err(|error| error.with_write_info(db.response_write_info()))
            }
            Command::BeginUpload { upload } => {
                let result = db
                    .begin_document_upload(upload)
                    .map_err(super::errors::direct_write_error)?;
                encode(db, &result).map_err(|error| error.with_write_info(db.response_write_info()))
            }
            Command::AppendUpload { upload_id, batch } => {
                let result = db
                    .append_document_upload(&upload_id, batch)
                    .map_err(super::errors::direct_write_error)?;
                encode(db, &result).map_err(|error| error.with_write_info(db.response_write_info()))
            }
            Command::UploadStatus { upload_id } => {
                encode(db, &db.document_upload_status(&upload_id)?)
            }
            Command::ListUploads { document_id } => encode(
                db,
                &db.list_document_uploads(
                    document_id
                        .as_deref()
                        .map(|id| crate::document::node_id(id, "document_id"))
                        .transpose()?,
                )?,
            ),
            Command::PublishUpload { upload_id } => {
                let result = db
                    .publish_document_upload(&upload_id)
                    .map_err(super::errors::direct_write_error)?;
                encode(db, &result).map_err(|error| error.with_write_info(db.response_write_info()))
            }
            Command::AbortUpload { upload_id } => {
                db.abort_document_upload(&upload_id)
                    .map_err(super::errors::direct_write_error)?;
                encode(db, &serde_json::json!({"aborted":true}))
                    .map_err(|error| error.with_write_info(db.response_write_info()))
            }

            Command::Put {
                document,
                expected_revision,
            } => {
                let result = db
                    .put_document(document, expected_revision.as_deref())
                    .map_err(super::errors::direct_write_error)?;
                encode(db, &result).map_err(|error| error.with_write_info(db.response_write_info()))
            }
            Command::Get { document_id } => encode(
                db,
                &db.get_document(crate::document::node_id(&document_id, "document_id")?)?,
            ),
            Command::Resolve { reference } => {
                encode(db, &db.resolve_document_reference(reference)?)
            }
            Command::Search { query } => encode(db, &db.search_documents(&query)?),
            Command::SearchVector {
                query,
                vector,
                options,
                pelorus,
            } => encode(
                db,
                &if pelorus {
                    db.search_documents_pelorus(&query, &vector, &options, None)?
                } else {
                    db.search_documents_vector(&query, &vector, &options)?
                },
            ),
            Command::SearchHybrid {
                query,
                vector,
                options,
                pelorus,
            } => encode(
                db,
                &if pelorus {
                    db.search_documents_pelorus(
                        &query,
                        &vector,
                        &options.vector,
                        Some(options.text_weight),
                    )?
                } else {
                    db.search_documents_hybrid(&query, &vector, &options)?
                },
            ),
            Command::Context { query } => encode(db, &db.document_context(&query)?),
            Command::ClearIndex => {
                db.clear_document_index()?;
                Ok("{\"cleared\":true}".into())
            }
            Command::Delete {
                document_id,
                expected_revision,
            } => {
                db.delete_document(
                    crate::document::node_id(&document_id, "document_id")?,
                    &expected_revision,
                )
                .map_err(super::errors::direct_write_error)?;
                Ok("{\"deleted\":true}".into())
            }
        }
    })();
    if is_write {
        result.map_err(|error| {
            error.with_write_info(crate::error::WriteErrorInfo {
                phase: crate::error::WritePhase::Validation,
                ..crate::error::WriteErrorInfo::MAINTENANCE_ADMISSION
            })
        })
    } else {
        result
    }
}

/// 在计算上传指纹前拒绝会被 serde_json 自动舍入的整数字面量。向量沿用各自 dtype 的边界。
fn decode_document_write(
    bytes: &[u8],
    envelope_depth: usize,
) -> serde_json::Result<serde_json::Value> {
    let mut payload_depth = None;
    crate::storage::payload_store::decode_checked_envelope(
        bytes,
        envelope_depth,
        |depth, delimiter, token| {
            if delimiter == b':' {
                // 键可能包含 Unicode 转义，每个 ASCII 字符最多编码为六个字节。
                if payload_depth.is_none()
                    && (token == br#""payload""#
                        || (token.len() <= 2 + 6 * "payload".len()
                            && token.contains(&b'\\')
                            && serde_json::from_slice::<String>(token)
                                .is_ok_and(|key| key == "payload")))
                {
                    payload_depth = Some(depth);
                }
            } else if let Some(parent) = payload_depth {
                // 最短的越界整数连同可选负号也有 20 字节。小数和指数交由浮点解码器处理。
                if token.len() >= 20
                    && matches!(token.first(), Some(b'-' | b'0'..=b'9'))
                    && !token.iter().any(|b| matches!(b, b'.' | b'e' | b'E'))
                    && !std::str::from_utf8(token)
                        .ok()
                        .and_then(|text| text.parse::<i128>().ok())
                        .is_some_and(|value| {
                            (i128::from(i64::MIN)..=i128::from(u64::MAX)).contains(&value)
                        })
                {
                    return Err(serde::de::Error::custom(
                        "JSON 整数超出 i64/u64 范围 (JSON integer exceeds i64/u64 range)",
                    ));
                }
                if depth == parent {
                    payload_depth = None;
                }
            }
            Ok(())
        },
    )
}

fn validate_vector<T: VectorType>(value: &serde_json::Value, field: &str) -> Result<()> {
    let values = value.as_array().ok_or_else(|| {
        crate::document::invalid(
            field,
            "文档向量须为数值数组 (Document vector must be a numeric array)",
        )
    })?;
    for (index, value) in values.iter().enumerate() {
        crate::request::check_current()?;
        let path = format!("{field}/{index}");
        let number = value.as_number().ok_or_else(|| {
            crate::document::invalid(
                &path,
                "向量分量须为数值 (Vector components must be numeric)",
            )
        })?;
        T::from_json_number(number).map_err(|error| error.at_field(&path))?;
    }
    Ok(())
}

fn encode<T: VectorType + Serialize + DeserializeOwned, V: Serialize>(
    db: &Database<T>,
    value: &V,
) -> Result<String> {
    crate::request::check_current()?;
    let bytes = crate::storage::payload_store::serialized_json_len(value)?;
    let _workspace = db.reserve_request_workspace(bytes)?;
    serde_json::to_string(value).map_err(|error| {
        TriviumError::InvalidInput(format!(
            "文档响应编码失败 (Document response encoding failed): {error}"
        ))
    })
}
