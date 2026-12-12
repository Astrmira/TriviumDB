//! 用发布版及冻结前源码生成的独立制品核对文档结构升级与确认语义。
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::path::Path;
use triviumdb::database::{Config, StorageMode};
use triviumdb::{ConsoleSession, Database};
use triviumdb_migrate::Options;

#[path = "../../../tests/support/files.rs"]
mod physical_files;
use physical_files::files;

#[test]
fn schema_one_migrates_to_current_without_changing_document_or_receipt_identity() {
    check_fixture("document_schema1", 13);
}

#[test]
fn format_fourteen_container_migrates_with_document_identity_and_confirmed_receipt() {
    check_fixture("pre_externalization_format14", 14);
}

#[test]
fn 满额候选与已发布归档可由来源后端导出并由当前内核恢复() {
    use legacy::database::migration_conversion::{ConversionError, export};
    use triviumdb::database::inspection::transfer;
    // 直接调用来源后端，覆盖旧格式共用的归档解码，不修改冻结样本的版本号或校验和。
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("source.tdb");
    let path = path.to_str().unwrap();
    let mut db = Database::<f32>::open(path, 2).unwrap();
    let digest = format!("sha256:{:x}", Sha256::digest(b"abc"));
    for id in (1..=129).rev() {
        let upload_id = format!("00000000-0000-4000-8000-{id:012}");
        let begin = json!({"operation":"begin_upload","upload":{"upload_id":upload_id,"source_id":"abc","source_revision":"1","parser_id":"plain","content_hash":digest,"root":{"id":id.to_string(),"vector":[1,0]}}});
        triviumdb::sdk::documents::request(&mut db, &begin.to_string()).unwrap();
        if id == 129 {
            let append = json!({"operation":"append_upload","upload_id":upload_id,"batch":{"sequence":0,"content":"abc"}});
            triviumdb::sdk::documents::request(&mut db, &append.to_string()).unwrap();
            db.publish_document_upload(&upload_id).unwrap();
        }
    }
    let statuses = db.list_document_uploads(None).unwrap();
    assert_eq!(statuses.len(), 129);
    db.close().unwrap();
    let facts = tempfile::tempdir().unwrap();
    let memory = 128 * 1024 * 1024;
    export::<f32>(path, 2, memory, facts.path())
        .map_err(|error| match error {
            ConversionError::Source(error) => error.to_string(),
            ConversionError::Target(error) => error.to_string(),
        })
        .unwrap();
    let target = root.path().join("restored.tdb");
    let target = target.to_str().unwrap();
    transfer::restore::<f32>(facts.path(), target, StorageMode::Mmap, memory).unwrap();
    let mut db = Database::<f32>::open(target, 2).unwrap();
    assert_eq!(db.list_document_uploads(None).unwrap(), statuses);
    assert_eq!(db.all_node_ids().unwrap(), [129]);
    assert_eq!(db.get_document(129).unwrap().unwrap().content, "abc");
    db.close().unwrap();
}

fn check_fixture(family: &str, source_format: u16) {
    let fixtures = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures")
        .join(family);
    let manifest: Value =
        serde_json::from_slice(&std::fs::read(fixtures.join("manifest.json")).unwrap()).unwrap();
    for storage in ["rom", "mmap"] {
        let root = tempfile::tempdir().unwrap();
        let source = root.path().join("source");
        std::fs::create_dir(&source).unwrap();
        for entry in std::fs::read_dir(fixtures.join(storage)).unwrap() {
            let entry = entry.unwrap();
            let bytes = std::fs::read(entry.path()).unwrap();
            assert_eq!(
                format!("{:x}", Sha256::digest(&bytes)),
                manifest["files"][format!("{storage}/{}", entry.file_name().to_str().unwrap())]["sha256"]
            );
            std::fs::write(source.join(entry.file_name()), bytes).unwrap();
        }
        std::fs::write(source.join("sample.tdb.lock"), []).unwrap();
        let before = files(&source);
        let mut expected: Value =
            serde_json::from_slice(&std::fs::read(source.join("expected.json")).unwrap()).unwrap();
        assert_eq!(expected["snapshot"]["schema_version"], 1);
        expected["snapshot"]["schema_version"] = json!(2);
        expected["root"]["_tdb_document"]["schema_version"] = json!(2);
        expected["fragment"]["_tdb_document"]["schema_version"] = json!(2);
        let options = Options {
            source: source.join("sample.tdb"),
            source_dtype: None,
            destination: root.path().join("target"),
            check: false,
            mmap: storage == "mmap",
            memory_bytes: 128 * 1024 * 1024,
            max_source_bytes: 1024 * 1024,
            max_work_bytes: 2048 * 1024 * 1024,
        };
        let report = triviumdb_migrate::run(&options).unwrap();
        assert_eq!(report.source_format, source_format);
        assert_eq!(report.target_format, 15);
        let retry = triviumdb_migrate::run(&options).unwrap();
        assert_eq!(retry.facts, report.facts);
        assert!(retry.reused);
        for _ in 0..2 {
            let mut db = Database::<f32>::open_with_config(
                report.database.to_str().unwrap(),
                Config {
                    dim: 2,
                    load_text_index: true,
                    auto_build_quiver: false,
                    storage_mode: if storage == "mmap" {
                        StorageMode::Mmap
                    } else {
                        StorageMode::Rom
                    },
                    ..Default::default()
                },
            )
            .unwrap();
            assert_eq!(db.all_node_ids().unwrap(), [7, 8, 9]);
            assert_eq!(
                serde_json::to_value(db.get_document(7).unwrap().unwrap()).unwrap(),
                expected["snapshot"]
            );
            assert_eq!(db.get_payload(7).unwrap().unwrap(), expected["root"]);
            assert_eq!(db.get_payload(8).unwrap().unwrap(), expected["fragment"]);
            assert_eq!(
                serde_json::to_value(db.get_edges(7).unwrap()).unwrap(),
                expected["edges"]
            );
            assert_eq!(db.get(7).unwrap().unwrap().vector, [1., 0.]);
            assert_eq!(db.get(8).unwrap().unwrap().vector, [0., 1.]);
            for (query, id) in [
                ("TEXT AC \"结构锚点\" TOP 10 AS n RETURN n", 8),
                ("TEXT BM25 \"alpha\" TOP 10 AS n RETURN n", 7),
            ] {
                assert_eq!(
                    db.tql_nodes(query)
                        .unwrap()
                        .iter()
                        .map(|row| row["n"].id)
                        .collect::<Vec<_>>(),
                    [id]
                );
            }
            let session = ConsoleSession::from_json(r#"{"readOnly":false}"#).unwrap();
            let response: Value = serde_json::from_str(
                &db.console_request(
                    &session,
                    &json!({
                        "version":1,"requestId":"retry","command":expected["command"]
                    })
                    .to_string(),
                )
                .unwrap(),
            )
            .unwrap();
            let mut acknowledgement = expected["acknowledged"].clone();
            acknowledgement["replayed"] = json!(true);
            assert_eq!(response["data"], acknowledgement);
            assert_eq!(db.get_payload(9).unwrap(), Some(json!({"state":"after"})));
            assert_eq!(
                db.insert(&[1., 0.], json!({"code":"root"}))
                    .unwrap_err()
                    .code(),
                "TDB_UNIQUE_CONSTRAINT"
            );
            db.close().unwrap();
        }
        assert_eq!(files(&source), before);
    }
}
