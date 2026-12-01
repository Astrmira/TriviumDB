//! 真实 CLI 验证 JSONL 的数值精度、原子提交、完整边及源文件保护。

use assert_cmd::Command;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::path::Path;
use tempfile::TempDir;
use triviumdb::database::{AccessMode, Config, StorageMode};
use triviumdb::{Database, VectorType};

fn tdb() -> Command {
    let mut command = Command::cargo_bin("tdb").unwrap();
    command.args(["--color", "never"]);
    command
}

fn files(path: &Path) -> BTreeMap<String, Vec<u8>> {
    let name = path.file_name().unwrap().to_str().unwrap();
    std::fs::read_dir(path.parent().unwrap())
        .unwrap()
        .map(|entry| entry.unwrap())
        .filter(|entry| entry.file_type().unwrap().is_file())
        .filter_map(|entry| {
            let file_name = entry.file_name().into_string().unwrap();
            let suffix = file_name.strip_prefix(name)?;
            if suffix == ".lock" {
                return None;
            }
            Some((suffix.to_owned(), std::fs::read(entry.path()).unwrap()))
        })
        .collect()
}

#[test]
fn 缺失的维护来源不会创建文件且重复边按身份计入回执() {
    use triviumdb::database::inspection::transfer;
    let root = TempDir::new().unwrap();
    let missing = root.path().join("missing.tdb");
    let missing = missing.to_str().unwrap();
    tdb()
        .args(["compact", missing, "--dim", "1"])
        .assert()
        .failure();
    tdb()
        .args(["import", missing, "missing.jsonl", "--dim", "1"])
        .current_dir(root.path())
        .assert()
        .failure();
    assert_eq!(
        transfer::export_current::<f32>(missing, 1, 0, root.path())
            .unwrap_err()
            .code(),
        "TDB_IO"
    );
    assert_eq!(std::fs::read_dir(root.path()).unwrap().count(), 0);
    let input = root.path().join("edges.jsonl");
    let record = json!({"id":1,"vector":[1.0],"edges":[{"target":1,"label":"r","weight":1.0,"graph_id":null},{"target":1,"label":"r","weight":2.0}]});
    std::fs::write(&input, record.to_string()).unwrap();
    let result = tdb()
        .args(["import", missing, input.to_str().unwrap(), "--dim", "1"])
        .assert()
        .success();
    let receipt = String::from_utf8_lossy(&result.get_output().stdout);
    assert!(receipt.contains("1 条边（处理 2 条边记录）"), "{receipt}");
    let db = Database::<f32>::open_read_only(missing, 1).unwrap();
    let edges = db.get(1).unwrap().unwrap().edges;
    assert_eq!(edges.len(), 1);
    assert_eq!(
        (edges[0].target_id, edges[0].label.as_str(), edges[0].weight),
        (1, "r", 2.)
    );
}

fn roundtrip<T: VectorType + serde::Serialize + serde::de::DeserializeOwned>(
    dtype: &str,
    vector: &[T],
    expected_json: Value,
) {
    for mode in [StorageMode::Rom, StorageMode::Mmap] {
        let root = TempDir::new().unwrap();
        let source = root.path().join("source.tdb");
        let target = root.path().join("target.tdb");
        let output = root.path().join("dump.jsonl");
        let cfg = Config {
            dim: vector.len(),
            storage_mode: mode,
            auto_build_quiver: false,
            ..Default::default()
        };
        let payload = json!({"nested":[1,null,{"value":u64::MAX}],"text":"原始内容"});
        let metadata = json!({"rank":7,"source":"manual","nested":[null,u64::MAX]});
        let mut db = Database::<T>::open_with_config(source.to_str().unwrap(), cfg).unwrap();
        db.insert_with_id(7, vector, payload.clone()).unwrap();
        db.insert_with_id(9, vector, Value::Null).unwrap();
        db.upsert_edge(7, 9, "rel", 0.5, metadata.clone()).unwrap();
        db.close().unwrap();
        std::fs::write(&output, "旧导出内容").unwrap();
        tdb()
            .args([
                "export",
                source.to_str().unwrap(),
                output.to_str().unwrap(),
                "--dtype",
                dtype,
            ])
            .assert()
            .success();
        let records = std::fs::read_to_string(&output)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(
            records,
            vec![
                json!({"id":7,"vector":expected_json,"payload":payload,"edges":[{"target":9,"label":"rel","weight":0.5,"metadata":metadata}]}),
                json!({"id":9,"vector":expected_json,"payload":null,"edges":[]}),
            ]
        );
        tdb()
            .args([
                "import",
                target.to_str().unwrap(),
                output.to_str().unwrap(),
                "--dtype",
                dtype,
                "--dim",
                &vector.len().to_string(),
            ])
            .assert()
            .success();
        let mut restored =
            Database::<T>::open_read_only(target.to_str().unwrap(), vector.len()).unwrap();
        assert_eq!(restored.all_node_ids().unwrap(), [7, 9]);
        let first = restored.get(7).unwrap().unwrap();
        assert_eq!(first.vector, vector);
        assert_eq!(first.payload, payload);
        assert_eq!(
            serde_json::to_value(first.edges).unwrap(),
            json!([{"target_id":9,"label":"rel","weight":0.5,"metadata":metadata}])
        );
        let second = restored.get(9).unwrap().unwrap();
        assert_eq!(second.vector, vector);
        assert_eq!(second.payload, Value::Null);
        assert!(second.edges.is_empty());
        restored.close().unwrap();
    }
}

#[test]
fn 深层事实在导入导出和离线迁移后完整保留() {
    use triviumdb::database::inspection::transfer;
    let root = TempDir::new().unwrap();
    let path = |name| root.path().join(name).to_str().unwrap().to_owned();
    let (source, imported, restored, dump) = (
        path("source.tdb"),
        path("imported.tdb"),
        path("restored.tdb"),
        path("dump.jsonl"),
    );
    let facts = root.path().join("facts");
    std::fs::create_dir(&facts).unwrap();
    let nested = (0..127).fold(json!("叶"), |child, level| {
        if level % 2 == 0 {
            Value::Array(vec![child])
        } else {
            Value::Object(serde_json::Map::from_iter([("k".into(), child)]))
        }
    });
    let mut db = Database::<f32>::open(&source, 1).unwrap();
    db.insert_with_id(1, &[1.], nested.clone()).unwrap();
    db.upsert_edge(1, 1, "rel", 0.5, nested.clone()).unwrap();
    db.close().unwrap();
    tdb().args(["export", &source, &dump]).assert().success();
    tdb()
        .args(["import", &imported, &dump, "--dim", "1"])
        .assert()
        .success();
    let fingerprint = transfer::export_current::<f32>(&source, 1, 0, &facts).unwrap();
    assert_eq!(
        transfer::restore::<f32>(&facts, &restored, StorageMode::Mmap, 0).unwrap(),
        fingerprint
    );
    for file in [&imported, &restored] {
        let db = Database::<f32>::open_read_only(file, 1).unwrap();
        let node = db.get(1).unwrap().unwrap();
        assert_eq!(node.payload, nested);
        assert_eq!(node.edges.len(), 1);
        assert_eq!(node.edges[0].metadata, nested);
        assert_eq!(
            (
                node.edges[0].target_id,
                node.edges[0].label.as_str(),
                node.edges[0].weight
            ),
            (1, "rel", 0.5)
        );
    }
    for positional in [
        r#"[5,[0],{},[]]"#,
        r#"{"id":5,"vector":[0],"edges":[[1,"edge",1,null]]}"#,
    ] {
        std::fs::write(&dump, positional).unwrap();
        tdb()
            .args(["import", &imported, &dump, "--dim", "1"])
            .assert()
            .failure();
    }
    // 再增加一层时应整批拒绝，可写入的前一条也不能提交。
    let too_deep = format!("[{}]", serde_json::to_string(&nested).unwrap());
    let invalid = format!(
        r#"{{"vector":[0]}}
{{"vector":[0],"edges":[{{"target":1,"metadata":{too_deep}}}]}}"#
    );
    std::fs::write(&dump, invalid).unwrap();
    tdb()
        .args(["import", &imported, &dump, "--dim", "1"])
        .assert()
        .failure();
    assert_eq!(
        Database::<f32>::open_read_only(&imported, 1)
            .unwrap()
            .all_node_ids()
            .unwrap(),
        [1]
    );
}

#[test]
fn u64_jsonl往返保留全部整数位模式与边元数据() {
    let vector = [0, 16_777_217, 9_007_199_254_740_993, u64::MAX - 1, u64::MAX];
    roundtrip("u64", &vector, json!(vector));
}

#[test]
fn 跨库导入归档指针整批拒绝并保留原文档检索() {
    use triviumdb::document::{
        DocumentNode, DocumentSearchLevel, DocumentSearchQuery, parsing::DocumentParseInput,
    };
    let root = TempDir::new().unwrap();
    let path = |name| root.path().join(name).to_str().unwrap().to_owned();
    let (source, target, dump) = (path("source.tdb"), path("target.tdb"), path("data.jsonl"));
    for (file, id, content) in [
        (&source, 3, "exported archive"),
        (&target, 2, "independent original"),
    ] {
        let mut db = Database::<f32>::open(file, 1).unwrap();
        if id == 3 {
            db.insert_with_id(1, &[1.], json!({"ordinary":true}))
                .unwrap();
        }
        let input = DocumentParseInput {
            source_id: "source.txt".into(),
            source_revision: "1".into(),
            content: content.into(),
            format: Default::default(),
            media_type: None,
            config: Default::default(),
        };
        db.ingest_document(
            &input,
            DocumentNode {
                id,
                vector: vec![1.],
                payload: Default::default(),
            },
            vec![],
            None,
        )
        .unwrap();
        db.close().unwrap();
    }
    // 独立构造旧 JSONL，既验证导入拒绝，也验证导出失败保留已有目标。
    let old_dump = b"{\"id\":1,\"vector\":[1],\"payload\":{}}\n{\"id\":3,\"vector\":[1],\"payload\":{\"_tdb_document\":{}}}\n";
    std::fs::write(&dump, old_dump).unwrap();
    let export = tdb()
        .args(["--format=json", "export", &source, &dump])
        .output()
        .unwrap();
    assert_eq!(export.status.code(), Some(1));
    let error: Value = serde_json::from_slice(&export.stderr).unwrap();
    assert_eq!(error["code"], "TDB_INVALID_INPUT");
    assert_eq!(std::fs::read(&dump).unwrap(), old_dump);
    let before = files(Path::new(&target));
    let output = tdb()
        .args(["--format=json", "import", &target, &dump])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1));
    let error: Value = serde_json::from_slice(&output.stderr).unwrap();
    assert_eq!(error["code"], "TDB_INVALID_INPUT");
    assert_eq!(files(Path::new(&target)), before);
    let db = Database::<f32>::open_read_only(&target, 1).unwrap();
    assert_eq!(db.all_node_ids().unwrap(), [2]);
    assert_eq!(
        db.get_document(2).unwrap().unwrap().content,
        "independent original"
    );
    let query = DocumentSearchQuery {
        text: "independent".into(),
        level: DocumentSearchLevel::Document,
        document_ids: vec![2],
        ..Default::default()
    };
    let result = db.search_documents(&query).unwrap();
    assert_eq!(
        result
            .groups
            .iter()
            .map(|group| group.document_id)
            .collect::<Vec<_>>(),
        [2]
    );
}

#[test]
fn 浮点jsonl往返保留向量payload与边元数据() {
    roundtrip(
        "f32",
        &[1.0f32, -0.5, 0.25, 0.0],
        json!([1.0, -0.5, 0.25, 0.0]),
    );
    let vector = [
        half::f16::MAX,
        half::f16::from_f32(-0.5),
        half::f16::MIN_POSITIVE,
        half::f16::ZERO,
    ];
    roundtrip(
        "f16",
        &vector,
        json!([65504.0, -0.5, 0.00006103515625, 0.0]),
    );
}

#[test]
fn 自动编号与混合显式编号保留前向边及删除后的编号水位() {
    let root = TempDir::new().unwrap();
    let path = root.path().join("target.tdb");
    let input = root.path().join("input.jsonl");
    let mut db = Database::<f32>::open(path.to_str().unwrap(), 2).unwrap();
    db.insert_with_id(9, &[0.0, 1.0], json!({"existing":true}))
        .unwrap();
    db.insert_with_id(50, &[0.0, 0.0], Value::Null).unwrap();
    db.delete(50).unwrap();
    db.close().unwrap();
    let metadata = json!({"rank":7,"source":"manual"});
    let records = [
        json!({"vector":[1,0],"payload":{"row":0},"edges":[{"target":200,"label":"future","weight":0.5,"metadata":metadata},{"target":51,"label":"self"}]}),
        json!({"id":200,"vector":[0,1],"payload":{"row":1}}),
        json!({"vector":[1,1],"payload":{"row":2},"edges":[{"target":9,"label":"existing"}]}),
        json!({"id":1,"vector":[0,0],"payload":{"row":3}}),
    ];
    std::fs::write(
        &input,
        records
            .iter()
            .map(Value::to_string)
            .collect::<Vec<_>>()
            .join("\n"),
    )
    .unwrap();
    tdb()
        .args(["import", path.to_str().unwrap(), input.to_str().unwrap()])
        .assert()
        .success();
    let mut db = Database::<f32>::open(path.to_str().unwrap(), 2).unwrap();
    assert_eq!(db.all_node_ids().unwrap(), [1, 9, 51, 200, 201]);
    for (id, row, vector) in [
        (51, 0, vec![1.0, 0.0]),
        (200, 1, vec![0.0, 1.0]),
        (201, 2, vec![1.0, 1.0]),
        (1, 3, vec![0.0, 0.0]),
    ] {
        let node = db.get(id).unwrap().unwrap();
        assert_eq!(node.vector, vector);
        assert_eq!(node.payload, json!({"row":row}));
    }
    let mut edges = db.get_edges(51).unwrap();
    edges.sort_by_key(|edge| edge.target_id);
    assert_eq!(
        serde_json::to_value(edges).unwrap(),
        json!([
            {"target_id":51,"label":"self","weight":1.0,"metadata":null},
            {"target_id":200,"label":"future","weight":0.5,"metadata":metadata},
        ])
    );
    assert_eq!(
        serde_json::to_value(db.get_edges(201).unwrap()).unwrap(),
        json!([{"target_id":9,"label":"existing","weight":1.0,"metadata":null}])
    );
    assert_eq!(db.insert(&[1.0, 0.0], Value::Null).unwrap(), 202);
    db.close().unwrap();
}

#[test]
fn 导入预检失败保持节点边与全部持久化文件() {
    let root = TempDir::new().unwrap();
    let path = root.path().join("atomic.tdb");
    let input = root.path().join("input.jsonl");
    let mut db = Database::<f32>::open(path.to_str().unwrap(), 2).unwrap();
    db.insert_with_id(9, &[0.0, 1.0], json!({"existing":true}))
        .unwrap();
    db.upsert_edge(9, 9, "keep", 0.5, json!({"fact":7}))
        .unwrap();
    db.close().unwrap();
    let before = files(&path);
    for (records, code) in [
        (
            vec![
                json!({"id":1,"vector":[1,0]}),
                json!({"id":2,"vector":[1,0,0]}),
            ],
            "TDB_DIMENSION_MISMATCH",
        ),
        (
            vec![
                json!({"id":1,"vector":[1,0]}),
                json!({"id":1,"vector":[1,0]}),
            ],
            "TDB_NODE_ALREADY_EXISTS",
        ),
        (
            vec![
                json!({"id":1,"vector":[1,0]}),
                json!({"id":9,"vector":[1,0]}),
            ],
            "TDB_NODE_ALREADY_EXISTS",
        ),
        (
            vec![
                json!({"id":1,"vector":[1,0]}),
                json!({"id":2,"vector":[0,1],"edges":[{"target":1,"graph_id":"sales"}]}),
            ],
            "TDB_INVALID_INPUT",
        ),
        (
            vec![json!({"vector":[1,0],"edges":[{"target":999,"label":"missing"}]})],
            "TDB_NODE_NOT_FOUND",
        ),
    ] {
        std::fs::write(
            &input,
            records
                .iter()
                .map(Value::to_string)
                .collect::<Vec<_>>()
                .join("\n"),
        )
        .unwrap();
        let output = tdb()
            .args([
                "--format=json",
                "import",
                path.to_str().unwrap(),
                input.to_str().unwrap(),
            ])
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(1));
        assert!(output.stdout.is_empty());
        let error: Value = serde_json::from_slice(&output.stderr).unwrap();
        assert_eq!(error["code"], code);
        if code == "TDB_INVALID_INPUT" {
            assert_eq!(error["target"]["field"], "edges[0].graph_id");
            assert!(error["message"].as_str().unwrap().contains("第 2 行"));
        }
        assert_eq!(error["write"]["outcome"], "not_committed");
        assert_eq!(files(&path), before);
        let mut db = Database::<f32>::open_read_only(path.to_str().unwrap(), 2).unwrap();
        assert_eq!(db.all_node_ids().unwrap(), [9]);
        let node = db.get(9).unwrap().unwrap();
        assert_eq!(node.vector, [0.0, 1.0]);
        assert_eq!(node.payload, json!({"existing":true}));
        assert_eq!(
            serde_json::to_value(node.edges).unwrap(),
            json!([{"target_id":9,"label":"keep","weight":0.5,"metadata":{"fact":7}}])
        );
        db.close().unwrap();
    }
}

#[test]
fn 非法u64与f16分量拒绝整份导入() {
    let root = TempDir::new().unwrap();
    for (dtype, invalid) in [
        ("u64", "1.5"),
        ("u64", "-1"),
        ("u64", "18446744073709551616"),
        ("u64", "9007199254740993.0"),
        ("u64", "1e3"),
        ("f16", "70000"),
    ] {
        let path = root.path().join(format!("{dtype}-{invalid}.tdb"));
        let input = root.path().join("input.jsonl");
        std::fs::write(
            &input,
            format!("{{\"id\":1,\"vector\":[1,0]}}\n{{\"id\":2,\"vector\":[{invalid},0]}}\n"),
        )
        .unwrap();
        let output = tdb()
            .args([
                "--format=json",
                "import",
                path.to_str().unwrap(),
                input.to_str().unwrap(),
                "--dtype",
                dtype,
                "--dim",
                "2",
            ])
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(1));
        assert!(output.stdout.is_empty());
        assert_eq!(
            serde_json::from_slice::<Value>(&output.stderr).unwrap()["code"],
            "TDB_INVALID_VECTOR"
        );
        let records = root.path().join("rejected.jsonl");
        tdb()
            .args([
                "export",
                path.to_str().unwrap(),
                records.to_str().unwrap(),
                "--dtype",
                dtype,
                "--dim",
                "2",
            ])
            .assert()
            .success();
        assert_eq!(std::fs::read(records).unwrap(), b"");
    }
}

#[test]
fn 导出发布失败保留io错误类别与原有文件() {
    let root = TempDir::new().unwrap();
    let path = root.path().join("source.tdb");
    let output = root.path().join("destination");
    std::fs::create_dir(&output).unwrap();
    let kept = output.join("keep.bin");
    std::fs::write(&kept, b"original content").unwrap();
    let mut db = Database::<f32>::open(path.to_str().unwrap(), 2).unwrap();
    db.insert_with_id(1, &[1.0, 0.0], json!({"kept":true}))
        .unwrap();
    db.close().unwrap();
    let before = files(&path);
    let mut before_names = std::fs::read_dir(root.path())
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect::<Vec<_>>();
    before_names.sort();
    let rejected = tdb()
        .args([
            "--format=json",
            "export",
            path.to_str().unwrap(),
            output.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert_eq!(rejected.status.code(), Some(1));
    assert!(rejected.stdout.is_empty());
    assert_eq!(
        serde_json::from_slice::<Value>(&rejected.stderr).unwrap()["code"],
        "TDB_IO"
    );
    assert_eq!(std::fs::read(kept).unwrap(), b"original content");
    assert_eq!(files(&path), before);
    let mut after_names = std::fs::read_dir(root.path())
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect::<Vec<_>>();
    after_names.sort();
    assert_eq!(after_names, before_names);
}

#[test]
fn 导出保护所有制品名称族及文本硬链接并保留可检索正文() {
    let root = TempDir::new().unwrap();
    let path = root.path().join("source.tdb");
    let mut db = Database::<f32>::open(path.to_str().unwrap(), 2).unwrap();
    db.insert_with_id(1, &[1.0, 0.0], json!({"fact":"alpha"}))
        .unwrap();
    db.index_text(1, "alpha evidence").unwrap();
    db.close().unwrap();
    let read_config = Config {
        dim: 2,
        access_mode: AccessMode::ReadOnly,
        load_text_index: true,
        auto_build_quiver: false,
        ..Default::default()
    };
    let mut baseline =
        Database::<f32>::open_with_config(path.to_str().unwrap(), read_config).unwrap();
    let hits = baseline
        .tql("TEXT BM25 \"alpha\" TOP 1 AS h WITH h RETURN h.id AS id")
        .unwrap();
    assert_eq!(hits.len(), 1);
    assert!(matches!(
        hits[0]["id"],
        triviumdb::query::tql_executor::TqlValue::Int(1)
    ));
    baseline.close().unwrap();
    let before = files(&path);
    assert!(before.contains_key(".idx"));
    for suffix in [
        "",
        ".vec",
        ".wal",
        ".lock",
        ".flush_ok",
        ".text",
        ".text.meta",
        ".quiver",
        ".quiver.meta",
        ".pidx",
        ".gidx",
        ".idx",
        ".idx.tmp",
        ".manifest.json",
        ".pld.999",
        ".publish.0",
        ".text.tmp",
        ".tmp",
        ".qssd",
        ".qssd-generation",
    ] {
        let output = format!("{}{suffix}", path.display());
        let rejected = tdb()
            .args(["export", path.to_str().unwrap(), &output])
            .output()
            .unwrap();
        assert_eq!(rejected.status.code(), Some(1), "{suffix}");
        assert!(
            String::from_utf8_lossy(&rejected.stderr).contains("拒绝导出到数据库相关文件"),
            "{suffix}"
        );
        assert_eq!(files(&path), before, "{suffix}");
    }
    let alias = root.path().join("alias.jsonl");
    std::fs::hard_link(format!("{}.idx", path.display()), &alias).unwrap();
    let rejected = tdb()
        .args(["export", path.to_str().unwrap(), alias.to_str().unwrap()])
        .output()
        .unwrap();
    assert_eq!(rejected.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&rejected.stderr).contains("拒绝导出到数据库相关文件"));
    assert_eq!(std::fs::read(alias).unwrap(), before[".idx"]);
    assert_eq!(files(&path), before);
    let mut db = Database::<f32>::open_with_config(path.to_str().unwrap(), read_config).unwrap();
    let rows = db
        .tql("TEXT BM25 \"alpha\" TOP 1 AS h WITH h RETURN h.id AS id")
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert!(matches!(
        rows[0]["id"],
        triviumdb::query::tql_executor::TqlValue::Int(1)
    ));
    assert_eq!(db.get_payload(1).unwrap(), Some(json!({"fact":"alpha"})));
    db.close().unwrap();
}

#[test]
fn 导入预算按原始字节及节点与边合计且拒绝保留原库() {
    let root = TempDir::new().unwrap();
    let path = root.path().join("data.tdb");
    let input = root.path().join("import.jsonl");
    let mut db = Database::<f32>::open(path.to_str().unwrap(), 1).unwrap();
    db.insert_with_id(1, &[1.], json!("existing")).unwrap();
    db.close().unwrap();
    let batch = r#"{"id":2,"vector":[2],"edges":[{"target":1,"label":"r","weight":0.5}]}
{"id":3,"vector":[3],"payload":"新"}
"#;
    std::fs::write(&input, batch).unwrap();
    for (bytes, ops, accept) in [
        (batch.len() - 1, 3, false),
        (batch.len(), 2, false),
        (batch.len(), 3, true),
    ] {
        let cmd = tdb()
            .args([
                "import",
                path.to_str().unwrap(),
                input.to_str().unwrap(),
                "--dim",
                "1",
                "--max-input-bytes",
                &bytes.to_string(),
                "--max-operations",
                &ops.to_string(),
            ])
            .assert();
        if accept {
            cmd.success();
        } else {
            cmd.failure();
        }
        let mut db = Database::<f32>::open_read_only(path.to_str().unwrap(), 1).unwrap();
        assert_eq!(db.get_payload(1).unwrap(), Some(json!("existing")));
        if accept {
            assert_eq!(db.all_node_ids().unwrap(), [1, 2, 3]);
            assert_eq!(db.get_payload(3).unwrap(), Some(json!("新")));
            assert_eq!(db.get_edge(2, 1, "r").unwrap().unwrap().weight, 0.5);
        } else {
            assert_eq!(db.all_node_ids().unwrap(), [1]);
        }
        db.close().unwrap();
    }
}
