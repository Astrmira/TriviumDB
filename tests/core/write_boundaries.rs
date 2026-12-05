//! 写入边界覆盖直接操作、事务、补丁与 WAL 恢复，预期来自明确的数值和 JSON 契约。
use crate::support;

use serde_json::{Value, json};
use triviumdb::database::{Config, StorageMode, TxBuilder};
use triviumdb::{Database, TriviumError, VectorType};

#[test]
fn 更新边权按操作顺序保留元数据并可重开() {
    let root = support::TestDir::new("preserve_edge_metadata");
    for mode in [StorageMode::Rom, StorageMode::Mmap] {
        let path = root.file(&format!("{mode:?}.tdb"));
        let cfg = config(mode, 0);
        let mut db = Database::<f32>::open_with_config(&path, cfg).unwrap();
        for id in 1..=3 {
            db.insert_with_id(id, &[0., 1.], Value::Null).unwrap();
        }
        db.upsert_edge(1, 2, "bill", 1., json!({"source":"invoice"}))
            .unwrap();
        db.link(1, 2, "bill", 2.).unwrap();
        let mut tx = TxBuilder::new();
        tx.link(1, 2, "bill", 3.);
        tx.upsert_edge(2, 3, "receipt", 1., json!({"confirmed":true}));
        tx.link(2, 3, "receipt", 4.);
        tx.upsert_edge(3, 1, "removed", 1., json!(8));
        tx.unlink(3, 1);
        tx.link(3, 1, "removed", 5.);
        db.commit_tx(tx).unwrap();
        db.close().unwrap();
        let mut db = Database::<f32>::open_with_config(&path, cfg).unwrap();
        for (src, dst, label, weight, metadata) in [
            (1, 2, "bill", 3., json!({"source":"invoice"})),
            (2, 3, "receipt", 4., json!({"confirmed":true})),
            (3, 1, "removed", 5., Value::Null),
        ] {
            let edge = db.get_edge(src, dst, label).unwrap().unwrap();
            assert_eq!((edge.weight, edge.metadata), (weight, metadata));
        }
        db.upsert_edge(1, 2, "bill", 6., Value::Null).unwrap();
        assert_eq!(
            db.get_edge(1, 2, "bill").unwrap().unwrap().metadata,
            Value::Null
        );
    }
}

#[test]
fn 小补丁在解码旧值前准入并可重试() {
    let root = support::TestDir::new("patch_old_payload");
    let path = root.file("db.tdb");
    let mut db = Database::<f32>::open_with_config(&path, config(StorageMode::Mmap, 0)).unwrap();
    let original = json!({"big":"a".repeat(256*1024),"keep":true});
    db.insert_with_id(1, &[1., 0.], original.clone()).unwrap();
    let wal = std::fs::read(format!("{path}.wal")).unwrap();
    db.set_memory_limit(db.estimated_memory() + 4096).unwrap();
    let before = db.payload_memory_stats();
    let patch = json!({"$unset":{"big":true}});
    let error = db.patch_payload(1, patch.clone()).unwrap_err();
    assert_eq!(error.code(), "TDB_CAPACITY_RESERVATION_REJECTED");
    assert_eq!(
        db.payload_memory_stats().payload_parsed_bytes,
        before.payload_parsed_bytes
    );
    assert_eq!(std::fs::read(format!("{path}.wal")).unwrap(), wal);
    db.set_memory_limit(0).unwrap();
    assert_eq!(db.get_payload(1).unwrap(), Some(original));
    db.patch_payload(1, patch).unwrap();
    db.close().unwrap();
    let db = Database::<f32>::open(&path, 2).unwrap();
    assert_eq!(db.get_payload(1).unwrap(), Some(json!({"keep":true})));
}

#[test]
fn 未知操作符使混合补丁整体拒绝并保留持久数据() {
    for mode in [StorageMode::Rom, StorageMode::Mmap] {
        let root = support::TestDir::new("unknown_patch_operator");
        let path = root.file("db.tdb");
        let cfg = config(mode, 0);
        let mut db = Database::<f32>::open_with_config(&path, cfg).unwrap();
        let original = json!({"count":10});
        db.insert_with_id(1, &[1., 0.], original.clone()).unwrap();
        let before = std::fs::read(format!("{path}.wal")).unwrap();
        let error = db
            .patch_payload(1, json!({"$set":{"changed":true},"$incc":{"count":1}}))
            .unwrap_err();
        assert_eq!(error.code(), "TDB_INVALID_INPUT");
        assert_eq!(
            serde_json::to_value(error.info()).unwrap()["target"],
            json!({"field":"patch.$incc"})
        );
        assert_eq!(std::fs::read(format!("{path}.wal")).unwrap(), before);
        assert_eq!(db.get_payload(1).unwrap(), Some(original.clone()));
        db.close().unwrap();
        let mut reopened = Database::<f32>::open_with_config(&path, cfg).unwrap();
        assert_eq!(reopened.get_payload(1).unwrap(), Some(original));
        reopened.close().unwrap();
    }
}

#[test]
fn 补丁操作数类型错误在写入前整体拒绝() {
    let root = support::TestDir::new("patch_operands");
    let fixture: Value =
        serde_json::from_str(include_str!("../contracts/crud_arguments.json")).unwrap();
    for mode in [StorageMode::Rom, StorageMode::Mmap] {
        let path = root.file(&format!("{mode:?}.tdb"));
        let cfg = config(mode, 0);
        let mut db = Database::<f32>::open_with_config(&path, cfg).unwrap();
        let original = json!({"a":1,"b":2});
        db.insert_with_id(1, &[1., 0.], original.clone()).unwrap();
        for operation in ["$set", "$inc", "$unset"] {
            for invalid in fixture["invalid_patch_operands"].as_array().unwrap() {
                let mut patch = json!({"$set":{"a":3},"$inc":{"b":2},"$unset":{"absent":true}});
                patch[operation] = invalid.clone();
                let before = std::fs::read(format!("{path}.wal")).unwrap();
                let error = db.patch_payload(1, patch).unwrap_err();
                assert_eq!(error.code(), "TDB_INVALID_INPUT");
                assert_eq!(
                    serde_json::to_value(error.info()).unwrap()["target"],
                    json!({"field":format!("patch.{operation}")})
                );
                assert_eq!(db.get_payload(1).unwrap(), Some(original.clone()));
                assert_eq!(std::fs::read(format!("{path}.wal")).unwrap(), before);
            }
        }
        db.patch_payload(
            1,
            json!({"$set":{"c":3},"$inc":{"a":2},"$unset":{"b":false}}),
        )
        .unwrap();
        db.close().unwrap();
        let mut reopened = Database::<f32>::open_with_config(&path, cfg).unwrap();
        assert_eq!(reopened.get_payload(1).unwrap(), Some(json!({"a":3,"c":3})));
        reopened.close().unwrap();
    }
}

fn nested(depth: usize) -> Value {
    (0..depth).fold(Value::Null, |v, _| Value::Array(vec![v]))
}

fn config(mode: StorageMode, cache: usize) -> Config {
    Config {
        dim: 2,
        storage_mode: mode,
        payload_cache_bytes: cache,
        auto_build_quiver: false,
        ..Default::default()
    }
}

fn json_boundaries<T: VectorType + serde::Serialize + serde::de::DeserializeOwned>() {
    let root = support::TestDir::new("json_boundaries");
    let vector = [T::from_f32(1.0), T::from_f32(0.0)];
    for mode in [StorageMode::Rom, StorageMode::Mmap] {
        for cache in [0, 1024 * 1024] {
            let path = root.file(&format!("{mode:?}_{cache}.tdb"));
            let cfg = config(mode, cache);
            let mut db = Database::<T>::open_with_config(&path, cfg).unwrap();
            db.insert_with_id(1, &vector, json!({"keep": 1})).unwrap();
            db.insert_with_id(2, &vector, Value::Null).unwrap();
            // 默认解码器允许 127 层容器，128 层必须在任何 WAL 变更前拒绝。
            let accepted = nested(127);
            assert_eq!(
                serde_json::from_str::<Value>(&accepted.to_string()).unwrap(),
                accepted
            );
            assert!(serde_json::from_str::<Value>(&nested(128).to_string()).is_err());
            for operation in [
                "insert",
                "id",
                "update",
                "upsert",
                "patch",
                "cas",
                "tx_insert",
                "tx_update",
                "edge",
            ] {
                let before = std::fs::read(format!("{path}.wal")).unwrap();
                let payload = nested(128);
                let result = match operation {
                    "insert" => db.insert(&vector, payload).map(|_| ()),
                    "id" => db.insert_with_id(3, &vector, payload),
                    "update" => db.update_payload(1, payload),
                    "upsert" => db.upsert_with_id(1, &vector, payload),
                    "patch" => db.patch_payload(1, json!({"$set": {"deep": payload}})),
                    "cas" => db.compare_and_set_payload_field(1, "keep", &json!(1), payload),
                    "edge" => db.upsert_edge(1, 2, "deep", 1.0, payload),
                    _ => {
                        let mut tx = TxBuilder::new();
                        if operation == "tx_insert" {
                            tx.insert(&vector, payload);
                        } else {
                            tx.update_payload(1, payload);
                        }
                        db.commit_tx(tx).map(|_| ())
                    }
                };
                assert!(
                    matches!(
                        result.as_ref().unwrap_err().underlying(),
                        TriviumError::InvalidInput(_)
                    ),
                    "{operation}: {result:?}"
                );
                assert_eq!(
                    std::fs::read(format!("{path}.wal")).unwrap(),
                    before,
                    "{operation}"
                );
                assert_eq!(db.get_payload(1).unwrap(), Some(json!({"keep":1})));
                assert_eq!(db.node_count().unwrap(), 2);
                assert!(db.get_edges(1).unwrap().is_empty());
            }
            db.insert_with_id(3, &vector, accepted.clone()).unwrap();
            assert_eq!(db.get_payload(3).unwrap(), Some(accepted.clone()));
            // 独立空库只靠 WAL 恢复同一合法值，避免 close 的检查点掩盖回放路径。
            let replay_path = root.file(&format!("replay_{mode:?}_{cache}.tdb"));
            std::fs::copy(&path, &replay_path).unwrap();
            std::fs::copy(format!("{path}.idx"), format!("{replay_path}.idx")).unwrap();
            std::fs::copy(format!("{path}.wal"), format!("{replay_path}.wal")).unwrap();
            let mut replay = Database::<T>::open_with_config(&replay_path, cfg).unwrap();
            assert_eq!(replay.get_payload(3).unwrap(), Some(accepted.clone()));
            replay.close().unwrap();
            db.close().unwrap();
            let mut reopened = Database::<T>::open_with_config(&path, cfg).unwrap();
            assert_eq!(reopened.get(3).unwrap().unwrap().payload, accepted);
            reopened.close().unwrap();
        }
    }
}

#[test]
fn 所有dtype的json写入边界与读取恢复一致() {
    json_boundaries::<f32>();
    json_boundaries::<half::f16>();
    json_boundaries::<u64>();
}

#[test]
fn 底层memtable同样在修改向量目录和索引前拒绝深层json() {
    let mut mt = triviumdb::storage::memtable::MemTable::<f32>::new(2);
    mt.insert_with_id(1, &[1., 0.], json!({"value":"original"}))
        .unwrap();
    mt.insert_with_id(2, &[0., 1.], Value::Null).unwrap();
    mt.register_property_index("value");
    assert!(matches!(
        mt.insert(&[0., 1.], nested(128)),
        Err(TriviumError::InvalidInput(_))
    ));
    assert!(matches!(
        mt.insert_with_id(9, &[0., 1.], nested(128)),
        Err(TriviumError::InvalidInput(_))
    ));
    assert!(matches!(
        mt.update_payload(1, nested(128)),
        Err(TriviumError::InvalidInput(_))
    ));
    assert!(matches!(
        mt.upsert_edge(1, 2, "edge".into(), 1., nested(128)),
        Err(TriviumError::InvalidInput(_))
    ));
    assert_eq!(mt.node_count(), 2);
    assert_eq!(mt.get_vector(1).unwrap(), [1., 0.]);
    assert_eq!(*mt.get_payload(1).unwrap(), json!({"value":"original"}));
    assert_eq!(
        mt.find_by_property_index("value", &json!("original"))
            .unwrap(),
        [1]
    );
    assert!(mt.get_edges(1).unwrap_or(&[]).is_empty());
    assert_eq!(mt.insert(&[1., 1.], Value::Null).unwrap(), 3);
}

#[test]
fn payload增长在各更新入口遵守预算且失败保持原值和wal() {
    let root = support::TestDir::new("payload_admission");
    for mode in [StorageMode::Rom, StorageMode::Mmap] {
        for operation in [
            "update",
            "patch",
            "cas",
            "upsert",
            "tx",
            "tx_insert_update",
            "metadata",
        ] {
            let path = root.file(&format!("{mode:?}_{operation}.tdb"));
            // 256 KiB 准入账本，2 MiB 字符串显著超过预算且仍低于单 Payload 8 MiB 上限。
            let cfg = Config {
                memory_limit: 256 * 1024,
                ..config(mode, 0)
            };
            let mut db = Database::<f32>::open_with_config(&path, cfg).unwrap();
            db.insert_with_id(1, &[1., 0.], json!({"data":"small"}))
                .unwrap();
            db.insert_with_id(2, &[0., 1.], Value::Null).unwrap();
            let before = std::fs::read(format!("{path}.wal")).unwrap();
            let payload = json!({"data":"x".repeat(2 * 1024 * 1024)});
            let result = match operation {
                "update" => db.update_payload(1, payload),
                "patch" => db.patch_payload(1, json!({"$set":payload})),
                "cas" => db.compare_and_set_payload_field(
                    1,
                    "data",
                    &json!("small"),
                    payload["data"].clone(),
                ),
                "upsert" => db.upsert_with_id(1, &[0., 1.], payload),
                "metadata" => db.upsert_edge(1, 2, "edge", 1., payload),
                _ => {
                    let mut tx = TxBuilder::new();
                    if operation == "tx_insert_update" {
                        tx.insert_with_id(3, &[1., 0.], Value::Null);
                    }
                    tx.update_payload(1, payload);
                    db.commit_tx(tx).map(|_| ())
                }
            };
            assert!(
                matches!(
                    result.as_ref().unwrap_err().underlying(),
                    TriviumError::CapacityReservationRejected { .. }
                ),
                "{operation}: {result:?}"
            );
            assert_eq!(std::fs::read(format!("{path}.wal")).unwrap(), before);
            assert_eq!(db.get(1).unwrap().unwrap().vector, [1., 0.]);
            assert_eq!(db.get_payload(1).unwrap(), Some(json!({"data":"small"})));
            assert_eq!(db.node_count().unwrap(), 2);
            assert!(db.estimated_memory() <= cfg.memory_limit);
            db.patch_payload(1, json!({"$set":{"data":"fits"}}))
                .unwrap();
            db.close().unwrap();
            let mut reopened = Database::<f32>::open_with_config(&path, cfg).unwrap();
            assert_eq!(
                reopened.get_payload(1).unwrap(),
                Some(json!({"data":"fits"}))
            );
            reopened.close().unwrap();
        }
    }
}

#[test]
fn 各写入口在追加wal前准入不同子串的索引增长() {
    let root = support::TestDir::new("ngram_write_admission");
    let text: String = (0..1500)
        .map(|i| char::from_u32(0x4e00 + i).unwrap())
        .collect();
    for mode in [StorageMode::Rom, StorageMode::Mmap] {
        let path = root.file(&format!("{mode:?}.tdb"));
        let cfg = config(mode, 0);
        let mut db = Database::<f32>::open_with_config(&path, cfg).unwrap();
        db.insert_with_id(1, &[1., 0.], json!({"s":"abc"})).unwrap();
        db.create_ngram_index("s").unwrap();
        // 此额度容得下新字符串与编码副本，但容不下 1498 个各不相同的索引键。
        db.set_memory_limit(db.estimated_memory() + 48_000).unwrap();
        let wal = std::fs::read(format!("{path}.wal")).unwrap();
        for operation in [
            "insert",
            "insert_id",
            "update",
            "patch",
            "cas",
            "upsert",
            "tx",
        ] {
            let payload = json!({"s": text});
            let result = match operation {
                "insert" => db.insert(&[0., 1.], payload).map(|_| ()),
                "insert_id" => db.insert_with_id(2, &[0., 1.], payload),
                "update" => db.update_payload(1, payload),
                "patch" => db.patch_payload(1, json!({"$set":payload})),
                "cas" => db.compare_and_set_payload_field(1, "s", &json!("abc"), json!(text)),
                "upsert" => db.upsert_with_id(1, &[0., 1.], payload),
                _ => {
                    let mut tx = TxBuilder::new();
                    tx.update_payload(1, payload);
                    tx.update_payload(1, json!({"s":"abc"}));
                    db.commit_tx(tx).map(|_| ())
                }
            };
            assert_eq!(
                result.unwrap_err().code(),
                "TDB_CAPACITY_RESERVATION_REJECTED",
                "{operation}"
            );
            assert_eq!(std::fs::read(format!("{path}.wal")).unwrap(), wal);
            assert_eq!(db.node_count().unwrap(), 1);
            assert_eq!(db.get_payload(1).unwrap(), Some(json!({"s":"abc"})));
            assert_eq!(db.substring_lookup("s", "abc", 1).unwrap(), [1]);
        }
        db.set_memory_limit(0).unwrap();
        db.update_payload(1, json!({"s": text})).unwrap();
        db.close().unwrap();
        let mut reopened = Database::<f32>::open_with_config(&path, cfg).unwrap();
        assert_eq!(reopened.get_payload(1).unwrap(), Some(json!({"s": text})));
        assert_eq!(reopened.substring_lookup("s", &text[..9], 1).unwrap(), [1]);
        reopened.close().unwrap();
    }
}

#[test]
fn inc精确整数跨符号边界和小数持久化() {
    let root = support::TestDir::new("inc_exact");
    let path = root.file("numbers.tdb");
    let mut db = Database::<f32>::open(&path, 2).unwrap();
    for (i, (initial, delta, expected)) in [
        (
            json!(9007199254740992u64),
            json!(1),
            json!(9007199254740993u64),
        ),
        (json!(i64::MAX), json!(1), json!(9223372036854775808u64)),
        (json!(u64::MAX), json!(-1), json!(u64::MAX - 1)),
        (json!(-1), json!(1), json!(0)),
        (json!(0), json!(-1), json!(-1)),
        (json!(1.25), json!(0.5), json!(1.75)),
        (
            json!(9007199254740992u64),
            json!(1.0),
            json!(9007199254740993u64),
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let id = i as u64 + 1;
        db.insert_with_id(id, &[1., 0.], json!({"value":initial}))
            .unwrap();
        db.patch_payload(id, json!({"$inc":{"value":delta}}))
            .unwrap();
        assert_eq!(db.get_payload(id).unwrap(), Some(json!({"value":expected})));
    }
    db.close().unwrap();
    let mut db = Database::<f32>::open(&path, 2).unwrap();
    assert_eq!(
        db.get_payload(1).unwrap().unwrap()["value"],
        json!(9007199254740993u64)
    );
    assert_eq!(
        db.get_payload(3).unwrap().unwrap()["value"],
        json!(u64::MAX - 1)
    );
    db.close().unwrap();
}

#[test]
fn inc溢出和类型错误原子拒绝包括同补丁其他字段() {
    let root = support::TestDir::new("inc_rejection");
    let path = root.file("numbers.tdb");
    let mut db = Database::<f32>::open(&path, 2).unwrap();
    for (initial, delta) in [
        (json!(u64::MAX), json!(1)),
        (json!(i64::MIN), json!(-1)),
        (json!(1e308), json!(1e308)),
        (json!(1), json!("1")),
        (Value::Null, json!(1)),
        (json!("1"), json!(1)),
        (json!(9007199254740993u64), json!(0.5)),
        (json!(1u64 << 52), json!(1.5)),
        (json!(1.5), json!(1u64 << 52)),
    ] {
        let original = json!({"value":initial, "keep":"original"});
        db.upsert_with_id(1, &[1., 0.], original.clone()).unwrap();
        let before = std::fs::read(format!("{path}.wal")).unwrap();
        let result = db.patch_payload(
            1,
            json!({"$set":{"keep":"changed"}, "$inc":{"value":delta}}),
        );
        assert!(matches!(
            result.unwrap_err().underlying(),
            TriviumError::InvalidInput(_)
        ));
        assert_eq!(db.get_payload(1).unwrap(), Some(original));
        assert_eq!(std::fs::read(format!("{path}.wal")).unwrap(), before);
    }
    db.patch_payload(1, json!({"$inc":{"new":2}})).unwrap();
    assert_eq!(db.get_payload(1).unwrap().unwrap()["new"], json!(2));
    db.close().unwrap();
}

#[test]
fn MemTable拒绝冲突写入且失败不消耗槽位和节点ID() {
    use triviumdb::storage::memtable::MemTable;
    let mut mt = MemTable::<f32>::new(2);
    mt.register_unique_property_index("code").unwrap();
    let code = json!({"code":"abc"});
    let first = mt.insert(&[1., 0.], code.clone()).unwrap();
    assert_eq!(first, 1);
    for error in [
        mt.insert(&[0., 1.], code.clone()).unwrap_err(),
        mt.insert_with_id(17, &[0., 1.], code.clone()).unwrap_err(),
        mt.raw_insert(17, &[0., 1.], code.clone()).unwrap_err(),
    ] {
        assert_eq!(error.code(), "TDB_UNIQUE_CONSTRAINT");
    }
    let second = mt.insert(&[0., 1.], json!({"code":"def"})).unwrap();
    assert_eq!(second, 2);
    assert_eq!(
        mt.patch_payload(second, &json!({"$set":code}))
            .unwrap_err()
            .code(),
        "TDB_UNIQUE_CONSTRAINT"
    );
    assert_eq!(
        mt.find_by_property_index("code", &json!("abc")).unwrap(),
        [1]
    );
    assert_eq!(
        mt.get_payload(second).unwrap().as_ref(),
        &json!({"code":"def"})
    );
    mt.delete(second).unwrap();
    let deep = (0..128).fold(Value::Null, |v, _| Value::Array(vec![v]));
    assert_eq!(
        mt.raw_insert(9, &[0., 2.], deep).unwrap_err().code(),
        "TDB_INVALID_INPUT"
    );
    assert!(!mt.contains(9));
    assert_eq!(mt.insert(&[0., 3.], json!({"code":"ghi"})).unwrap(), 3);
    assert_eq!(mt.internal_slot_count(), 2);
    assert_eq!(mt.get_vector(3).unwrap(), &[0., 3.]);
}
