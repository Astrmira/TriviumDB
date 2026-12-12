#![allow(non_snake_case)]
//! 跨平台字节序兼容 (Cross-Endian) 与 32 位寻址边界模拟
//! 对标 SQLite 在跨平台/端序异常时安全降级而不是 Panic

use std::fs::OpenOptions;
use std::io::{Read, Seek, SeekFrom, Write};
use std::panic::catch_unwind;
use triviumdb::Database;
use triviumdb::database::Config;

const DIM: usize = 4;

fn tmp_db(name: &str) -> String {
    let dir = std::env::temp_dir().join("triviumdb_test");
    std::fs::create_dir_all(&dir).ok();
    dir.join(format!("endian_{}", name))
        .to_string_lossy()
        .to_string()
}

fn cleanup(path: &str) {
    crate::cleanup_files::database(path);
}

// Rom 没有独立的提交标记。同步索引目录的主文件长度与校验和，避免由代际不匹配代替字段校验。
fn write_rom_checkpoint(path: &str, bytes: &[u8]) {
    std::fs::write(path, bytes).unwrap();
    let mut container = std::fs::read(format!("{path}.idx")).unwrap();
    container[16..24].copy_from_slice(&(bytes.len() as u64).to_le_bytes());
    container[24..28].copy_from_slice(&crc32fast::hash(bytes).to_le_bytes());
    let container_crc = crc32fast::hash(&container[..508]);
    container[508..512].copy_from_slice(&container_crc.to_le_bytes());
    std::fs::write(format!("{path}.idx"), container).unwrap();
}

fn assert_corrupt_checkpoint(mutate: impl FnOnce(&mut Vec<u8>, usize)) {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("data.tdb");
    let path = file.to_str().unwrap();
    let config = Config {
        dim: DIM,
        storage_mode: triviumdb::database::StorageMode::Rom,
        auto_build_quiver: false,
        ..Default::default()
    };
    let vector = [1.0, 0.0, 0.0, 0.0];
    let payload = serde_json::json!({"test": true});
    let mut db = Database::<f32>::open_with_config(path, config).unwrap();
    db.insert_with_id(7, &vector, payload.clone()).unwrap();
    db.close().unwrap();

    let mut original = Database::<f32>::open_read_only(path, DIM).unwrap();
    let node = original.get(7).unwrap().unwrap();
    assert_eq!(node.vector, vector);
    assert_eq!(node.payload, payload);
    original.close().unwrap();

    let mut bytes = std::fs::read(path).unwrap();
    assert_eq!(&bytes[..4], b"TVDB");
    // 格式 15 的 BQ 块依次为魔数、版本、签名宽度和 8 字节小端计数。
    let bq = usize::try_from(u64::from_le_bytes(bytes[50..58].try_into().unwrap())).unwrap();
    assert_eq!(&bytes[bq..bq + 8], b"TBQF\x01\x00\x30\x00");
    assert_eq!(&bytes[bq + 8..bq + 16], &[0; 8]);
    mutate(&mut bytes, bq);
    write_rom_checkpoint(path, &bytes);
    assert_eq!(std::fs::read(path).unwrap(), bytes);
    let error = Database::<f32>::open(path, DIM)
        .err()
        .expect("损坏的检查点必须拒绝打开");
    assert!(
        matches!(
            error.underlying(),
            triviumdb::TriviumError::CorruptedFile(_)
        ),
        "{error}"
    );
}

#[test]
fn 主文件魔数颠倒必须拒绝() {
    assert_corrupt_checkpoint(|bytes, _| bytes[..4].reverse());
}

#[test]
fn BQ块魔数损坏或头部截断必须拒绝() {
    assert_corrupt_checkpoint(|bytes, bq| bytes[bq..bq + 4].fill(0xff));
    assert_corrupt_checkpoint(|bytes, bq| bytes.truncate(bq + 4));
}

#[test]
fn BQ计数溢出必须拒绝() {
    assert_corrupt_checkpoint(|bytes, bq| {
        bytes[bq + 8..bq + 16].copy_from_slice(&u64::MAX.to_le_bytes());
    });
}

#[test]
fn BQ计数字段截断必须拒绝() {
    // 保留前八个字节以及计数的低四个字节。
    assert_corrupt_checkpoint(|bytes, bq| bytes.truncate(bq + 12));
}

#[test]
fn 测试_损坏Edge标签和非有限权重_应拒绝且不崩溃() {
    for corrupt_weight in [false, true] {
        let path = tmp_db(if corrupt_weight {
            "edge_nan"
        } else {
            "edge_utf8"
        });
        cleanup(&path);
        {
            let config = Config {
                dim: DIM,
                storage_mode: triviumdb::database::StorageMode::Rom,
                ..Default::default()
            };
            let mut db = Database::<f32>::open_with_config(&path, config).unwrap();
            let a = db
                .insert(&[1.0, 0.0, 0.0, 0.0], serde_json::json!({}))
                .unwrap();
            let b = db
                .insert(&[0.0, 1.0, 0.0, 0.0], serde_json::json!({}))
                .unwrap();
            db.link(a, b, "x", 0.5).unwrap();
            db.flush().unwrap();
        }
        std::fs::remove_file(format!("{}.wal", path)).ok();
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        file.seek(SeekFrom::Start(42)).unwrap();
        let mut offset = [0u8; 8];
        file.read_exact(&mut offset).unwrap();
        let edge_offset = u64::from_le_bytes(offset);
        if corrupt_weight {
            file.seek(SeekFrom::Start(edge_offset + 19)).unwrap();
            file.write_all(&f32::NAN.to_le_bytes()).unwrap();
        } else {
            file.seek(SeekFrom::Start(edge_offset + 18)).unwrap();
            file.write_all(&[0xff]).unwrap();
        }
        file.sync_all().unwrap();
        drop(file);
        let result = catch_unwind(|| Database::<f32>::open(&path, DIM));
        assert!(result.is_ok());
        assert!(result.unwrap().is_err());
        cleanup(&path);
    }
}

#[test]
fn 测试_恢复next_id耗尽后插入应返回错误而非回绕() {
    let path = tmp_db("next_id_exhausted");
    cleanup(&path);
    {
        let config = Config {
            dim: DIM,
            storage_mode: triviumdb::database::StorageMode::Rom,
            ..Default::default()
        };
        let mut db = Database::<f32>::open_with_config(&path, config).unwrap();
        db.flush().unwrap();
    }
    std::fs::remove_file(format!("{}.wal", path)).ok();
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(&path)
        .unwrap();
    file.seek(SeekFrom::Start(10)).unwrap();
    file.write_all(&u64::MAX.to_le_bytes()).unwrap();
    file.sync_all().unwrap();
    drop(file);
    let mut bytes = std::fs::read(&path).unwrap();
    let crc = crc32fast::hash(&bytes[..70]);
    bytes[70..74].copy_from_slice(&crc.to_le_bytes());
    let identity_crc = crc32fast::hash(&bytes[..106]);
    bytes[106..110].copy_from_slice(&identity_crc.to_le_bytes());
    write_rom_checkpoint(&path, &bytes);
    let mut db = Database::<f32>::open(&path, DIM).unwrap();
    let result = catch_unwind(std::panic::AssertUnwindSafe(|| {
        db.insert(&[1.0, 0.0, 0.0, 0.0], serde_json::json!({}))
    }));
    assert!(result.is_ok());
    assert!(result.unwrap().is_err());
    assert_eq!(db.node_count().unwrap(), 0);
    cleanup(&path);
}

#[test]
fn 测试_超大维数模拟拦截_防平台指针溢出() {
    let path = tmp_db("huge_dim");
    cleanup(&path);

    // 模拟恶意输入一个导致 u64 会溢出或撑爆 32位 内存寻址极限的维度
    let huge_dim = 1 << 30; // 给定一个约 10 亿的向量维度

    // 不应 Panic 崩溃
    let result = catch_unwind(|| {
        let config = Config {
            dim: huge_dim,
            ..Default::default()
        };
        Database::<f32>::open_with_config(&path, config)
    });

    assert!(result.is_ok(), "加载非法超巨维度触发了 Panic 崩溃");
    // 引擎必须拒绝超巨维度
    let open_result = result.unwrap();
    match open_result {
        Ok(_) => panic!(
            "引擎接受了 {} 维的超巨向量维度！这将导致内存分配溢出或指针越界",
            huge_dim
        ),
        Err(e) => {
            let err_msg = e.to_string();
            assert!(
                err_msg.contains("exceeds maximum") || err_msg.contains("Invalid input"),
                "错误信息应明确指出维度越界，实际: {}",
                err_msg
            );
            eprintln!(
                "  ✅ 超大维度: 引擎正确拒绝 {} 维向量: {}",
                huge_dim, err_msg
            );
        }
    }

    cleanup(&path);
}
