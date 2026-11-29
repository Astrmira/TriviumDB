#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
QuIVer 数据集统一准备脚本。

将所有数据集下载/生成并转换为标准 ANN benchmark 三文件格式：
  {prefix}_train.f32   — 训练向量 (N × D, float32 raw binary)
  {prefix}_test.f32    — 查询向量 (Q × D, float32 raw binary)
  {prefix}_groundtruth.i32 — Ground truth (Q × K, int32 raw binary)

支持三种数据源：
  1. ann-benchmarks HDF5 文件 (SIFT, GIST, GloVe)
  2. HuggingFace datasets 库 (MiniLM, DBpedia, BGE-M3, Wolt-CLIP, Cohere)

用法：
  python scripts/prepare_all.py                    # 准备所有数据集
  python scripts/prepare_all.py cohere minilm      # 只准备指定数据集
  python scripts/prepare_all.py --list              # 列出所有可用数据集

依赖（按需安装）：
  pip install numpy tqdm                # 必需
  pip install h5py                      # HDF5 数据集需要
  pip install datasets huggingface-hub  # HuggingFace 数据集需要
"""

import sys
import json
import time
import numpy as np
from pathlib import Path

from ann_dataset import (PREPARATION_VERSION, atomic_output, checked_vector, exact_groundtruth,
                         matrix_blocks, sha256, unit_rows, validate_neighbors, verified_files)

if sys.platform == "win32":
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    sys.stderr.reconfigure(encoding="utf-8", errors="replace")

ROOT = Path(__file__).resolve().parent.parent
TOP_K = 10


# ══════════════════════════════════════════════════════════════════════
#  数据集注册表
# ══════════════════════════════════════════════════════════════════════

DATASETS = {
    # ── ann-benchmarks HDF5 ──────────────────────────────────────────
    "sift128": {
        "source": "hdf5",
        "hdf5": "sift-128-euclidean.hdf5",
        "prefix": "sift128",
        "dim": 128,
        "metric": "euclidean",
        "desc": "SIFT-1M (128-d, euclidean)",
    },
    "gist960": {
        "source": "hdf5",
        "hdf5": "gist-960-euclidean.hdf5",
        "prefix": "gist960",
        "dim": 960,
        "metric": "euclidean",
        "desc": "GIST-1M (960-d, euclidean)",
    },
    "glove100": {
        "source": "hdf5",
        "hdf5": "glove-100-angular.hdf5",
        "prefix": "glove100",
        "dim": 100,
        "metric": "angular",
        "desc": "GloVe-100 (100-d, angular/cosine)",
    },

    # ── HuggingFace datasets ─────────────────────────────────────────
    "minilm": {
        "source": "huggingface",
        "hf_id": "maloyan/wikipedia-22-12-en-embeddings-all-MiniLM-L6-v2",
        "embedding_col": "emb",
        "dim": 384,
        "n_train": 1_000_000,
        "n_test": 1_000,
        "prefix": "minilm",
        "streaming": True,
        "desc": "Wikipedia all-MiniLM-L6-v2 (384-d)",
    },
    "cohere": {
        "source": "hf_bin",
        "hf_id": "YoKONCy/Cohere-1M-wikipedia-768d",
        "prefix": "cohere",
        "dim": 768,
        "desc": "Cohere Wikipedia embed-english-v2.0 (768-d)",
    },
    "bge_m3": {
        "source": "huggingface",
        "hf_id": "Qdrant/BGE-m3-1-million-ads",
        "embedding_col": "bgem3_dense_vecs",
        "dim": 1024,
        "n_train": 1_000_000,
        "n_test": 1_000,
        "prefix": "bge_m3",
        "streaming": False,
        "desc": "BGE-M3 1M ads (1024-d)",
    },
    "dbpedia1536": {
        "source": "huggingface",
        "hf_id": "Qdrant/dbpedia-entities-openai3-text-embedding-3-large-1536-1M",
        "embedding_col": "text-embedding-3-large-1536-embedding",
        "dim": 1536,
        "n_train": 990_000,
        "n_test": 10_000,
        "prefix": "dbpedia_openai",
        "streaming": False,
        "desc": "DBpedia OpenAI text-embedding-3-large (1536-d)",
    },
    "dbpedia3072": {
        "source": "huggingface",
        "hf_id": "Qdrant/dbpedia-entities-openai3-text-embedding-3-large-3072-1M",
        "embedding_col": "text-embedding-3-large-3072-embedding",
        "dim": 3072,
        "n_train": 990_000,
        "n_test": 10_000,
        "prefix": "dbpedia_openai_3072",
        "streaming": False,
        "desc": "DBpedia OpenAI text-embedding-3-large (3072-d)",
    },
    "wolt_clip": {
        "source": "huggingface",
        "hf_id": "Qdrant/wolt-food-clip-ViT-B-32-embeddings",
        "embedding_col": "vector",
        "dim": 512,
        "n_train": 1_000_000,
        "n_test": 1_000,
        "prefix": "wolt_clip",
        "streaming": True,
        "binary_vector": True,
        "desc": "Wolt Food CLIP ViT-B/32 (512-d, multimodal)",
    },

}


# ══════════════════════════════════════════════════════════════════════
#  通用工具函数
# ══════════════════════════════════════════════════════════════════════

def l2_normalize(vecs):
    """L2 归一化到单位球面"""
    result = np.empty(vecs.shape, dtype="<f4")
    batch = max(1, (64 << 20) // (8 * vecs.shape[1]))
    for start in range(0, len(vecs), batch):
        result[start:start + batch] = unit_rows(vecs[start:start + batch])
    return result


def compute_groundtruth(train, test, top_k=TOP_K):
    return exact_groundtruth(train, test, top_k)


def save_binary(path, data, dtype_str):
    """保存 raw binary 文件"""
    with atomic_output(path) as output:
        data.tofile(output)
    mb = path.stat().st_size / 1024 / 1024
    print(f"  [OK] {path.name}: shape={data.shape}, {mb:.1f} MB")


def dataset_files(prefix):
    return {key: ROOT / f"{prefix}_{key}.{suffix}" for key, suffix in
            (("train", "f32"), ("test", "f32"), ("groundtruth", "i32"))}


def dataset_sizes(train, test, dim, k):
    return {"train": train * dim * 4, "test": test * dim * 4, "groundtruth": test * k * 4}


def check_exists(cfg):
    prefix = cfg["prefix"]
    path = ROOT / f"{prefix}_manifest.json"
    if not path.is_file():
        return False
    try:
        manifest = json.loads(path.read_text(encoding="utf-8"))
        if (not isinstance(manifest, dict) or manifest.get("preparation") != cfg
                or manifest.get("preparation_version") != PREPARATION_VERSION
                or manifest.get("dim") != cfg["dim"]):
            return False
        if cfg["source"] == "hf_bin" and not valid_revision(manifest.get("source_revision")):
            return False
        train, test, k = manifest["n_train"], manifest["n_test"], manifest["groundtruth_k"]
        if (any(type(n) is not int for n in (train, test, k)) or not TOP_K <= k <= train
                or test < 1 or (cfg["source"] != "hf_bin" and k != TOP_K)):
            return False
        if cfg["source"] == "hdf5":
            source = ROOT / cfg["hdf5"]
            if source.is_file() and manifest.get("source_sha256") != sha256(source):
                return False
        return verified_files(manifest, dataset_files(prefix), dataset_sizes(train, test, cfg["dim"], k))
    except (ValueError, KeyError):
        return False


def validate_files(cfg, paths):
    dim = cfg["dim"]
    train, extra_train = divmod(paths["train"].stat().st_size, dim * 4)
    test, extra_test = divmod(paths["test"].stat().st_size, dim * 4)
    if extra_train or extra_test or train < TOP_K or test < 1:
        raise ValueError("数据集文件尺寸不一致 (Inconsistent dataset file sizes)")
    k, extra = divmod(paths["groundtruth"].stat().st_size, test * 4)
    if extra or not TOP_K <= k <= train or (cfg["source"] != "hf_bin" and k != TOP_K):
        raise ValueError("参考答案矩阵尺寸不一致 (Inconsistent ground truth shape)")
    for key, rows in (("train", train), ("test", test)):
        vectors = np.memmap(paths[key], dtype="<f4", mode="r", shape=(rows, dim))
        if any(not np.isfinite(block).all() for block in matrix_blocks(vectors)):
            raise ValueError(f"{key} 包含非有限向量 (Non-finite vector)")
    validate_neighbors(np.memmap(paths["groundtruth"], dtype="<i4", mode="r", shape=(test, k)), train)
    return train, test, k


def valid_revision(revision):
    return isinstance(revision, str) and len(revision) == 40 and all(c in "0123456789abcdef" for c in revision)


def publish_manifest(cfg, source_revision=None):
    prefix, dim = cfg["prefix"], cfg["dim"]
    paths = dataset_files(prefix)
    train, test, k = validate_files(cfg, paths)
    manifest = {"schema_version": 1, "preparation_version": PREPARATION_VERSION,
                "prefix": prefix, "preparation": cfg, "metric": "cosine",
                "n_train": train, "n_test": test, "dim": dim, "groundtruth_k": k,
                "files": {key: {"name": file.name, "sha256": sha256(file)} for key, file in paths.items()}}
    path = ROOT / f"{prefix}_manifest.json"
    if cfg["source"] == "hdf5":
        manifest["source_sha256"] = sha256(ROOT / cfg["hdf5"])
    if cfg["source"] == "hf_bin":
        if not valid_revision(source_revision):
            raise ValueError("缺少数据源提交 (Missing dataset commit)")
        manifest["source_revision"] = source_revision
    with atomic_output(path) as output:
        output.write((json.dumps(manifest, indent=2) + "\n").encode("utf-8"))


def save_dataset(prefix, train, test, gt):
    """保存三文件"""
    train_path = ROOT / f"{prefix}_train.f32"
    test_path = ROOT / f"{prefix}_test.f32"
    gt_path = ROOT / f"{prefix}_groundtruth.i32"

    if (train.ndim != 2 or test.ndim != 2 or train.shape[1] != test.shape[1]
            or gt.shape != (len(test), TOP_K)):
        raise ValueError("数据集数组形状无效 (Invalid dataset array shapes)")
    validate_neighbors(gt, len(train))
    save_binary(train_path, train.astype("<f4", copy=False), "f32")
    save_binary(test_path, test.astype("<f4", copy=False), "f32")
    save_binary(gt_path, gt.astype("<i4", copy=False), "i32")


# ══════════════════════════════════════════════════════════════════════
#  数据源处理器
# ══════════════════════════════════════════════════════════════════════

def process_hdf5(cfg):
    """从 ann-benchmarks HDF5 文件转换"""
    import h5py

    hdf5_path = ROOT / cfg["hdf5"]
    if not hdf5_path.exists():
        raise FileNotFoundError(f"HDF5 输入缺失 (Missing HDF5 input): {hdf5_path}")

    with h5py.File(str(hdf5_path), "r") as f:
        train = np.array(f["train"], dtype=np.float32)
        test = np.array(f["test"], dtype=np.float32)
        neighbors = f["neighbors"][:, :TOP_K] if cfg["metric"] != "euclidean" else None

    if train.ndim != 2 or train.shape[1] != cfg["dim"]:
        raise ValueError("源数据维度不符 (Source vector dimension mismatch)")
    print(f"  训练集: {train.shape}, 测试集: {test.shape}")

    # 所有数据集都做 L2 归一化（QuIVer 统一使用 cosine）
    train = l2_normalize(train)
    test = l2_normalize(test)

    if cfg["metric"] == "euclidean":
        # 归一化后需要重新计算 GT
        print(f"  [重算 GT] euclidean 数据集归一化后用 cosine 重新计算...")
        gt = compute_groundtruth(train, test, TOP_K)
    else:
        # angular 数据集直接用 HDF5 里的 GT
        gt = neighbors

    save_dataset(cfg["prefix"], train, test, gt)


def process_huggingface(cfg):
    """从 HuggingFace datasets 库下载并转换"""
    from datasets import load_dataset
    from tqdm import tqdm

    n_total = cfg["n_train"] + cfg["n_test"]
    dim = cfg["dim"]
    emb_col = cfg["embedding_col"]
    def embedding(row):
        value = row[emb_col]
        if cfg.get("binary_vector", False):
            value = json.loads(value)
        return checked_vector(value, dim)

    if cfg.get("streaming", False):
        # Streaming 模式：逐条读取，适合超大数据集
        print(f"  [Streaming] 取前 {n_total:,} 条...")
        ds = load_dataset(cfg["hf_id"], split="train", streaming=True)
        all_emb = np.zeros((n_total, dim), dtype=np.float32)
        count = 0

        for row in tqdm(ds, total=n_total, desc="  提取向量"):
            all_emb[count] = embedding(row)
            count += 1
            if count >= n_total:
                break

        if count < n_total:
            print(f"  [!] 实际只取到 {count} 条")
            all_emb = all_emb[:count]
    else:
        # 完整下载模式：一次性加载
        print(f"  [完整下载] 加载数据集...")
        ds = load_dataset(cfg["hf_id"], split="train")
        total_rows = len(ds)
        print(f"  总行数: {total_rows:,}")
        n_total = min(n_total, total_rows)

        all_emb = np.zeros((n_total, dim), dtype=np.float32)
        np.random.seed(42)
        indices = np.random.permutation(total_rows)[:n_total]

        for i, idx in enumerate(tqdm(indices, desc="  提取向量")):
            all_emb[i] = embedding(ds[int(idx)])

    # 随机打乱 → 切分 train/test
    np.random.seed(42)
    all_emb = all_emb[np.random.permutation(len(all_emb))]

    n_test = min(cfg["n_test"], len(all_emb) // 10)
    n_train = len(all_emb) - n_test
    train = all_emb[:n_train]
    test = all_emb[n_train:n_train + n_test]

    print(f"  训练集: {train.shape}, 测试集: {test.shape}")

    gt = compute_groundtruth(train, test, TOP_K)
    save_dataset(cfg["prefix"], train, test, gt)


def process_hf_bin(cfg):
    """从 HuggingFace Hub 下载预计算好的 raw binary 格式数据集"""
    from huggingface_hub import snapshot_download
    import shutil

    repo_id = cfg["hf_id"]
    prefix = cfg["prefix"]

    paths = dataset_files(prefix)
    # Hub 默认缓存的快照目录以实际提交 SHA 命名，三个文件由同次快照解析取得。
    snapshot = Path(snapshot_download(repo_id=repo_id, repo_type="dataset", revision=cfg.get("revision"),
                                      allow_patterns=[path.name for path in paths.values()]))
    if not valid_revision(snapshot.name):
        raise ValueError("无法识别数据快照提交 (Invalid dataset snapshot commit)")
    downloaded = {key: snapshot / path.name for key, path in paths.items()}
    validate_files(cfg, downloaded)
    for key, local_path in paths.items():
        with downloaded[key].open("rb") as source, atomic_output(local_path) as output:
            shutil.copyfileobj(source, output, length=8 << 20)
        mb = local_path.stat().st_size / 1024 / 1024
        print(f"  [OK] {local_path.name} ({mb:.1f} MB)")
    return snapshot.name


# ══════════════════════════════════════════════════════════════════════
#  主入口
# ══════════════════════════════════════════════════════════════════════

PROCESSORS = {
    "hdf5": process_hdf5,
    "huggingface": process_huggingface,
    "hf_bin": process_hf_bin,
}


def process_one(name, cfg):
    """处理单个数据集"""
    prefix = cfg["prefix"]

    print(f"\n{'=' * 70}")
    print(f"  {cfg['desc']}")
    print(f"  源: {cfg['source']} | 前缀: {prefix}")
    print(f"{'=' * 70}")

    if check_exists(cfg):
        # 打印已有文件大小
        train_mb = (ROOT / f"{prefix}_train.f32").stat().st_size / 1024 / 1024
        print(f"  [跳过] 三文件已存在 (train: {train_mb:.0f} MB)")
        return True

    processor = PROCESSORS.get(cfg["source"])
    if not processor:
        print(f"  [错误] 未知数据源类型: {cfg['source']}")
        return False

    t0 = time.time()
    revision = processor(cfg)
    publish_manifest(cfg, revision)
    print(f"  [完成] 耗时 {time.time() - t0:.1f}s")
    return True


def main():
    # 处理命令行参数
    args = sys.argv[1:]

    if "--list" in args or "-l" in args:
        print("可用数据集:")
        for name, cfg in DATASETS.items():
            manifest = ROOT / f"{cfg['prefix']}_manifest.json"
            status = "有清单" if manifest.is_file() else "待准备"
            print(f"  [{status}] {name:<14} {cfg['desc']}")
        return

    if "--help" in args or "-h" in args:
        print(__doc__)
        return

    names = args if args else list(DATASETS.keys())

    # 验证名称
    for name in names:
        if name not in DATASETS:
            print(f"[错误] 未知数据集: {name}")
            print(f"  可选: {', '.join(DATASETS.keys())}")
            print(f"  用 --list 查看所有数据集")
            sys.exit(1)

    print(f"将处理 {len(names)} 个数据集: {', '.join(names)}")
    print(f"输出目录: {ROOT}")

    ok, fail = 0, 0
    for name in names:
        try:
            if process_one(name, DATASETS[name]):
                ok += 1
            else:
                fail += 1
        except Exception as e:
            print(f"\n  [错误] {name}: {e}")
            import traceback
            traceback.print_exc()
            fail += 1

    print(f"\n{'=' * 70}")
    print(f"  完成! 成功: {ok}, 失败: {fail}")
    print(f"{'=' * 70}")
    if fail:
        sys.exit(1)


if __name__ == "__main__":
    main()
