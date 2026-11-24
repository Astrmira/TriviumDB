#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""确定性准备 MSMARCO Cohere-v3 的 1M/5M QuIVer 评测数据。"""

import argparse
import itertools
import json
import sys
from pathlib import Path

import numpy as np

from ann_dataset import atomic_output, exact_groundtruth, sha256, verified_files


ROOT = Path(__file__).resolve().parent.parent
REPO_ID = "Cohere/msmarco-v2.1-embed-english-v3"


def parse_args():
    parser = argparse.ArgumentParser(description="准备 MSMARCO-1M/5M 与精确 cosine Ground truth")
    parser.add_argument("--output-dir", type=Path, default=ROOT)
    parser.add_argument("--repo-id", default=REPO_ID)
    parser.add_argument("--config", default="passages")
    parser.add_argument("--split", default="train")
    parser.add_argument("--revision")
    parser.add_argument("--embedding-column")
    parser.add_argument("--sizes", type=int, nargs="+", default=[1_000_000, 5_000_000])
    parser.add_argument("--queries", type=int, default=10_000)
    parser.add_argument("--dim", type=int, default=1024)
    parser.add_argument("--top-k", type=int, default=10)
    parser.add_argument("--query-batch", type=int, default=16)
    parser.add_argument("--base-batch", type=int, default=50_000)
    parser.add_argument("--force", action="store_true")
    return parser.parse_args()


def choose_embedding(row, explicit, dim):
    if explicit:
        if explicit not in row:
            raise ValueError(f"指定的 embedding 字段不存在: {explicit}; 可用字段: {', '.join(row)}")
        return explicit
    candidates = []
    for key, value in row.items():
        if isinstance(value, (list, tuple, np.ndarray)) and len(value) == dim:
            candidates.append(key)
    if len(candidates) != 1:
        raise ValueError(f"无法唯一识别 {dim} 维 embedding 字段，候选: {candidates}")
    return candidates[0]


def normalized_vector(value, dim):
    vector = np.asarray(value, dtype=np.float32)
    if vector.shape != (dim,) or not np.isfinite(vector).all():
        raise ValueError(f"embedding 必须是有限的 {dim} 维向量，实际 shape={vector.shape}")
    wide = vector.astype(np.float64)
    norm = np.linalg.norm(wide)
    if norm == 0:
        raise ValueError("embedding 不能是零向量 (Zero embedding not allowed)")
    return (wide / norm).astype("<f4")


def cache_matches(output_dir, prefix, args, size, paths):
    path = output_dir / f"{prefix}_manifest.json"
    if not path.is_file():
        return False
    try:
        info = json.loads(path.read_text(encoding="utf-8"))
    except ValueError:
        return False
    expected = {"prefix": prefix, "reference_precision": "float64", "dim": args.dim,
                "n_train": size, "n_test": args.queries, "groundtruth_k": args.top_k,
                "train_offset": 0, "query_offset": max(args.sizes)}
    if not isinstance(info, dict) or any(info.get(k) != v for k, v in expected.items()):
        return False
    source = info.get("source")
    if not isinstance(source, dict) or any(source.get(key) != value for key, value in
            (("id", args.repo_id), ("config", args.config), ("split", args.split), ("revision", args.revision))):
        return False
    if args.embedding_column and source.get("embedding_column") != args.embedding_column:
        return False
    return verified_files(info, paths, {"train": size * args.dim * 4, "test": args.queries * args.dim * 4,
                                        "groundtruth": args.queries * args.top_k * 4})


def write_manifest(output_dir, prefix, args, embedding_column, n_train, paths):
    manifest = {
        "schema_version": 1,
        "reference_precision": "float64",
        "name": prefix.replace("msmarco", "msmarco-"),
        "prefix": prefix,
        "source": {
            "type": "huggingface",
            "id": args.repo_id,
            "config": args.config,
            "split": args.split,
            "embedding_column": embedding_column,
            "revision": args.revision,
        },
        "metric": "cosine",
        "normalized": True,
        "dim": args.dim,
        "n_train": n_train,
        "n_test": args.queries,
        "groundtruth_k": args.top_k,
        "train_offset": 0,
        "query_offset": max(args.sizes),
        "dtype": {"train": "float32", "test": "float32", "groundtruth": "int32"},
        "byte_order": "little",
        "files": {key: {"name": path.name, "sha256": sha256(path)} for key, path in paths.items()},
    }
    path = output_dir / f"{prefix}_manifest.json"
    with atomic_output(path) as output:
        output.write((json.dumps(manifest, indent=2) + "\n").encode("utf-8"))


def main():
    args = parse_args()
    if min(args.sizes) < args.top_k or min(args.top_k, args.queries, args.dim, args.query_batch, args.base_batch) < 1:
        raise ValueError("sizes、queries 和 dim 参数无效")
    args.output_dir.mkdir(parents=True, exist_ok=True)
    prefixes = {size: (f"msmarco{size // 1_000_000}m" if size % 1_000_000 == 0 else f"msmarco{size}") for size in sorted(set(args.sizes))}
    all_paths = {
        size: {
            "train": args.output_dir / f"{prefixes[size]}_train.f32",
            "test": args.output_dir / f"{prefixes[size]}_test.f32",
            "groundtruth": args.output_dir / f"{prefixes[size]}_groundtruth.i32",
        }
        for size in prefixes
    }
    if not args.force and all(
        cache_matches(args.output_dir, prefixes[size], args, size, paths)
        for size, paths in all_paths.items()
    ):
        print("所有 MSMARCO 产物已存在；使用 --force 重新生成")
        return
    try:
        from datasets import load_dataset
    except ImportError as error:
        raise RuntimeError("需要安装 datasets: python -m pip install datasets") from error
    dataset = load_dataset(
        args.repo_id,
        args.config or None,
        split=args.split,
        streaming=True,
        revision=args.revision,
    )
    iterator = iter(dataset)
    first = next(iterator)
    embedding_column = choose_embedding(first, args.embedding_column, args.dim)
    max_size = max(args.sizes)
    temporary_train = args.output_dir / ".msmarco_train.tmp"
    query_path = args.output_dir / ".msmarco_queries.tmp"
    rows_written = 0
    with temporary_train.open("wb") as train_handle, query_path.open("wb") as query_handle:
        for index, row in enumerate(itertools.chain([first], iterator)):
            vector = normalized_vector(row[embedding_column], args.dim).astype("<f4")
            if index < max_size:
                vector.tofile(train_handle)
            elif index < max_size + args.queries:
                vector.tofile(query_handle)
            else:
                break
            rows_written = index + 1
            if (index + 1) % 100_000 == 0:
                print(f"  已读取 {index + 1}/{max_size + args.queries} 条向量")
    if rows_written < max_size + args.queries:
        raise ValueError(f"数据源不足 {max_size + args.queries} 条向量，实际读取 {rows_written} 条")
    queries = np.memmap(query_path, dtype="<f4", mode="r", shape=(args.queries, args.dim))
    for size, prefix in prefixes.items():
        paths = all_paths[size]
        with temporary_train.open("rb") as source, atomic_output(paths["train"]) as target:
            remaining = size * args.dim * 4
            while remaining:
                block = source.read(min(8 * 1024 * 1024, remaining))
                if not block:
                    raise ValueError("临时训练文件提前结束")
                target.write(block)
                remaining -= len(block)
        with atomic_output(paths["test"]) as target:
            queries.tofile(target)
        train = np.memmap(paths["train"], dtype="<f4", mode="r", shape=(size, args.dim))
        groundtruth = exact_groundtruth(train, queries, args.top_k, args.query_batch, args.base_batch)
        del train
        with atomic_output(paths["groundtruth"]) as target:
            groundtruth.tofile(target)
        write_manifest(args.output_dir, prefix, args, embedding_column, size, paths)
        print(f"  [完成] {prefix}: {size}×{args.dim}, queries={args.queries}, K={args.top_k}")
    del queries
    temporary_train.unlink(missing_ok=True)
    query_path.unlink(missing_ok=True)


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        print(f"[错误] {error}", file=sys.stderr)
        sys.exit(1)
