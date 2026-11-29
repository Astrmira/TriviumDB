#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""将 VIBE HDF5 数据集转换为 QuIVer 使用的裸二进制格式。"""

import argparse
import json
import sys
from pathlib import Path

import numpy as np

from ann_dataset import (PREPARATION_VERSION, atomic_output, exact_groundtruth, matrix_blocks,
                         sha256, validate_neighbors, verified_files)

if sys.platform == "win32":
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")

try:
    import h5py
except ImportError:
    print("需要安装 h5py: pip install h5py")
    sys.exit(1)

ROOT = Path(__file__).resolve().parent.parent

CONVERSIONS = {
    "arxiv-nomic-768-normalized.hdf5":          "arxiv_nomic",
    "ccnews-nomic-768-normalized.hdf5":         "ccnews_nomic",
    "coco-nomic-768-normalized.hdf5":           "coco_nomic",
    "codesearchnet-jina-768-cosine.hdf5":       "codesearch_jina",
    "gooaq-distilroberta-768-normalized.hdf5":  "gooaq_roberta",
    "landmark-nomic-768-normalized.hdf5":       "landmark_nomic",
    "landmark-dino-768-cosine.hdf5":            "landmark_dino",
}


def parse_args():
    parser = argparse.ArgumentParser(description="转换并校验 VIBE HDF5 数据集")
    parser.add_argument("--input-dir", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path, default=ROOT)
    parser.add_argument("--datasets", nargs="+", choices=sorted(CONVERSIONS), metavar="HDF5")
    parser.add_argument("--max-train", type=int, default=1_000_000)
    parser.add_argument("--force", action="store_true")
    return parser.parse_args()


def validate_arrays(train, test, groundtruth):
    if train.ndim != 2 or test.ndim != 2 or groundtruth.ndim != 2:
        raise ValueError("train、test 和 neighbors 必须是二维数组")
    if train.shape[1] != test.shape[1]:
        raise ValueError("train 与 test 的向量维度不一致")
    if len(test) == 0 or len(train) < 10:
        raise ValueError("数据集必须至少包含一个查询和十个训练向量")
    if groundtruth.shape != (len(test), 10):
        raise ValueError("Ground truth 必须是 Q×10")
    if not np.isfinite(train).all() or not np.isfinite(test).all():
        raise ValueError("向量包含 NaN 或 Inf")
    validate_neighbors(groundtruth, len(train))


def atomic_write(path, array):
    with atomic_output(path) as output:
        array.tofile(output)


def convert_one(src, prefix, output_dir, max_train, force):
    paths = {
        "train": output_dir / f"{prefix}_train.f32",
        "test": output_dir / f"{prefix}_test.f32",
        "groundtruth": output_dir / f"{prefix}_groundtruth.i32",
    }
    manifest_path = output_dir / f"{prefix}_manifest.json"
    if max_train < 10:
        raise ValueError("训练集至少需要十行 (At least ten training rows required)")
    source_info = {"type": "vibe-hdf5", "file": src.name, "sha256": sha256(src)}
    with h5py.File(src, "r") as source:
        missing = {"train", "test", "neighbors"} - set(source.keys())
        if missing:
            raise ValueError(f"{src.name} 缺少字段: {', '.join(sorted(missing))}")
        source_train_count = source["train"].shape[0]
        train_count = min(source_train_count, max_train)
        train_shape, test_shape = source["train"].shape, source["test"].shape
        if (len(train_shape) != 2 or len(test_shape) != 2 or train_shape[1] != test_shape[1]
                or min(train_shape[1], test_shape[0]) < 1 or train_count < 10):
            raise ValueError("训练与查询形状无效 (Invalid training or query shape)")
        dim, n_test = test_shape[1], test_shape[0]
        identity = {"preparation_version": PREPARATION_VERSION, "prefix": prefix, "source": source_info, "max_train": max_train, "dim": dim,
                    "n_train": train_count, "n_test": n_test, "groundtruth_k": 10, "metric": "cosine"}
        sizes = {"train": train_count * dim * 4, "test": n_test * dim * 4, "groundtruth": n_test * 10 * 4}
        if not force and manifest_path.is_file():
            try:
                cache = json.loads(manifest_path.read_text(encoding="utf-8"))
            except (ValueError, UnicodeError):
                cache = None
            if (isinstance(cache, dict) and all(cache.get(k) == v for k, v in identity.items())
                    and verified_files(cache, paths, sizes)):
                print(f"  [已校验] {prefix} (Verified artifacts)")
                return
        train = source["train"][:train_count].astype("<f4")
        test = source["test"][:].astype("<f4")
        neighbors = source["neighbors"][:, :10]
    validate_neighbors(neighbors, source_train_count)
    if neighbors.shape != (n_test, 10):
        raise ValueError("参考答案矩阵尺寸不一致 (Inconsistent ground truth shape)")
    if source_train_count > train_count:
        print(f"  原始 Ground truth 不适用于前 {train_count} 条训练向量，正在重新计算")
        neighbors = exact_groundtruth(train, test)
    else:
        neighbors = neighbors.astype("<i4", copy=False)
    validate_arrays(train, test, neighbors)
    output_dir.mkdir(parents=True, exist_ok=True)
    atomic_write(paths["train"], train)
    atomic_write(paths["test"], test)
    atomic_write(paths["groundtruth"], neighbors)
    manifest = {
        "schema_version": 1,
        "name": prefix.replace("_", "-"),
        **identity,
        "normalized": all(np.allclose(np.linalg.norm(block.astype(np.float64), axis=1), 1.0,
                                      rtol=0., atol=1e-3)
                          for matrix in (train, test) for block in matrix_blocks(matrix)),
        "dtype": {"train": "float32", "test": "float32", "groundtruth": "int32"},
        "byte_order": "little",
        "files": {key: {"name": path.name, "sha256": sha256(path)} for key, path in paths.items()},
    }
    with atomic_output(manifest_path) as output:
        output.write((json.dumps(manifest, indent=2) + "\n").encode("utf-8"))
    print(f"  [完成] {prefix}: train={train.shape}, test={test.shape}, GT={neighbors.shape}")


def main():
    args = parse_args()
    selected = args.datasets or list(CONVERSIONS)
    failed = []
    for hdf5_name in selected:
        src = args.input_dir / hdf5_name
        if not src.exists():
            print(f"  [错误] 输入文件不存在: {src}")
            failed.append(hdf5_name)
            continue
        try:
            convert_one(src, CONVERSIONS[hdf5_name], args.output_dir, args.max_train, args.force)
        except Exception as error:
            print(f"  [错误] {hdf5_name}: {error}")
            failed.append(hdf5_name)
    if failed:
        print(f"转换失败: {', '.join(failed)}")
        sys.exit(1)
    print(f"全部转换完成: {len(selected)}/{len(selected)}")


if __name__ == "__main__":
    main()
