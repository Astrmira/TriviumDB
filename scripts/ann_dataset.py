"""ANN 数据准备共用的余弦参考计算和文件完整性检查。"""

import hashlib
import math
import os
import tempfile
from contextlib import contextmanager
from pathlib import Path

# 数据准备语义改变时，旧清单应重新校验或生成。
PREPARATION_VERSION = 2


@contextmanager
def atomic_output(path):
    """仅在输出完整关闭后替换目标，失败时保留已有制品。"""
    target = tempfile.NamedTemporaryFile(dir=path.parent, delete=False)
    temporary = Path(target.name)
    try:
        with target:
            yield target
        os.replace(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)


def sha256(path):
    digest = hashlib.sha256()
    with Path(path).open("rb") as source:
        for block in iter(lambda: source.read(8 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def verified_files(manifest, paths, sizes):
    files = manifest.get("files")
    if not isinstance(files, dict):
        return False
    for key, path in paths.items():
        entry = files.get(key)
        if (not isinstance(entry, dict) or entry.get("name") != path.name
                or not path.is_file() or path.stat().st_size != sizes[key]
                or entry.get("sha256") != sha256(path)):
            return False
    return True


def unit_rows(rows):
    """宽精度覆盖全部有限 f32 输入，零向量沿用零余弦约定。"""
    import numpy as np

    wide = np.array(rows, dtype=np.float64, copy=True)
    if wide.ndim != 2 or not np.isfinite(wide).all():
        raise ValueError("需要有限的二维向量矩阵 (Expected a finite vector matrix)")
    norms = np.sqrt(np.einsum("ij,ij->i", wide, wide))[:, None]
    np.divide(wide, norms, out=wide, where=norms != 0)
    return wide


def checked_vector(value, dim):
    import numpy as np

    row = np.asarray(value, dtype=np.float32)
    if row.shape != (dim,) or not np.isfinite(row).all():
        raise ValueError(f"需要有限的 {dim} 维向量 (Expected a finite vector), shape={row.shape}")
    return row


def matrix_blocks(matrix):
    rows = max(1, (8 << 20) // max(1, matrix.shape[1] * 8))
    for start in range(0, len(matrix), rows):
        yield matrix[start:start + rows]


def validate_neighbors(ids, n_train):
    import numpy as np

    if ids.ndim != 2 or ids.dtype.kind not in "iu":
        raise ValueError("近邻 ID 必须为二维整数矩阵 (Expected an integer neighbor matrix)")
    for block in matrix_blocks(ids):
        if (block < 0).any() or (block >= n_train).any() or (block > np.iinfo(np.int32).max).any():
            raise ValueError("近邻 ID 越界 (Neighbor ID out of range)")
        ordered = np.sort(block, axis=1)
        if (ordered[:, 1:] == ordered[:, :-1]).any():
            raise ValueError("同一查询含重复近邻 (Duplicate neighbor in one query)")


def exact_groundtruth(train, test, top_k=10, query_batch=32, base_batch=100_000):
    import numpy as np

    if (train.ndim != 2 or test.ndim != 2 or train.shape[1] != test.shape[1]
            or min(len(test), train.shape[1], top_k, query_batch, base_batch) < 1
            or top_k > len(train) or len(train) > np.iinfo(np.int32).max):
        raise ValueError("参考检索的形状或数量无效 (Invalid reference search dimensions or counts)")
    queries = np.asarray(test, dtype=np.float64)
    if not np.isfinite(queries).all():
        raise ValueError("查询向量必须有限 (Query vectors must be finite)")
    query_norms = [math.sqrt(math.fsum(q * q)) for q in queries]
    best_ids = np.full((len(test), top_k), -1, dtype="<i4")
    best_scores = np.full(best_ids.shape, -np.inf)
    # Cauchy–Schwarz 给出绝对乘积和上界 ||q||·||v||。覆盖点积、范数和除法
    # 的舍入误差，只排除与第 k 名的分差超过两端误差之和的行。
    margin = (8 * train.shape[1] + 16) * np.finfo(np.float64).eps
    block_rows = min(base_batch, max(1, (64 << 20) // (8 * train.shape[1])))
    for base in range(0, len(train), block_rows):
        vectors = np.asarray(train[base:base + block_rows], dtype=np.float64)
        if not np.isfinite(vectors).all():
            raise ValueError("训练向量必须有限 (Training vectors must be finite)")
        norms = np.sqrt(np.einsum("ij,ij->i", vectors, vectors))
        divisors = np.where(norms == 0, 1., norms)
        refined_norms = {}
        k = min(top_k, len(vectors))
        for start in range(0, len(test), query_batch):
            scores = (queries[start:start + query_batch] @ vectors.T) / divisors
            for index, row in enumerate(scores, start):
                qnorm = query_norms[index]
                if qnorm == 0:
                    best_ids[index] = np.arange(top_k)
                    continue
                row /= qnorm
                cutoff = np.partition(row, len(row) - k)[-k]
                local = np.flatnonzero(row >= cutoff - 2 * margin)
                # 乘法在原始 f32 值上扩宽，精确表示每个乘积；展开求和保留多次抵消的尾数。
                refined = []
                for i in local:
                    if i not in refined_norms:
                        refined_norms[i] = math.sqrt(math.fsum(vectors[i] * vectors[i]))
                    denom = qnorm * refined_norms[i]
                    score = math.fsum(queries[index] * vectors[i]) / denom if denom else 0.
                    refined.append(min(1., max(-1., score)))
                ids = np.concatenate((best_ids[index], base + local))
                values = np.concatenate((best_scores[index], refined))
                keep = np.lexsort((ids, -values))[:top_k]
                best_ids[index] = ids[keep]
                best_scores[index] = values[keep]
    return best_ids
