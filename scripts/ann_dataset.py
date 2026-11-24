"""ANN 数据准备共用的余弦参考计算和文件完整性检查。"""

import hashlib
import os
import tempfile
from contextlib import contextmanager
from pathlib import Path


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


def exact_groundtruth(train, test, top_k=10, query_batch=32, base_batch=100_000):
    import numpy as np

    if (train.ndim != 2 or test.ndim != 2 or train.shape[1] != test.shape[1]
            or min(len(test), train.shape[1], top_k, query_batch, base_batch) < 1
            or top_k > len(train) or len(train) > np.iinfo(np.int32).max):
        raise ValueError("参考检索的形状或数量无效 (Invalid reference search dimensions or counts)")
    queries = unit_rows(test)
    best_ids = np.full((len(test), top_k), -1, dtype="<i4")
    best_scores = np.full(best_ids.shape, -np.inf)
    # 每个训练块只归一化一次，限制宽精度临时矩阵的体积。
    block_rows = min(base_batch, max(1, (64 << 20) // (8 * train.shape[1])))
    for base in range(0, len(train), block_rows):
        vectors = unit_rows(train[base:base + block_rows])
        k = min(top_k, len(vectors))
        for start in range(0, len(test), query_batch):
            scores = queries[start:start + query_batch] @ vectors.T
            for index, row in enumerate(scores, start):
                cutoff = np.partition(row, len(row) - k)[-k]
                above = np.flatnonzero(row > cutoff)
                tied = np.flatnonzero(row == cutoff)[:k - len(above)]
                local = np.concatenate((above, tied))
                ids = np.concatenate((best_ids[index], base + local))
                values = np.concatenate((best_scores[index], row[local]))
                keep = np.lexsort((ids, -values))[:top_k]
                best_ids[index] = ids[keep]
                best_scores[index] = values[keep]
    return best_ids
