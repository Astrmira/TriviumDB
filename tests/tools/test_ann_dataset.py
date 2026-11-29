"""用可手算的数据核对 ANN 参考答案与离线转换产物。"""

import json
from pathlib import Path
import struct
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch
from types import SimpleNamespace

import h5py
import numpy as np

SCRIPTS = Path(__file__).resolve().parents[2] / "scripts"
sys.path.insert(0, str(SCRIPTS))
import convert_hdf5_to_f32 as hdf
import prepare_all
import prepare_msmarco
from ann_dataset import exact_groundtruth


class DatasetContracts(unittest.TestCase):
    def test_cosine_scale_and_ties_across_blocks(self):
        train = np.array([[0, 0], [1e-30, 0], [0.8, 0.6], [1e30, 0], [-1, 0]], dtype="f4")
        test = np.array([[1, 0], [0, 0]], dtype="f4")
        for block in (1, 3, 32):
            np.testing.assert_array_equal(exact_groundtruth(train, test, 4, 1, block),
                                          [[1, 3, 2, 0], [0, 1, 2, 3]])
        np.testing.assert_array_equal(prepare_all.l2_normalize(train)[[1, 3]], [[1, 0], [1, 0]])

    def test_nested_cancellation_keeps_the_true_neighbor(self):
        # 各行点积依次为 0、1、−1、1，两个正分行的范数相同。
        h, m = 2**120, 2**60
        train = np.array([[h, m, 0, -m, -h], [h, m, 1, -m, -h],
                          [h, m, -1, -m, -h], [-h, -m, 1, m, h]], dtype="<f4")
        test = np.ones((1, 5), dtype="<f4")
        for block in (1, 2, 4):
            for k in (1, 2, 4):
                np.testing.assert_array_equal(exact_groundtruth(train, test, k, base_batch=block),
                                              [[1, 3, 0, 2][:k]])

    def test_native_neighbor_ids_and_normalized_manifest(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            src = root / "source.hdf5"
            manifest = root / "native_manifest.json"
            with h5py.File(src, "w") as source:
                source["train"] = np.ones((1001, 1), dtype="<f4")
                source["test"] = np.ones((1, 1), dtype="<f4")
            for bad in (2**32 + 9, -1, 9.5, 2):
                with h5py.File(src, "r+") as source:
                    if "neighbors" in source:
                        del source["neighbors"]
                    source["neighbors"] = np.array([list(range(9)) + [bad]])
                with self.assertRaises(ValueError):
                    hdf.convert_one(src, "native", root, 1001, False)
                self.assertFalse(manifest.exists())
            with h5py.File(src, "r+") as source:
                source["neighbors"][0, -1] = 9
            for last_train, query, expected in [(1, 1, True), (4, 1, False), (1, 3, False)]:
                with h5py.File(src, "r+") as source:
                    source["train"][-1] = last_train
                    source["test"][0] = query
                hdf.convert_one(src, "native", root, 1001, False)
                self.assertIs(json.loads(manifest.read_text())["normalized"], expected)

    def test_embeddings_require_exact_shape_before_assignment(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(prepare_all, "ROOT", Path(tmp)):
            for stream in (True, False):
                for encoded in (True, False):
                    value = "[1]" if encoded else [1]
                    data = SimpleNamespace(load_dataset=lambda *a, **kw: [{"v":value}] * 11)
                    config = dict(prefix="short", dim=3, n_train=10, n_test=1, embedding_col="v",
                                  hf_id="local", streaming=stream, binary_vector=encoded)
                    with patch.dict(sys.modules, {"datasets": data, "tqdm": SimpleNamespace(tqdm=lambda rows, **kw: rows)}):
                        with self.assertRaises(ValueError):
                            prepare_all.process_huggingface(config)
                    self.assertEqual(list(Path(tmp).iterdir()), [])

    def test_binary_snapshot_and_semantic_validation_before_publication(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(prepare_all, "ROOT", Path(tmp)):
            root = Path(tmp)
            snapshot = root / ("5" * 40)
            snapshot.mkdir()
            cfg = dict(source="hf_bin", prefix="bin", dim=1, hf_id="local", desc="sample")
            paths = prepare_all.dataset_files("bin")
            manifest = root / "bin_manifest.json"
            def download(**options):
                self.assertEqual(set(options["allow_patterns"]), {p.name for p in paths.values()})
                return str(snapshot)
            for case in ("train", "test", "duplicates", "valid"):
                train = np.ones(10, dtype="<f4")
                test = np.ones(1, dtype="<f4")
                ids = np.arange(10, dtype="<i4")
                if case == "train":
                    train[7] = np.nan
                if case == "test":
                    test[0] = np.inf
                if case == "duplicates":
                    ids[-1] = 1
                for key, data in (("train", train), ("test", test), ("groundtruth", ids)):
                    data.tofile(snapshot / paths[key].name)
                with patch.dict(sys.modules, {"huggingface_hub": SimpleNamespace(snapshot_download=download)}):
                    if case == "valid":
                        self.assertTrue(prepare_all.process_one("bin", cfg))
                        info = json.loads(manifest.read_text())
                        self.assertEqual(info["source_revision"], snapshot.name)
                        self.assertTrue(prepare_all.check_exists(cfg))
                        for key, path in paths.items():
                            self.assertEqual(path.read_bytes(), (snapshot / path.name).read_bytes())
                        del info["preparation_version"]
                        manifest.write_text(json.dumps(info))
                        self.assertFalse(prepare_all.check_exists(cfg))
                    else:
                        with self.assertRaises(ValueError):
                            prepare_all.process_one("bin", cfg)
                        self.assertFalse(manifest.exists())
                        self.assertFalse(any(p.exists() for p in paths.values()))

    def test_msmarco_consumes_only_the_requested_rows_and_cleans_up(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            args = ["prepare_msmarco", "--output-dir", tmp, "--dim", "2", "--sizes", "2",
                    "--queries", "1", "--top-k", "1"]
            def run(rows):
                with patch.dict(sys.modules, {"datasets": SimpleNamespace(load_dataset=lambda *a, **kw: rows)}), patch.object(sys, "argv", args):
                    prepare_msmarco.main()
            for invalid in ([{"v": [1, 0]}], [{"v": [1, 0]}, {"v": [1]}]):
                with self.assertRaises(ValueError):
                    run(invalid)
                self.assertEqual(list(root.iterdir()), [])
            def stream():
                for v in ([1, 0], [0, 1], [0, 3]):
                    yield {"v": v}
                self.fail("读取了采样上限外的数据")
            run(stream())
            np.testing.assert_array_equal(np.fromfile(root / "msmarco2_groundtruth.i32", dtype="<i4"), [1])
            np.testing.assert_array_equal(np.fromfile(root / "msmarco2_test.f32", dtype="<f4"), [0, 1])

    def test_conversion_verifies_requested_subset_source_and_output_contents(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            source = root / "sample.hdf5"
            train = np.array([[k + 1, 0] for k in range(16)], dtype="<f4")
            with h5py.File(source, "w") as data:
                data["train"] = train
                data["test"] = train[:1]
                data["neighbors"] = np.arange(10, dtype="<i4")[None, :]
            artifact = root / "sample_train.f32"
            for count in (12, 15):
                hdf.convert_one(source, "sample", root, count, False)
                self.assertEqual(artifact.read_bytes(), train[:count].tobytes())
            for damaged in (b"", bytes(artifact.stat().st_size)):
                artifact.write_bytes(damaged)
                hdf.convert_one(source, "sample", root, 15, False)
                self.assertEqual(artifact.read_bytes(), train[:15].tobytes())
            with h5py.File(source, "r+") as data:
                data["train"][0] = [-1, 0]
            hdf.convert_one(source, "sample", root, 15, False)
            ids = np.fromfile(root / "sample_groundtruth.i32", dtype="<i4")
            np.testing.assert_array_equal(ids, np.arange(1, 11))
            with patch.object(hdf, "exact_groundtruth", side_effect=AssertionError("缓存应命中")):
                hdf.convert_one(source, "sample", root, 15, False)

    def test_prepare_requires_source_or_verified_complete_artifacts(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(prepare_all, "ROOT", Path(tmp)):
            cfg = dict(prepare_all.DATASETS["sift128"], dim=2)
            paths = prepare_all.dataset_files(cfg["prefix"])
            for path in paths.values():
                path.touch()
            with self.assertRaises(FileNotFoundError):
                prepare_all.process_one("sift128", cfg)
            source = Path(tmp) / cfg["hdf5"]
            with h5py.File(source, "w") as data:
                data["train"] = np.eye(10, 2, dtype="f4")
                data["test"] = np.array([[1, 0]], dtype="f4")
                data["neighbors"] = np.arange(10, dtype="i4")[None, :]
            self.assertTrue(prepare_all.process_one("sift128", cfg))
            self.assertTrue(prepare_all.check_exists(cfg))
            self.assertEqual(json.loads((Path(tmp) / "sift128_manifest.json").read_text())["n_train"], 10)
            paths["test"].write_bytes(bytes(8))
            self.assertFalse(prepare_all.check_exists(cfg))

    def test_msmarco_verifies_query_offset_and_source_revision(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            args = SimpleNamespace(dim=2, sizes=[2, 4], queries=1, top_k=1, repo_id="sample",
                                   config="docs", split="train", revision="a", embedding_column="vector")
            paths = {key: root / key for key in ("train", "test", "groundtruth")}
            np.eye(2, dtype="<f4").tofile(paths["train"])
            np.array([[1, 0]], dtype="<f4").tofile(paths["test"])
            np.array([[0]], dtype="<i4").tofile(paths["groundtruth"])
            prepare_msmarco.write_manifest(root, "tiny", args, "vector", 2, paths)
            self.assertTrue(prepare_msmarco.cache_matches(root, "tiny", args, 2, paths))
            for changes in ({"sizes": [2]}, {"revision": "b"}, {"embedding_column": "other"}):
                other = SimpleNamespace(**{**vars(args), **changes})
                self.assertFalse(prepare_msmarco.cache_matches(root, "tiny", other, 2, paths))
            for magnitude in (1e-30, 1e30):
                np.testing.assert_array_equal(prepare_msmarco.normalized_vector([magnitude, 0], 2), [1, 0])

    def test_optimized_interpreter_preserves_existing_output_on_bad_input(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for name, data in [("train.f32", 1.), ("test.f32", 2.), ("groundtruth.i32", 0)]:
                (root / ("cohere_" + name)).write_bytes(struct.pack("<i" if name.endswith("i32") else "<f", data))
            args = [sys.executable, "-O", str(SCRIPTS / "convert_to_fbin.py"), "--input-dir", tmp,
                    "--dim", "1", "--train-rows"]
            subprocess.run([*args, "1"], capture_output=True, check=True)
            output = root / "diskann_data" / "data.fbin"
            self.assertNotEqual(subprocess.run([*args, "2"], capture_output=True).returncode, 0)
            self.assertEqual(output.read_bytes(), struct.pack("<iif", 1, 1, 1.))


if __name__ == "__main__":
    unittest.main()
