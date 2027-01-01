"""Run with python -m unittest discover -s scripts/ann."""
import json
from pathlib import Path
import tempfile
import unittest

import numpy as np

from dataset import SEED, generate, synthetic


class DatasetTest(unittest.TestCase):
    def test_reproducible_held_out_truth(self):
        x = synthetic(440, np.random.default_rng(SEED))
        np.testing.assert_array_equal(x, synthetic(440, np.random.default_rng(SEED)))
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp)
            generate(x, out, count=400, queries=40)
            data = json.loads((out / "queries.json").read_text())
            base = np.fromfile(out / "vectors.f32", dtype="<f4").reshape(data["count"], 25)
        queries = np.asarray(data["queries"], dtype=np.float32)
        points = np.vstack((base, queries))
        self.assertEqual(len(np.unique(points, axis=0)), 440)
        np.testing.assert_allclose(np.linalg.norm(points, axis=1), 1, atol=1e-6)
        self.assertEqual(len(data["truth"]), len(queries))
        for query, top in zip(queries, data["truth"]):
            self.assertEqual(len(set(top)), 10)
            scores = base.astype(np.float64) @ query
            outside = np.delete(scores, top)
            self.assertGreaterEqual(scores[top].min() + 1e-6, outside.max())
