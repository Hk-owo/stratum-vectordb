"""Generate one-vector documents and exact cosine neighbors for TestANN."""
import argparse
import json
from pathlib import Path

import numpy as np

SEED = 20261229
POOL = 100_000


def glove(path):
    import h5py
    with h5py.File(path, "r") as data:
        x = data["train"][:POOL]
    assert x.shape == (POOL, 25)
    return x


def synthetic(n, rng):
    # Same width as GloVe-25. Split after combining so queries are held out
    # and include each distribution. No duplicate or self queries.
    from sklearn.datasets import make_blobs, make_swiss_roll

    k = n // 4
    centers = rng.normal(size=(24, 25))
    blobs, _ = make_blobs(n_samples=k, centers=centers, random_state=SEED,
                          cluster_std=np.geomspace(0.04, 1.5, 24))
    roll, _ = make_swiss_roll(n_samples=k, noise=0.3, random_state=SEED)
    manifold = (roll - roll.mean(axis=0)) @ rng.normal(size=(3, 25))
    # Near-duplicate pairs with shared directions, plus unstructured distractors.
    twins = rng.normal(size=((k+1)//2, 25)).repeat(2, axis=0)[:k]
    twins += rng.normal(scale=0.015, size=twins.shape)
    return np.vstack([blobs, manifold, twins, rng.normal(size=(n-3*k, 25))])


def generate(x, out, count=10000, queries=1000):
    rng = np.random.default_rng(SEED)
    x = x[rng.choice(len(x), count+queries, replace=False)].astype('<f4')
    norm = np.linalg.norm(x, axis=1, keepdims=True)
    if not np.isfinite(norm).all() or np.any(norm == 0):
        raise ValueError('invalid vector')
    x /= norm
    assert len(np.unique(x, axis=0)) == len(x)
    base, query = x[:count], x[count:]
    # Only the restricted corpus is indexed. Recompute ground truth for it.
    truth = []
    for batch in np.array_split(query, 10):
        scores = batch @ base.T
        truth.extend(np.argsort(-scores, axis=1, kind="stable")[:, :10].tolist())
    out.mkdir(parents=True, exist_ok=True)
    base.tofile(out / 'vectors.f32')
    (out / 'queries.json').write_text(json.dumps(dict(count=count, queries=query.tolist(), truth=truth)))


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('out', type=Path)
    parser.add_argument('--glove', type=Path, help='ANN-Benchmarks glove-25-angular.hdf5, otherwise generate a mixture')
    args = parser.parse_args()
    generate(glove(args.glove) if args.glove else synthetic(11000, np.random.default_rng(SEED)), args.out)
