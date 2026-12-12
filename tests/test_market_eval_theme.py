import numpy as np

from market.eval_theme import matched, one_time, zscore


def test_zscore_gives_correlation():
    X = np.random.default_rng(0).normal(size=(12, 4))
    Z = zscore(X)
    assert np.allclose(Z.T @ Z, np.corrcoef(X.T))
    X[:, 1] = 0.5
    assert np.isnan(zscore(X)[:, 1]).all()


def test_matched_takes_neighbours_in_usual_correlation_only_from_allowed():
    c = np.array([0.1, 0.2, 0.3, 0.4, 0.5, np.nan])
    ok = np.array([True, True, False, True, True, True])
    assert matched(c, np.array([2]), ok).tolist() == [[1, 3]]


def _run(future_follows_now: bool):
    """평소 상관은 잡음, 벡터는 종목 쌍마다 비슷. 다음 60분이 벡터를 따르는 경우와 아닌 경우."""
    rng = np.random.default_rng(1)
    n = 200
    g = np.repeat(np.arange(n // 10), 10)
    V = rng.normal(size=(n // 10, 30))[g] + rng.normal(size=(n, 30)) * 0.1
    same = np.eye(n, dtype=bool)
    h = rng.uniform(-0.2, 0.5, (n, n))
    h = (h + h.T) / 2
    f = np.where(g[:, None] == g[None], 0.8, 0.0) if future_follows_now else h.copy()
    return one_time(V, V, V, {"raw": h}, {"raw": f}, same, rng)


def test_persistence_is_zero_when_future_only_follows_usual_correlation():
    assert abs(_run(False)["raw/now_only_minus_control"]) < 0.01
    r = _run(True)
    assert r["raw/now_only_minus_control"] > 0.5 and r["overlap_after_5m"] == 1.0
