"""Part 2: duplicate requests and batch latency.

Closed-form answers for all three levels, checked two independent ways:
  1. a brute-force Monte Carlo of whole batches, using common random numbers so the
     baseline and the duplicate strategy see the same original durations, repeated as
     independent replications so the improvement's confidence interval is honest;
  2. a check of the single-request survival function the closed form is built on.

Run: python stats/statistics.py            (about two minutes; needs numpy)
     python stats/statistics.py --quick    (fewer samples)
"""

from __future__ import annotations

import argparse
import math
import time

import numpy as np

LO, HI = 50.0, 400.0  # preprocessing time ~ Uniform(LO, HI), ms
W = HI - LO  # 350
GPU = 1000.0  # ms, fixed
HEDGE = 200.0  # ms, when duplicates start
P = 0.95


# Closed form

def q_of(n: int) -> float:
    """The per-request CDF level whose n-th power is 0.95: F_max(t) = F(t)^n = 0.95."""
    return P ** (1.0 / n)


def p95_baseline(n: int) -> float:
    # F(x) = (x - LO) / W, so the 95th percentile of the max is LO + W * 0.95^(1/n).
    return GPU + LO + W * q_of(n)


def survival_hedged(t: float, h: float = HEDGE) -> float:
    """P(T > t) for one request duplicated at h if still running, T = min(X, h + Y) when X > h.

    For t < h + LO the duplicate cannot have finished yet, so P(T > t) = P(X > t).
    For t >= h + LO both copies must still be running: P(X > t) * P(Y > t - h)."""
    sx = min(1.0, max(0.0, (HI - t) / W))
    if t < h + LO:
        return sx
    sy = min(1.0, max(0.0, (HI - (t - h)) / W))
    return sx * sy


def p95_hedged(n: int, h: float = HEDGE) -> float:
    """Solves survival(t) = 1 - 0.95^(1/n). Near the top, with s = HI - t:
    s * (s + h) = W^2 * (1 - q)  =>  s = (-h + sqrt(h^2 + 4 W^2 (1 - q))) / 2."""
    tail = 1.0 - q_of(n)
    s = (-h + math.sqrt(h * h + 4.0 * W * W * tail)) / 2.0
    t = HI - s
    assert t >= h + LO, "the solution must lie in the region where both copies can be running"
    return GPU + t


def shares(h: float = HEDGE) -> dict[str, float]:
    """Per-request probabilities. None depend on n: they describe one request, not the batch."""
    p_dup = (HI - h) / W  # X > h
    # Duplicate wins when h + Y < X. Integrate over x in (h + LO, HI): P(Y < x - h) = (x - h - LO) / W.
    span = HI - (h + LO)
    p_win = (span * span / 2.0) / (W * W)
    return {"duplicated": p_dup, "duplicate_wins": p_win, "wins_given_duplicated": p_win / p_dup}


def extra_cpu_ms(h: float = HEDGE, cancel_loser: bool = False, grid: int = 4001) -> float:
    """Expected extra CPU time per original request spent on its duplicate."""
    if not cancel_loser:
        return (HI - h) / W * (LO + HI) / 2.0
    # Duplicate runs from h until the first copy finishes: E[min(X, h + Y) - h | X > h] * P(X > h).
    xs = np.linspace(h, HI, grid)
    ys = np.linspace(LO, HI, grid)
    xx, yy = np.meshgrid(xs, ys, indexing="ij")
    run = np.minimum(xx, h + yy) - h
    return float(run.mean() * (HI - h) / W)


# Monte Carlo

def simulate_batches(n: int, batches: int, rng: np.random.Generator, chunk_cells: int = 20_000_000):
    """Batch latencies for both strategies from the same original draws."""
    base = np.empty(batches)
    hedged = np.empty(batches)
    per = max(1, chunk_cells // n)
    dup = wins = 0
    for start in range(0, batches, per):
        b = min(per, batches - start)
        x = rng.uniform(LO, HI, size=(b, n))
        y = rng.uniform(LO, HI, size=(b, n))
        late = x > HEDGE
        t = np.where(late, np.minimum(x, HEDGE + y), x)
        dup += int(late.sum())
        wins += int((late & (HEDGE + y < x)).sum())
        base[start:start + b] = GPU + x.max(axis=1)
        hedged[start:start + b] = GPU + t.max(axis=1)
    total = batches * n
    return base, hedged, dup / total, wins / total, wins / dup


def quantile_ci(sample: np.ndarray, p: float = P, z: float = 1.96) -> tuple[float, float, float]:
    """Point estimate plus a distribution-free 95% CI from order statistics."""
    s = np.sort(sample)
    m = len(s)
    k = p * m
    half = z * math.sqrt(m * p * (1 - p))
    lo, hi = int(max(0, math.floor(k - half))), int(min(m - 1, math.ceil(k + half)))
    return float(np.quantile(s, p)), float(s[lo]), float(s[hi])


def replicated(n: int, batches: int, reps: int, rng: np.random.Generator) -> dict:
    """Runs `reps` independent simulations. The p95 point estimates and their order-statistic CIs
    pool every batch. The improvement's CI comes from the spread of the per-replication
    improvements (Student t), which assumes nothing about how sample quantiles behave."""
    bases, hedgeds, diffs, shares = [], [], [], []
    for _ in range(reps):
        base, hedged, p_dup, p_win, p_cond = simulate_batches(n, batches, rng)
        bases.append(base)
        hedgeds.append(hedged)
        diffs.append(np.quantile(base, P) - np.quantile(hedged, P))
        shares.append((p_dup, p_win, p_cond))
    t975 = {4: 2.776, 9: 2.262, 19: 2.093}.get(reps - 1, 1.96)
    diffs = np.array(diffs)
    return {
        "base": quantile_ci(np.concatenate(bases)),
        "hedged": quantile_ci(np.concatenate(hedgeds)),
        "diff": (float(diffs.mean()), float(t975 * diffs.std(ddof=1) / math.sqrt(reps))),
        "shares": np.mean(shares, axis=0),
    }


def check_survival(rng: np.random.Generator, draws: int) -> float:
    """Largest gap between the simulated and closed-form single-request survival function."""
    x = rng.uniform(LO, HI, draws)
    y = rng.uniform(LO, HI, draws)
    t = np.where(x > HEDGE, np.minimum(x, HEDGE + y), x)
    grid = np.linspace(LO, HI, 141)
    empirical = (t[None, :] > grid[:, None]).mean(axis=1) if draws <= 2_000_000 else np.array([(t > g).mean() for g in grid])
    exact = np.array([survival_hedged(g) for g in grid])
    return float(np.abs(empirical - exact).max())


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--quick", action="store_true")
    parser.add_argument("--seed", type=int, default=20261130)
    args = parser.parse_args()
    rng = np.random.default_rng(args.seed)
    scale = 0.1 if args.quick else 1.0

    print("Closed form")
    for n in (100, 10_000):
        b, h = p95_baseline(n), p95_hedged(n)
        print(f"  n={n:>6}: p95 baseline {b:.6f} ms, with duplicates {h:.6f} ms, improvement {b - h:.6f} ms")
    for name, value in shares().items():
        print(f"  {name:>22}: {100 * value:.6f}%")
    print(f"  extra CPU per original: {extra_cpu_ms():.3f} ms if the loser runs on, "
          f"{extra_cpu_ms(cancel_loser=True):.3f} ms if it is cancelled (mean original: {(LO + HI) / 2:.1f} ms)")
    print("  improvement x n (tends to 262.5 * -ln(0.95) = %.4f):" % (262.5 * -math.log(P)),
          ", ".join(f"n={n}: {(p95_baseline(n) - p95_hedged(n)) * n:.4f}" for n in (10, 100, 1000, 10_000, 100_000)))
    print("  hedge start sweep, n=100:", ", ".join(f"{h:.0f} ms -> {p95_baseline(100) - p95_hedged(100, h):.3f}" for h in (0, 50, 100, 150, 200, 250, 300)))

    print("\nMonte Carlo (common random numbers, 10 independent replications)")
    for n, batches in ((100, int(200_000 * scale)), (10_000, int(50_000 * scale))):
        reps = 10
        started = time.monotonic()
        r = replicated(n, batches, reps, rng)
        (b, blo, bhi), (h, hlo, hhi), (d, dhalf) = r["base"], r["hedged"], r["diff"]
        print(f"  n={n:>6}, {reps} x {batches:,} batches ({time.monotonic() - started:.0f}s):")
        print(f"    p95 baseline {b:.6f} ms  [95% CI {blo:.6f}, {bhi:.6f}]   exact {p95_baseline(n):.6f}")
        print(f"    p95 hedged   {h:.6f} ms  [95% CI {hlo:.6f}, {hhi:.6f}]   exact {p95_hedged(n):.6f}")
        print(f"    improvement  {d:.6f} ms  [95% CI {d - dhalf:.6f}, {d + dhalf:.6f}]   exact {p95_baseline(n) - p95_hedged(n):.6f}")
        p_dup, p_win, p_cond = r["shares"]
        print(f"    duplicated {100 * p_dup:.4f}%, duplicate wins {100 * p_win:.4f}% of originals, {100 * p_cond:.4f}% of duplicated")

    draws = int(20_000_000 * scale)
    print(f"\nSingle-request survival check, {draws:,} draws: max |empirical - exact| = {check_survival(rng, draws):.2e}"
          f" (sampling error is about {1 / math.sqrt(draws):.0e})")


if __name__ == "__main__":
    main()
