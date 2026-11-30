# Part 2: Duplicate requests and batch latency

All numbers below are exact (closed form). [`stats/statistics.py`](stats/statistics.py) computes them and checks them against a brute-force Monte Carlo simulation; its output is reproduced at the end.

```bash
python stats/statistics.py          # about a minute and a half, needs numpy
```

## Answers at a glance

| | n = 100 | n = 10,000 |
|---|---|---|
| p95 batch latency, no duplicates | **1399.820520 ms** | **1399.998205 ms** |
| p95 batch latency, duplicates at 200 ms | **1399.686401 ms** | **1399.996858 ms** |
| Improvement | **0.134119 ms** | **0.001346 ms** |
| Original requests that get a duplicate (of all originals) | **57.142857%** | same |
| Duplicate finishes first (of all originals) | **9.183673%** | same |
| Duplicate finishes first (of originals that got a duplicate) | **16.071429%** | same |

Short version: duplicating at 200 ms buys about a tenth of a millisecond at n = 100, about a thousandth at n = 10,000, and costs 23% to 57% more CPU. I would not ship it.

## Setup and notation

- `X` is one request's preprocessing time, `X ~ Uniform(50, 400)` ms, so `F(x) = (x - 50) / 350` and the survival function is `S(x) = (400 - x) / 350` on `[50, 400]`.
- `Y` is a duplicate's own duration, also `Uniform(50, 400)`, measured from its start at 200 ms.
- All `X_i`, `Y_i` are independent. Ties have probability zero.
- The GPU starts when the last request is preprocessed, so **batch latency = max_i T_i + 1000 ms**, where `T_i` is request `i`'s preprocessing completion time.
- For a batch of `n` independent requests, `P(max_i T_i <= t) = F_T(t)^n`. The p95 is the `t` where this equals 0.95, which is where a single request's survival function equals

  `eps(n) = 1 - 0.95^(1/n)`

  So the 95th percentile of the batch is the `(1 - eps)` quantile of **one** request. With `eps(100) = 0.000512801` and `eps(10000) = 0.00000512932`, the p95 lives in the extreme top of a single request's distribution. That one fact explains every result below.

## Level 1: Baseline

The batch is ready at `M = max_i X_i`. By independence,

```
P(M <= m) = F(m)^n = ((m - 50) / 350)^n
```

Setting this to 0.95:

```
m95 = 50 + 350 * 0.95^(1/n)
```

For n = 100: `0.95^(1/100) = e^(ln 0.95 / 100) = e^(-0.000512933) = 0.999487198`, so `m95 = 50 + 349.820520 = 399.820520 ms`.

**p95 batch latency = 1399.820520 ms.**

The batch-completion density is `f_M(m) = n F(m)^(n-1) / 350`. It piles up against the 400 ms ceiling: the mean of `M` is `50 + 350 n/(n+1) = 396.535 ms`, the median is `50 + 350 * 0.5^(1/100) = 397.582 ms`, and the p95 is only 0.18 ms below the ceiling.

## Level 2: Duplicate unfinished requests at 200 ms

### Distribution of one request's completion time

If `X <= 200`, the original finishes before the check and `T = X`. Otherwise a duplicate starts at 200 and `T = min(X, 200 + Y)`. For `t >= 200` the request is still unfinished at `t` only if both copies are:

```
P(T > t) = P(X > t) * P(200 + Y > t)
```

The duplicate cannot finish before 200 + 50 = 250 ms. That gives:

```
S_T(t) = (400 - t) / 350                       for 50 <= t < 250
S_T(t) = (400 - t)(600 - t) / 350^2            for 250 <= t <= 400
```

The second factor, `(600 - t) / 350`, is the chance that the duplicate is also still running at `t`. That is how much of the tail the duplicate removes.

### New p95

Solve `S_T(t) = eps(n)` in the upper region. With `s = 400 - t`:

```
s (s + 200) = 350^2 * eps     =>     s = -100 + sqrt(100^2 + 122500 * eps)
```

For n = 100: `122500 * 0.000512801 = 62.8182`, `s = -100 + sqrt(10062.8182) = 0.313599`, so `t95 = 399.686401 ms`. The solution is above 250 ms, so it is in the region the formula assumes.

1. **New p95 = 1399.686401 ms, an improvement of 0.134119 ms** over Level 1. The later start of the duplicate is built in: it can only finish after `200 + Y`.

2. **Share of originals that get a duplicate:** `P(X > 200) = 200 / 350 = 4/7 =` **57.142857% of all original requests** (57.1 of 100 on average).

3. **Duplicate finishes first, as a share of all originals:** we need `X > 200 + Y`, which needs `X > 250`:

   ```
   P = integral from 250 to 400 of P(Y < x - 200) dx/350
     = integral from 250 to 400 of (x - 250)/350 dx/350
     = 150^2 / (2 * 350^2) = 9/98
   ```

   **9.183673% of all original requests** (9.2 of 100 on average).

4. **Duplicate finishes first, among requests that got one:** `(9/98) / (4/7) = 9/56 =` **16.071429% of duplicated requests**. Most duplicates lose because they start 200 ms late: the original has already used up part of its time.

## Level 3: A larger batch (n = 10,000)

1. **p95 values.** `eps(10000) = 1 - 0.95^(1/10000) = 0.00000512932`.
   - Without duplicates: `m95 = 50 + 350 * 0.95^(1/10000) = 399.998205`, so **p95 = 1399.998205 ms**.
   - With duplicates: `s = -100 + sqrt(10000 + 122500 * eps) = 0.003142`, so **p95 = 1399.996858 ms**.
   - **Improvement: 0.001346 ms**, 100 times smaller than at n = 100.

2. **The three percentages do not change.** They are probabilities about one request, decided only by its own `X` and `Y`. Batch size changes how many requests there are, not what happens to each one. The expected counts scale (5,714 duplicates, 918 duplicate wins), but the shares stay at 57.142857%, 9.183673% and 16.071429%.

3. **How batch size affects the benefit.** As `n` grows, `eps -> -ln(0.95)/n`, so the p95 sits deeper in the single-request tail. In that tail, near 400 ms, the duplicate cuts the tail probability by the factor `(600 - t)/350 -> 200/350 = 4/7`. It cannot do better, because a duplicate that started at 200 ms has only a 4/7 chance of still running at 400. Cutting tail probability by a constant factor moves the quantile from `350 eps` below the ceiling to `612.5 eps` below it, so:

   ```
   improvement ~= 262.5 * eps ~= 262.5 * (-ln 0.95) / n = 13.46 / n  ms
   ```

   | n | 10 | 100 | 1,000 | 10,000 | 100,000 |
   |---|---|---|---|---|---|
   | improvement x n (ms) | 12.95 | 13.41 | 13.46 | 13.46 | 13.46 |

   **The benefit shrinks like 1/n.** The deeper reason is that preprocessing is *bounded* at 400 ms. Duplicates cannot lower that ceiling (the original always finishes by 400), and in a large batch it is nearly certain that some request runs to within a hair of 400. Batch latency is stuck at about 1400 ms either way.

   **Would I implement it? No.** At n = 100 it saves 0.0096% of the latency; at n = 10,000 less than one microsecond. The cost is real:

   - 57% of requests run twice. If the losing copy runs to completion, that is 128.6 ms of extra CPU per request on top of the 225 ms mean (+57%). Even if the loser is cancelled the moment the winner finishes, it is 52.5 ms (+23%).
   - Under real load that extra CPU slows everything else, which the "no contention" assumption hides.

   Hedging earlier helps more, but never enough at this cost. Here is the n = 100 improvement by duplicate start time:

   | duplicate at | 0 ms | 50 ms | 100 ms | 150 ms | 200 ms | 250 ms | 300 ms |
   |---|---|---|---|---|---|---|---|
   | p95 improvement | 7.746 ms | 1.047 ms | 0.445 ms | 0.238 ms | 0.134 ms | 0.072 ms | 0.030 ms |

   Even running every request twice from the start (0 ms) saves 7.7 ms, about 0.6%, for 100% more CPU.

   **When duplicates do pay off:** latency distributions with long, unbounded tails (GC pauses, packet loss, a slow disk, a noisy neighbour). There, a straggler can be 10x the median and a second copy truncates the tail. That is the "Tail at Scale" setting (Dean and Barroso, 2013), where hedged requests are standard. With a uniform distribution there is no tail to truncate. The better levers for this pipeline are a deadline on the batch (send stragglers to the next one), pipelining GPU work so it does not wait for the slowest request, or reducing preprocessing variance itself.

## Verification

Two independent checks, in [`stats/statistics.py`](stats/statistics.py):

1. **Brute-force Monte Carlo of whole batches.** Each simulated batch draws every `X_i` and `Y_i`, applies the duplicate rule literally, and takes the max. Both strategies use **the same original draws** (common random numbers), so their difference has far less noise than two independent runs would. The simulation runs as 10 independent replications (2,000,000 batches in total at n = 100, 500,000 at n = 10,000, which is 5 billion request draws). The p95 confidence intervals come from order statistics on the pooled batches (distribution-free). The improvement's interval comes from the spread of the 10 per-replication improvements (Student t), so it does not rely on any assumption about how sample quantiles behave.
2. **The single-request survival function** `S_T(t)` is checked on a 141-point grid against 20 million simulated requests.

Output of `python stats/statistics.py` (seed 20261130):

```
Closed form
  n=   100: p95 baseline 1399.820520 ms, with duplicates 1399.686401 ms, improvement 0.134119 ms
  n= 10000: p95 baseline 1399.998205 ms, with duplicates 1399.996858 ms, improvement 0.001346 ms
              duplicated: 57.142857%
          duplicate_wins: 9.183673%
   wins_given_duplicated: 16.071429%
  extra CPU per original: 128.571 ms if the loser runs on, 52.547 ms if it is cancelled (mean original: 225.0 ms)
  improvement x n (tends to 262.5 * -ln(0.95) = 13.4645): n=10: 12.9538, n=100: 13.4119, n=1000: 13.4592, n=10000: 13.4640, n=100000: 13.4644
  hedge start sweep, n=100: 0 ms -> 7.746, 50 ms -> 1.047, 100 ms -> 0.445, 150 ms -> 0.238, 200 ms -> 0.134, 250 ms -> 0.072, 300 ms -> 0.030

Monte Carlo (common random numbers, 10 independent replications)
  n=   100, 10 x 200,000 batches (2s):
    p95 baseline 1399.820843 ms  [95% CI 1399.819795, 1399.821972]   exact 1399.820520
    p95 hedged   1399.688018 ms  [95% CI 1399.686127, 1399.689935]   exact 1399.686401
    improvement  0.132837 ms  [95% CI 0.131283, 0.134390]   exact 0.134119
    duplicated 57.1424%, duplicate wins 9.1821% of originals, 16.0688% of duplicated
  n= 10000, 10 x 50,000 batches (58s):
    p95 baseline 1399.998185 ms  [95% CI 1399.998163, 1399.998209]   exact 1399.998205
    p95 hedged   1399.996831 ms  [95% CI 1399.996790, 1399.996873]   exact 1399.996858
    improvement  0.001353 ms  [95% CI 0.001307, 0.001399]   exact 0.001346
    duplicated 57.1418%, duplicate wins 9.1836% of originals, 16.0717% of duplicated

Single-request survival check, 20,000,000 draws: max |empirical - exact| = 1.72e-04 (sampling error is about 2e-04)
```

Every closed-form value falls inside its 95% Monte Carlo interval, and the three simulated shares match 4/7, 9/98 and 9/56 to three or four significant figures. At n = 10,000 the improvement is about 1.3 microseconds, close to what even 5 billion draws can resolve. That is why the exact derivation is the answer and the simulation is the check: an earlier run with a fifth of the batches put that interval slightly off the exact value, which is the 1-in-20 miss a 95% interval should produce, and the reason for the larger run.
