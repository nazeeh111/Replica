# When does an offline pass transfer?

The primary candidate made 168 passes on 336 sampled workflows. All 168 passed
on a disposable instance of Valkey 8.1.13. An additional 112 workflows failed
on both systems. In the remaining 56, the reference outcome depended on when
a response was lost. Replica returned unsupported for each.

This is a designed experiment on a frozen set of queue programs. It does not
estimate risk for a new application. There are no production traces, payments,
live endpoints or time savings in these results.

## Paired decisions

Each row uses the **same 336 workflows**. The three learned methods show the
prespecified first seed (17). Adverse means a pass paired with a reference
failure or ambiguity. False failure means a failure paired with a reference pass.

| Method | Training calls | Pass | Fail | Unsupported | Pass yield | Adverse | False failure |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Disagreement | 54 | 168 | 112 | 56 | 50.0% | 0 | 0 |
| Random | 54 | 91 | 112 | 133 | 27.1% | 0 | 0 |
| Coverage | 54 | 91 | 112 | 133 | 27.1% | 0 | 0 |
| Spec only | 0 | 168 | 112 | 56 | 50.0% | 28 | 28 |
| Handwritten | 0 | 84 | 209 | 43 | 25.0% | 0 | 84 |
| fakeredis 2.41.0 | 0 | 168 | 112 | 56 | 50.0% | 28 | 28 |

Guided selection increased the number of usable passes here. Random and coverage
also produced zero adverse passes. Across ten seeds, guided averaged 168 passes
(range 168–168), random 83.7 (58–112), and coverage 82.9 (66–91). The repeated
seeds reuse the same outcomes. They add no independent evidence to the risk bound.
Spec and fakeredis made identical verdicts on this sample. Their 28 adverse
cases all occurred in cleanup. The handwritten model eagerly drops pending
entries on deletion and rejects many good workflows. Its matrix includes 13
failures on ambiguous references.

[All per-case decisions](../studies/results/pairs.csv) ·
[Every matrix and seed](../studies/results/report.json) ·
[Reference observations](../studies/results/test.jsonl) ·
[Independent twin observations](../studies/results/twin.jsonl)

## What was learned

The [study plan](protocol.md) preceded functional collection. The command grammar
and basic semantics were written from pinned upstream specifications and source.
The learner compares 1,024 combinations of ten binary choices. An observation
retains exactly the models that predict every response and projected effect.
A contradiction stops fitting. A surviving ambiguity that changes a decision
requires abstention. A single surviving model is a statement about this finite
family. Other plausible behaviors can still be missing.

Every selector receives the ordinary and deleted-history traces, then buys
four more experiments. Each experiment costs one group creation, five client
commands, and three readbacks. The [CausalOS adaptation](../studies/design.py)
uses entropy of predicted reply and effect partitions per call. Models start
with equal mass and supported observations are deterministic. Random samples
without replacement. Coverage maximizes new operation modes and adjacent
transitions. Shared trace reuse reduces physical calls without giving any
selector access to another's outcomes. Ten seeds per method use 26 unique
probes in all. The shared deletion probe teaches the repair to every learner.
The comparison does not show that the guided selector discovered the repair.

The [calibration set](../studies/results/calibration.jsonl) has 40 separate batch
acknowledgment programs. It chooses the most decisive eligible horizon. The
primary method made 20 calibration passes with no adverse outcomes at 16 steps.
The shortest eligible limit is 9. The selected limit cannot override disagreement.

The [original source checkpoint](https://github.com/nazeeh111/Replica/commit/882d150f608f0581e66ff74fb8ed4edc2fab8c52)
includes the profile, draw and generator before reference test collection. The
first draw file did not hash the complete prediction vector. After collection,
we regenerated all 384 offline labels from that checkpoint and compared their
digest with the current engine. The replay enforces this match. New studies
seal predictions **before** drawing. These local records are reproducibility
checks, not an independent timestamp or blinded registration. Dry runs and
the deliberately targeted deletion challenge are described in the plan.

## How the bound works

The finite population contains 64 distinct structural roots in each of three
strata. Each root contributes two related workflows. The test draw takes 56
roots per stratum uniformly without replacement, including both siblings. The
384 offline predictions supply known denominators. The other 48 reference
outcomes are left unobserved. Within a stratum each workflow has equal weight.

A root is adverse when **any** offline pass in it has **any** non-passing
reference outcome. For each stratum invert the exact hypergeometric lower tail
at 0.05/3. This gives simultaneous one-sided 95% coverage by a union bound,
without assuming the siblings or different programs fail independently. With
zero observed adverse roots, missing one bad root has probability 8/64. Missing
two has probability (8/64)(7/63), which is below 0.05/3. The upper count is
one adverse root in each stratum. Charge two adverse passes to each such root,
capped at the number of unobserved passes. There are 64 offline passes per stratum.

| Stratum | Incoming share | Decisive coverage | Pass yield | Upper risk among passes |
| --- | ---: | ---: | ---: | ---: |
| Publish retry | 35% | 75% | 50% | 3.125% |
| Delivery recovery | 40% | 75% | 50% | 3.125% |
| Cleanup | 25% | 100% | 50% | 3.125% |

Divide the traffic-weighted adverse fraction by the traffic-weighted offline
pass fraction. The resulting **3.125% upper bound** is unchanged at the worst
mix of these three strata. The balanced sample's 83.33% decisive coverage becomes
81.25% at the stated mix. This is a finite-population bound for the primary
model only. Changed within-stratum traffic, new code or another backend require
a new evaluation.

**Sensitivity.** All 56 ambiguous references paired with abstention. Even a
favorable treatment of those cases leaves primary adverse passes at zero.
Each of the 192 roots has exactly one offline pass, so a post hoc cap of one
adverse pass per unseen bad root would yield 1.5625%. The gate uses the planned
two-sibling charge. It does not use this tighter exploratory result.

## Call break-even

Require at least 60% decisive coverage, at least 25% pass yield and risk at most
5% in every stratum. There is **no supported estimate at 1% or 2%**. At 5%,
charging all 7,060 collection calls, full adoption would break even by **3,530
incoming workflows** in expectation. This assumes every pass replaces at least
four reference commands (setup and three reads), other cases always fall back,
and traffic follows the fixed frame. The arithmetic is 7,060 / (0.5 × 4).
Extra CI repetitions and revalidations must be added for a deployment that
pays for those. This ignores compute cost, failure impact and latency.

| Phase | Physical calls |
| --- | ---: |
| Version and empty-database controls | 6 |
| Shared learning cache | 234 |
| False-pass diagnosis with prefix readbacks | 20 |
| Calibration | 830 |
| Reference tests | 5,948 |
| Fresh regression | 22 |

## Replay

```sh
python3 -m replica benchmark
python3 -m studies.report
python3 -m unittest discover -v
```

The first command also works in the exported archive and reruns the primary
client on the 336 sampled inputs. The second reconstructs selection for all 30
runs, recalibrates from recorded responses, independently branches through
stored reference and twin receipts, recomputes every paired matrix and checks
the CSV and report byte for byte. It checks every recorded request and requires
complete tapes, including before-send and after-commit worlds. Offline client
predictions never read their paired reference tapes.

For fresh independent checks in an isolated development environment, run these
commands from the repository root. Git, make and a C compiler are required.
The build pins the upstream commit and keeps all downloads under ignored work/.
Only newly started local services are supported.

```sh
python -m pip install -r studies/requirements.txt
python -m studies.report --live-twin
python -m scripts.check_client --tcp
sh scripts/build-valkey.sh
REPLICA_TRANSPORT=unix python -m studies.verify_live
```

A live verification reissues the 7,060 calls and compares every normalized
observation. The original collection used the unmodified server with the
[study-only pipe module](../studies/pipe.c). This runs native commands on
a new disposable database while loading the module, before listening. The
Unix transport instead starts an ordinary server without the module and uses
a second connection for effect reads. Both discard idle milliseconds and
normalize the fresh key and projected group cursor. The intentionally hidden
reply never reaches the retry policy. Timings and real packet loss are outside
the claim.

To collect a new study in an unused work/study directory, run
`python -m studies.acquire`, `python -m studies.freeze`, `python -m studies.evaluate`
and `python -m studies.report --data work/study --write` in order. They use the
pipe module by default. Set REPLICA_TRANSPORT=unix for all stages to use
sockets. The new draw may change the sample. Recollection never replaces
the packaged trust profile.
