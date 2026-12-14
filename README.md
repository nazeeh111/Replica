# Replica

**Which offline passes can you trust?** Replica runs branching Valkey Streams
workflows in fresh local state and reads the queue back. It reports `pass`, `fail`
or `unsupported` as JSON. Send unresolved outcomes to a disposable reference.

[Download the CLI, wheel and viewer](https://github.com/nazeeh111/Replica/releases/latest) ·
[Workflow guide](docs/guide.md) · [Paired results](docs/study.md)

A deleted message can still be pending. In the [worked case](examples/missing-payload.json),
the old simulator and Valkey returned the same ID and null payload. Only the delivery
counts differed. Replica catches that false pass by checking the state after the reply.

## Try the repair

Use Python 3.11 or newer. With the release archive, run
`python3 -I -S replica.pyz demo`. No service, keys or runtime packages are needed.
To start from source instead, run the following.

```sh
git clone https://github.com/nazeeh111/Replica.git
cd Replica
python3 -m replica demo
python3 -m replica view evidence.html
```

Open the local HTML file to step through the difference and its repair. The demo
reproduces the old pass against a recorded reference failure, fits one rule from
a separate probe, checks the original again, then passes a new mixed batch under
both loss timings. [Reproduce each stage offline](docs/guide.md#repair-lab).

<details>
<summary>Inspect the false pass in the offline viewer</summary>

![Replica viewer at step four. On the same history read, the old model counted two deliveries and Valkey counted one. The expected and observed pending entries differ.](docs/viewer.png)

</details>

## Install and check a workflow

```sh
python3 -m venv .venv
. .venv/bin/activate
python -m pip install .
replica example safe-retry | replica check -
replica export replica.pyz
python -I -S replica.pyz benchmark
```

| Check | Exit | How to act |
| --- | ---: | --- |
| [pass](examples/safe-retry.json) | 0 | All reachable outcomes satisfy the stated checks within the pinned profile. |
| [fail](examples/blind-retry.json) | 1 | Inspect the mismatched reply or effect. |
| [unsupported](examples/uncertain.json) | 2 | Run against a real disposable instance. Never silently promote to pass. |

**Check which branch ran.** A conditional can skip the request chosen for a
timeout. Current source reports one ordinary path and lists the missed schedules
in `unreached_loss`. A pass on that path leaves recovery untested.
[Run a conditional example](docs/guide.md#did-the-timeout-actually-happen).

Use **Lost reply** in the viewer to compare a blind retry with reading the stream
first. The [comparison command](docs/guide.md#compare-against-valkey) runs a
synthetic workflow on both systems and traces the first consequential difference.

The CLI, [Python SDK, MCP tool and loopback server](docs/guide.md) share the same
local engine. Use `replica evidence` to inspect the probes, command specification
hashes, calibration and expiry. The default profile targets **Valkey 8.1.13**
with one stream, one group, sequential operations, a 16-step ceiling and at most
one lost response. It expires on **2027-03-12 UTC**. Historical replay remains available.

## What the sample supports

On 336 synthetic workflows sampled in related pairs, the frozen model returned
**168 passes, 112 failures and 56 abstentions**. No offline pass had a non-passing
reference outcome. The one-sided 95% upper bound is **3.125%** for the specified
finite workload, with a 50% pass yield. The traffic-weighted decisive coverage
was 81.25%. These figures do not certify arbitrary clients or production traffic.

[Read the comparison and assumptions](docs/study.md) ·
[Replay the full study](docs/study.md#replay) ·
[Inspect every pair](studies/results/pairs.csv) ·
[Machine-readable report](studies/results/report.json) ·
[CI runs](https://github.com/nazeeh111/Replica/actions/workflows/verify.yml)

Replica contains synthetic observations only. Keep reports created from private
workflows private. See [scope, provenance and licensing](docs/guide.md#provenance).
