# Using Replica

## From a release

Download the wheel or `replica.pyz` from [GitHub Releases](https://github.com/nazeeh111/Replica/releases).
Check the supplied SHA-256 digest before use. Python 3.11 or later is required.
The wheel installs the command and Python SDK. The archive runs without installation.

```sh
python3 -m pip install --no-index --no-deps replica_streams-0.1.0-py3-none-any.whl
replica example safe-retry | replica check -
replica example uncertain | replica check -
```

The second check deliberately exits 2. With the archive, replace `replica` by
`python3 -I -S replica.pyz`. Available examples are `safe-retry`, `blind-retry`,
`uncertain`, `missing-payload` and `redelivery`. In Python use
`from replica import check, example` and `check(example("safe-retry"))`.

## The contract

Each check creates an empty `jobs` stream and a `team` group at `0-0` with
`XGROUP CREATE jobs team 0-0 MKSTREAM`. Logical time starts at 1000 milliseconds.
This small program publishes a job, delivers it and closes the pending entry.

```json
{
  "name": "dispatch",
  "steps": [
    {"send": ["XADD", "jobs", "$clock-*", "job", "parcel"], "expect": "1000-0"},
    {"send": ["XREADGROUP", "GROUP", "team", "worker", "COUNT", "1", "STREAMS", "jobs", ">"]},
    {"send": ["XACK", "jobs", "team", "1000-0"], "expect": 1}
  ],
  "expect": {"entries": [["1000-0", "parcel"]], "pending": [], "cursor": "1000-0"},
  "forbid": {"jobs": ["duplicate"], "pending": ["1000-0"]}
}
```

Use a JSON file or `replica check -` on stdin. Statements run in sequence. A
`send` is a canonical array of strings. Plain requests check for unexpected
errors. Add `expect` for an exact JSON response, including type. A mismatched
check is recorded and execution continues to collect downstream effects.
A conditional uses `if_reply`, `then` and `else` on the same statement. Each arm
is a list of statements. No caller code or templates execute. The sample
[recovery client](../examples/redelivery.json) decides whether to retry by
reading the remaining jobs.

Use `loss` with an `on_timeout` list for a missing response. `before` suppresses
dispatch. `after` lets the command complete and hides the reply. `either` runs both
from equivalent fresh fixtures. The client sees the same timeout in both worlds.
A pass in one and failure in another yields `unsupported`. A timeout alone never
means the write failed. The viewer labels these schedules **Before processing**
and **After processing**. A processed command may only read the queue or return
an error such as `ID_ORDER`. Compare terminal effects to see what changed.
Faults are deterministic injections at the response boundary. They make no claim about real network delivery or concurrent races.

| Operation | Workflow subset |
| --- | --- |
| XADD | `jobs <ms>-<seq> job <value>`, positive `<ms>-*` or `$clock-*` for a generated sequence. A duplicate explicit ID returns `{"error":"ID_ORDER"}`. |
| XREADGROUP | `GROUP team <consumer> COUNT <n> [NOACK] STREAMS jobs <id>`. Counts 1, 2, 4, 8, 16, 32 or 64. `>` for new work, `0` or `0-0` for history. |
| XDEL, XACK | One complete ID, with group `team` for acknowledgment. |
| XRANGE | `jobs - +` only. The full field list appears in the reply. |
| Logical time | `{"advance_ms":5}` advances this workflow. A clock token becomes `1005-*` on both systems. |

Use canonical unsigned decimal IDs of at most 15 digits per component. A label
has 1–64 ASCII letters, digits or `._:-`. The workflow has at most six nested
branches, one response loss, a worst-case path of 16 steps and a 64 KiB JSON
limit. Unknown fields and commands abstain even in unused branches. Unsupported
examples include other streams, blocking reads, partial ranges, consumer claiming,
retention timers, transactions and pipelines that depend on concurrency.

The terminal `expect` is exact. `entries` lists every surviving [ID, job] and
`pending` every [ID, owner, delivery count], in increasing ID order. `cursor` is
the group's last delivered ID. Extra or missing effects fail. The optional
`forbid.jobs` and `forbid.pending` name forbidden job values and pending IDs.
The observer reads XRANGE, extended XPENDING and XINFO GROUPS after execution.
Idle times and heuristic lag fields do not enter the verdict.

### Did the timeout actually happen?

A timeout statement can sit inside a branch the client never takes. Check
`worlds[].loss` and the `on_timeout` event before treating a pass as evidence
about retry behavior. In current source, a skipped request yields one ordinary
path with `loss: "none"`. The optional `unreached_loss` array names the
schedules that could not occur. If the workflow has no timeout statement, that
array is absent.

Try this from the source checkout without a service.

```sh
python3 -m replica check - <<'JSON'
{
  "steps": [{
    "send": ["XRANGE", "jobs", "-", "+"],
    "if_reply": [],
    "then": [],
    "else": [{
      "send": ["XRANGE", "jobs", "-", "+"],
      "loss": "either",
      "on_timeout": [{"advance_ms": 5}]
    }]
  }],
  "expect": {"entries": [], "pending": [], "cursor": "0-0"}
}
JSON
```

The empty stream matches `[]`. The client takes `then` and skips the request
in `else`. Expect `"outcomes":{"pass":1}` and `"unreached_loss":["before","after"]`.
The pass applies only to the path that ran. To exercise the timeout handler,
move the second request to the matching arm. Both schedules now reach the
request and count separately even though they finish with the same queue.

The [Valkey pending entries](https://valkey.io/commands/xpending/) and
[read-group semantics](https://valkey.io/commands/xreadgroup/) describe the
state checked after execution. As with [ambiguous retries](https://aws.amazon.com/builders-library/making-retries-safe-with-idempotent-APIs/),
a timeout alone cannot tell you which operation reached the service.
The simulator can distinguish those schedules only after the marked request
is reached. In this deterministic one-loss model the prefix before it is shared.

Tagged v0.1.0 files keep their original behavior. They may label an unvisited
timeout with its planned point. Use the source checkout for the explicit
coverage distinction.

## Python and stock clients

```python
import json
from pathlib import Path
from replica import check, Replica

program = json.loads(Path("examples/safe-retry.json").read_text())
result = check(program, target="valkey/8.1.13")
assert result["verdict"] == "pass"

runtime = Replica()
with runtime.listen() as (host, port):
    import valkey  # optional valkey-py client, tested with valkey==6.2.0
    client = valkey.Valkey(host=host, port=port, protocol=2, decode_responses=True)
    client.xgroup_create("jobs", "team", id="0", mkstream=True)
    assert client.xadd("jobs", {"job": "parcel"}) == "1000-0"
    runtime.advance(70)
    runtime.reset()
    assert client.xrange("jobs") == []
```

For an existing process, `replica serve --port 6388` binds only to 127.0.0.1.
The default port is ephemeral. The first stdout line contains the chosen address.
Use RESP2 and no credentials. SELECT 0 through 15 isolates clocks, streams, groups
and identifiers. Connections on the same database share state. `REPLICA RESET`
and `REPLICA ADVANCE 70` affect only the selected database. Each command is atomic.
Use a separate instance for mutually untrusted clients.

The server also accepts PING, TIME, CLIENT SETINFO, XADD with a logical `*`,
XPENDING summary or bounded full-range detail, and XINFO GROUPS projected to
name, pending count and delivery cursor. It supports at most 32 live and 32
pending entries per database. Unsupported commands return a RESP error.
When listeners are unavailable, `Replica.connect()` returns one end of a local
socket pair. See the [real client test](../scripts/check_client.py).
The wire server is for interactive development. A trust verdict requires
`check` with explicit effects and loss semantics.

## Agents

Launch `replica agent` as a local MCP stdio command. It offers one read-only
tool, `replica_check`, with arguments `{"workflow": <program>, "target": "valkey/8.1.13"}`.
It accepts data only. It cannot load files by path, execute a script, or contact
a reference endpoint. Read `structuredContent.verdict`. A successful MCP exchange
can still contain `fail` or `unsupported`. For shell agents, the JSON and exit
code of `replica check -` carry the same decision. [Agent instructions](../integrations/replica/SKILL.md).

For an installed CLI, use the following entry in a host that accepts an
`mcpServers` configuration. Replace the command with the absolute path to
the installed executable if the host does not inherit the virtual environment.

```json
{"mcpServers":{"replica":{"command":"replica","args":["agent"]}}}
```

## Compare against Valkey

Use a checkout for live comparison. Supply only a synthetic workflow. No remote
endpoint is accepted. The build downloads a pinned open-source tree and requires
Git, make and a C compiler. Once built, the comparison stays local.

```sh
sh scripts/build-valkey.sh
REPLICA_TRANSPORT=unix python3 -m studies.compare examples/safe-retry.json
REPLICA_TRANSPORT=unix python3 -m studies.compare examples/uncertain.json
```

The second case returns `unsupported`. Both clients pass when the write did
not reach the server, and both fail if the write committed before the timeout.
The response includes independently executed paths, terminal observations,
the first difference in each loss world, the service build and actual call counts.
When the ordinary socket is unavailable, omit `REPLICA_TRANSPORT=unix` to use
the local [module harness](../studies/pipe.c). The transport changes, while
the commands still run inside Valkey.

This optional diagnostic allows 138 calls at most. Two running-service controls
precede the fixture. Per loss world it allows a group creation, up to 16 commands
with three readbacks after each and three terminal reads. The cost is separate
from learning or the original study. Unknown input, unavailable evidence or a
material discrepancy between the systems withholds a pass. A successful single
comparison never expands the calibrated scope.

## Repair lab

From a checkout, the following runs offline with the Python standard library alone.
Choose an unused output name. The commands never overwrite a file.

```sh
python3 -m replica reproduce
python3 -m replica repair --out repair.json
python3 -m replica retest repair.json
python3 -m replica demo
```

The lab restores an intentionally coarse pre-repair model. It extends the
ordinary redelivery rule to a pending ID whose payload was deleted. The two
sides return the same null payload. At step four XPENDING shows two deliveries
offline versus one in the recorded service. The repair selects between two
counter rules using a separate retention probe. It checks the complete patch
against its pinned evidence before applying it to a fresh in-memory lab.
The original contract must then fail. A second, withheld case includes two
messages, an earlier redelivery, a lost removal and a conditional retry. Its
delivery counts must be two and three. The fresh case passes in both worlds.
The ordinary checker already uses the repaired model. No command enables a
known-bad trust profile.

## Evidence and privacy

`replica evidence` returns the exact target, dated observations, specification
hashes, surviving rules and calibration. Target mismatch, a failed profile
digest check, a clock before collection, or expiry yields unsupported. To test
current behavior, build the matching disposable reference and run the following.

```sh
sh scripts/build-valkey.sh
REPLICA_TRANSPORT=unix python3 -m studies.verify_live --control work/control.json
python3 -m replica check examples/safe-retry.json --control work/control.json
```

Pass the same control to `serve` or the SDK's `control=` argument. Changed
responses, effects, service identity or an invalid date block use. Controls
cannot extend expiry. Offline use cannot discover an unreported server upgrade.
Declare the exact target and repeat validation on change. Hashes detect drift,
not authorship. Historical commands replay the dated evidence even after expiry.

`replica view out.html` embeds the public examples, including both retry policies
under **Lost reply**. With `--workflow case.json`
it also embeds client commands, replies and effects for that workflow. Keep
those files and stdout private when needed. Export uses a fixed package file
list with pinned evidence digests. It never collects the user's home, environment,
open sessions, traces or workflow files.

## Provenance

- [Valkey 8.1.13 source](https://github.com/valkey-io/valkey/tree/24276984103ce0a72b004a71d921a53553adbc9d) and [versioned command specifications](https://github.com/valkey-io/valkey/tree/24276984103ce0a72b004a71d921a53553adbc9d/src/commands) define the reference. [XREADGROUP](https://valkey.io/commands/xreadgroup/), [XDEL](https://valkey.io/commands/xdel/), [XACK](https://valkey.io/commands/xack/) and [XPENDING](https://valkey.io/commands/xpending/) cover the core workflow.
- The [selector](../studies/design.py) specializes [CausalOS recommend](https://github.com/nazeeh111/CausalOS/blob/16ca7d5d6436e40cda8f108d3bd69b627cfb2598/causalos/design.py#L153-L189) for deterministic categorical observations. [MIT notice](../CAUSALOS-LICENSE).
- Replica code is [MIT licensed](../LICENSE). The unmodified [Geist variable font](https://github.com/vercel/geist-font/tree/d07fbc10040381664adb11ca590ba9402ee1914c) and embedded copies use the [SIL Open Font License](../replica/data/OFL.txt).
- The simulator has no Valkey binary or fakeredis dependency. Those projects run separately for evidence collection and fresh comparisons.
