# Valkey Streams study plan · 2026-12-12 UTC

This is a local prospective plan, not a registered study. The service documentation and
implementation were available during design. No functional outcomes were collected for
this study before this plan. This matters for the deliberately targeted repair below.
The task is to identify useful offline passes for a bounded, single-group queue client.

## Boundary and accounting

* Only a new, locally built Valkey 8.1.13 instance from
  [2427698410](https://github.com/valkey-io/valkey/tree/24276984103ce0a72b004a71d921a53553adbc9d)
  on a private Unix socket. Persistence off, fresh synthetic key per execution.
  No supplied endpoint, authentication, production data or external API. A fresh connection
  reads back the full stream, outstanding owners and delivery counts, and delivery cursor.
  Idle milliseconds are outside the contract. All IDs use explicit milliseconds.
* Every service command counts, including setup, observations, dispatched writes whose
  replies are lost, and retries. A before-send loss costs zero. Metadata checks are separate.
  A probe costs 9 calls (group, five commands, three independent reads).
  Each selector receives the same two sanitized traces and four adaptive probes,
  **54 calls** including the traces. Cache identical deterministic probes across policies.
  Never fill a policy's missing rule from another policy or a held-out result.
  Select using only predicted outcomes, costs and previous observations.
* Acquisition limits per study are 16 metadata and control calls, 256 training calls
  across the shared pool, 32 repair diagnostics, 1,600 calibration calls,
  14,000 test calls, and 160 final regression calls. Abort before exceeding a limit.
  Repeat analyses from saved synthetic observations. Count live reruns separately.
* The spec fixes command shapes and basic transitions. Finite rival rules concern
  ownership, redelivery counters, removal, acknowledgment, explicit and generated IDs,
  and delivery without acknowledgment. Prefer disagreement on predictions per call.
  Compare with seeded uniform selection and greedy new operation/transition coverage.
  Show seeds individually. Also evaluate a spec-only model, an independently written
  queue approximation and the pinned fakeredis implementation. No cost advantage
  claim over baselines that need no training calls.

## Design and falsifiers

The APIs share a deterministic, branching client program, never the reference's realized
requests. A before/after loss hides the response from the client. An unspecified loss
requires both executions. A missing observation or unresolved branch that might change
a verdict requires abstention. An offline pass paired with any non-passing reference
world is adverse for risk. Report explicit reference ambiguity separately. Also look
for the first changed response that affects a branch or check, or the first differing
effect, ignoring unused differences.

The repair challenge tests a tempting extrapolation from ordinary history reads to
history after payload deletion. The source was inspected, so this is an intentional
regression challenge, not a blind bug-discovery claim. Preserve the coarse learner,
fit the split on a dedicated trace, then test a new related workflow after freezing
the repaired model. Never pool regression outcomes with test or calibration.

Partition by whole program and related siblings before running. Calibration chooses
the command-count ceiling from 6, 9, 12, 16, maximizing decisive coverage with zero
adverse calibration passes and at least eight passes, breaking ties toward shorter
limits. No feasible threshold means abstain. Calibration cannot override disagreement.
Freeze the candidate before looking at test outcomes. Use the first seed of the guided
policy as the sole primary method. No choosing a winner on test results.

The synthetic test frame has three strata (publish retry, delivery recovery, cleanup),
64 distinct structural roots each, two related cases per root. Check structural separation.
Draw 56 roots per stratum uniformly without replacement using a seed drawn after
freezing the frame. Evaluate all siblings of each sampled root. The full frame is used
for offline denominators only. Report paired results for the common sample, abstention,
coverage and pass yield. Preserve adverse and missing cases. Do not count variants
as independent replications. A negative or tied result for the selector is publishable.

## Decision rule

For each stratum, mark a sampled root bad if any offline pass in it is adverse.
Invert the hypergeometric lower tail at 0.05/3 to upper-bound bad roots (95% simultaneous
one-sided coverage by a union bound). Charge up to two adverse passes per bad root,
capped at actual offline passes. Weight adverse fractions and offline pass fractions
by incoming traffic (35%, 40%, 25%) **before** dividing. Also show the worst supported
mixture and sensitivity to related and ambiguous cases. This design-based statement
requires no independence between siblings or programs, only the specified random
sampling of a frozen finite frame. No inference to production or other services.

Require an upper bound at most 5%, decisive coverage at least 60% and pass yield at
least 25% in each stratum. Suppress break-even below supported risk or coverage.
Estimate call break-even only under stated adoption and fallback assumptions. Failures
and abstentions fall back to the reference. This is a count of calls, not measured
time, money or the cost of missed bugs. Report material deviations and retest after fixes.

## Execution notes before test readback

The local runtime denied both Unix and TCP listeners. The collection transport therefore
uses the unchanged server binary with an in-process test module, loaded before listener
initialization with port zero and persistence disabled. Each ValkeyModule_Call invokes
a native command. The observer issues its own calls through the same pipe. This tests
state semantics, including suppressed responses, without testing packet loss or the
network stack. See studies/pipe.c. The Unix-socket harness is retained for a second
transport check. Both unsuccessful listener attempts ended before functional calls.

Dry runs on the candidate models and fakeredis were used to test the generator, including
a fix for two identical command trees detected before the draw. Those runs are not
reference observations. The sample is random over this authored finite frame only.
The diagnostic captured prefix readbacks. Its 20 calls are excluded from learning.
The learning cache was shared by 30 fixed policy/seed combinations (234 unique calls).
The calibrated primary limit is 16. The model digest, frame digest, random draw and
per-policy thresholds are saved under studies/results before reference test collection.
