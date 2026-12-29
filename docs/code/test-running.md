---
name: "test-running"
description: "Commands for model tests, model checks, simulations and seed replay, Quint checks, trace replay and benchmarks, and how to read each result. Load when running or reproducing one of these checks"
type: "core"
scope: "global"
---

# Running the Checks

The command for each kind of check and how to read what it prints. The rules for writing them are in the documents under References. The unit, integration and e2e tiers are run through the `/code-test` skill.

`<crate>` is the crate that holds the code, and `<system>` the name of a specification.

## Model Tests and Model Checks

| Check | Command |
|---|---|
| Model tests | `cargo nextest run --profile unit -p <crate> model_` |
| Model checks, small bounds | `cargo nextest run --profile unit -p <crate> check_ --success-output immediate` |
| Model checks, large bounds | `cargo nextest run --profile unit -p <crate> check_ --release --run-ignored only --success-output immediate` |

- A model test that fails prints `minimal failing input`, the shrunk case to keep.
- A model check prints its bounds and the number of unique states. When it fails it prints the counterexample as a list of events, the first at the top. `Discovery for "…" not found` means a `sometimes` property was never reached.

## Simulations

| Check | Command |
|---|---|
| The default seeds | `cargo nextest run --profile simulation` |
| More seeds | `SIM_SEEDS=1000 cargo nextest run --profile simulation --release` |
| One seed again | `SIM_SEED=<seed> cargo nextest run --profile simulation --success-output immediate` |

A failing simulation prints `replay it with SIM_SEED=<seed>`. Add `<test name>` to run one simulation. No chain node is needed.

## Quint

Run these in the Nix shell that has the `quint` program and its Java: `nix develop .#quint`. CI runs `just test-spec`, which has all but the exhaustive ones.

| Check | Command |
|---|---|
| All that CI runs | `just test-spec` |
| Every state of the small file store instances | `just verify-spec` |
| Types | `quint typecheck crates/<crate>/specs/<system>.qnt` |
| Fixed scenarios | `quint test crates/<crate>/specs/<system>_test.qnt` |
| Sampled traces | `quint run crates/<crate>/specs/<system>.qnt --main <instance> --invariants <names> --seed <seed> --max-samples 10000` |
| Every state of an instance | `quint verify crates/<crate>/specs/<system>.qnt --main <instance> --invariants <names> --backend tlc` |
| Every trace up to a length | `quint verify crates/<crate>/specs/<system>.qnt --main <instance> --invariants <names> --max-steps 10` |
| Replay on the Rust core | `cargo nextest run --profile quint -p <crate> --success-output immediate` |

- `quint run` ends with how many traces reached each observation. Zero means the check says nothing about that action. With `--seed`, it runs a single trace unless `--max-samples` is given.
- `--backend tlc` prints the number of distinct states. It ends only if the instance is finite.
- A replay that fails prints `Specification and implementation states diverge`. `QUINT_VERBOSE=1` adds the steps and the difference. The seed to repeat is the one in the test's attribute.
- A replay that fails with only `Quint returned non-zero code` did not run. Check that `quint` comes from the `quint` shell, because an older one cannot parse the specification.

## Benchmarks

| Check | Command |
|---|---|
| Aggregate queries, every case | `just bench` |
| One case | `just bench-case max/skewed/tail` |
| Another input | add `--seed <n>`, `--rows <n>`, or `--large` for ten times the rows |
| Any other benchmark | `cargo bench -p <crate> --bench <subject>` |

- A benchmark prints the commit, the machine, the input, the median and the 99th percentile. Run it twice to see the noise, with nothing else running. On a processor with fast and slow cores, pin it to a fast one: `taskset -c <core> just bench`.
- `just bench` times each case five times and reports the fastest run. `spread` is how much longer the slowest took; a large one means the machine was busy, so run it again.
- A case of `just bench` is `<query>/<shape>/<delivery>`. A wrong name prints the list.
- `backfill` measures large batches into empty state. `tail` and `retract-largest` measure small batches on top of a history that is loaded first and not timed.
- Two runs with the same input hash read the same batches. Numbers with different hashes do not compare.

## Checklist

- [ ] The report gives the command, and the seed or the bounds
- [ ] A check that was skipped because a program is missing is reported as not run

## References

- [test-model](test-model.md) - Related: Model tests
- [test-verification](test-verification.md) - Related: Model checks
- [test-simulation](test-simulation.md) - Related: Simulations
- [test-benchmarks](test-benchmarks.md) - Related: Benchmarks
- [quint-spec](quint-spec.md) - Related: Specifications
- [quint-replay](quint-replay.md) - Related: Trace replay
