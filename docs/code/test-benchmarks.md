---
name: "test-benchmarks"
description: "Benchmarks: seeded in-memory input, median and 99th percentile, stated noise, before and after on one machine. Load when writing a benchmark, claiming a change is faster, or reporting performance numbers"
type: "core"
scope: "global"
---

# Benchmarks

A benchmark reports numbers. It passes or fails only against a target that LNSD set.

## Input and Measurement

- **The input is generated from a seed, in memory.** No network and no disk, whose noise would hide the change.
- **Time each batch on its own and keep every sample.** Report the median and the 99th percentile, never the mean alone: a query that stalls once in a hundred batches has a good mean.
- A benchmark is a plain program, a `[[bench]]` target with `harness = false`. Benchmark frameworks aggregate the samples and report no 99th percentile.

```rust
// ❌ Bad — one total hides the batch that took 200 ms while a merge ran
let start = Instant::now();
for batch in &input { operator.push(batch); }
println!("{:?} per batch", start.elapsed() / input.len() as u32);
```

```rust
// ✅ Good — every batch is a sample, so the slow ones show in the 99th percentile
let mut times: Vec<Duration> = input.iter().map(|batch| time(|| operator.push(batch))).collect();
times.sort_unstable();
println!("median {:?} p99 {:?}", times[times.len() / 2], times[times.len() * 99 / 100]);
```

## Reporting

- **Every number comes with the commit, the machine, the parameters and the seed.** The benchmark prints them.
- **Compare before and after on one machine**, and state the noise: the spread between runs of the same commit. A difference inside the noise is not a result.
- A change with a named performance risk reports its before and after in the PR.
- Benchmarks are not in the normal test run and do not gate CI, because timings on shared runners are too noisy.

## Placement

A benchmark lives in the crate it measures, at `benches/<subject>.rs`.

The rows and the measurements come from one shared support crate, `bench-support`, a dev-dependency created with the first benchmark, so that benchmarks of different layers read the same input and count the same way. It generates token transfers as weighted deltas, takes one sample per batch, and counts peak heap. It does not depend on DataFusion or on the engine.

## Checklist

- [ ] The input comes from a seed and stays in memory
- [ ] The median and the 99th percentile come from one sample per batch
- [ ] The output names the commit, the machine, the parameters and the seed
- [ ] A comparison was made on one machine and states its noise
- [ ] Nothing passes or fails without a target from LNSD

## References

- [test-running](test-running.md) - Related: The command
