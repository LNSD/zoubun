---
name: "test-model"
description: "Model tests: a naive reference beside the test, seeded property-based input that reaches the hard cases, shrunk failures kept as fixed cases. Load when testing a data structure or operator that has a simpler reference, or using proptest"
type: "core"
scope: "global"
---

# Model Tests

A model test drives an implementation and a simple reference with the same generated input, and compares them after every step. It is owed by a data structure or an operator whose reference is obviously right: a sorted run against a map, an incremental sum against a full recount.

## The Reference

- **Naive on purpose.** It is short enough to be checked by reading. Its speed does not matter.
- **Beside the test**, never in production code.
- **Independent.** It shares no code with the implementation, because a shared helper hides its own bug from the comparison.

## The Input

- **It reaches the cases that matter, and the test names them.** For weighted rows these are retractions, equal values, and weights that cross zero. Random values from a wide range almost never collide, so draw keys and values from a few.
- **It comes from a fixed seed**, so a unit test stays deterministic.
- **A failing case is shrunk and kept** as an ordinary test with the shrunk input written out. Turn off proptest's own persistence: it writes a file into the source tree, and a model test writes nothing to disk.

```rust
// ❌ Bad — a random seed fails one CI run in fifty, and keys from the whole range never meet,
// so the merge of two equal keys shipped untested
proptest! {
    #[test]
    fn merge_matches_the_model(rows in vec((any::<u64>(), 1..9_i64), 0..100)) { /* ... */ }
}
```

```rust
// ✅ Good — fixed seed, no file, and three keys with weights of both signs, so rows cancel often
proptest! {
    #![proptest_config(ProptestConfig {
        rng_seed: RngSeed::Fixed(7),
        failure_persistence: None,
        ..ProptestConfig::default()
    })]

    #[test]
    fn merge_with_retractions_matches_the_sum_per_key(
        rows in vec((0..3_u64, -2..=2_i64), 0..40),
    ) { /* ... */ }
}
```

## Placement

A model test is an in-tree unit test, in a module named `model_<subject>`.

## Checklist

- [ ] The reference is naive, sits beside the test, and shares no code with the implementation
- [ ] The test names the cases its input must reach, and the generator makes them frequent
- [ ] The seed is fixed and proptest's persistence is off
- [ ] Each failure that was found is a fixed case with the shrunk input
- [ ] The module is named `model_<subject>`

## References

- [test-organization](test-organization.md) - Related: The unit tier
- [test-running](test-running.md) - Related: The command

## External References

- [Using Lightweight Formal Methods to Validate a Key-Value Storage Node in Amazon S3](https://doi.org/10.1145/3477132.3483540): reference models in the implementation language and in the code base (§3.2, §8)
- [proptest](https://docs.rs/proptest)
