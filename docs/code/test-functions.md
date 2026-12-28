---
name: "test-functions"
description: "Test naming conventions, function structure, Given-When-Then, async tests, assertions, forbidden patterns. Load when writing or reviewing test functions"
type: "core"
scope: "global"
---

# Test Functions - Naming and Structure

**MANDATORY patterns for writing individual test functions in Rust**

## Test Naming Conventions

Naming is the first decision when writing a test. Every test function uses the format:

`<function_name>_<scenario>_<expected_outcome>()`

- **function_name**: the exact name of the function being tested
- **scenario**: the specific input condition, state, or situation
- **expected_outcome**: what should happen (`succeeds`, `fails`, `returns_none`, ...)

A name in this form answers what is tested, under what conditions, and what should happen, so a CI failure is legible without opening the test body.

```rust
// ✅ Good — each name states the scenario and the outcome, so a failing CI line is self-explanatory
#[tokio::test]
async fn insert_job_with_valid_data_succeeds() { /* ... */ }

#[tokio::test]
async fn insert_job_with_duplicate_id_fails() { /* ... */ }

#[tokio::test]
async fn get_by_id_with_nonexistent_id_returns_none() { /* ... */ }

#[test]
fn update_status_with_invalid_transition_fails() { /* ... */ }

#[test]
fn validate_worker_id_with_max_length_succeeds() { /* ... */ }
```

```rust
// ❌ Bad — vague names force a reader to open the body to learn what broke
#[test]
fn test_insert() { /* ... */ }

#[test]
fn insert_works() { /* ... */ }

// ❌ Bad — "test" in the name is redundant; #[test] already says it
#[test]
fn test_insert_job_with_valid_data_succeeds() { /* ... */ }

#[test]
fn validate_worker_id_test_returns_error() { /* ... */ }

// ❌ Bad — missing scenario: which input made it succeed?
#[test]
fn insert_job_succeeds() { /* ... */ }

// ❌ Bad — missing expected outcome: succeeds or fails?
#[test]
fn insert_job_with_valid_data() { /* ... */ }

// ❌ Bad — two functions under test violates single responsibility; split into two tests
#[test]
fn create_and_update_job_succeeds() { /* ... */ }
```

### Naming by Test Type

Unit tests name input conditions and business rules; database integration tests name database state and operations; API integration tests name workflows.

```rust
// ✅ Good — unit: the scenario is an input condition
fn parse_config_with_malformed_json_fails() {}

// ✅ Good — database integration: the scenario is database state
async fn get_by_id_with_deleted_record_returns_none() {}

// ✅ Good — API integration: the scenario is a workflow
async fn register_worker_and_schedule_job_workflow_succeeds() {}
```

### Length and Clarity

Be descriptive but concise, use domain terminology consistently, avoid abbreviations that are not well established in the domain, and stay near ~60 characters where possible, prioritizing clarity over the limit.

```rust
// ✅ Good — descriptive and still readable at a glance
fn process_payment_with_insufficient_funds_returns_error() {}

// 🔶 Acceptable — over-long, but only where the extra words are needed for clarity
fn append_block_rows_with_nonexistent_parent_height_succeeds_silently() {}

// ❌ Bad — abbreviations that no reader can decode
fn upd_hb_inv_wrk_fails() {}
```

## Testing Framework Selection

Use standard `#[test]` for synchronous functions and `#[tokio::test]` for async functions.

```rust
// ✅ Good — sync function under test, so a plain #[test] is enough
#[test]
fn pure_function_with_valid_input_returns_expected_value() {
    //* Given
    let input = create_test_input();

    //* When
    let result = pure_function(input);

    //* Then
    assert_eq!(result, expected_value);
}

// ✅ Good — async function under test needs a runtime
#[tokio::test]
async fn async_function_with_test_data_succeeds() {
    //* Given
    let input_data = setup_test_data();

    //* When
    let result = some_async_function(input_data).await;

    //* Then
    assert_eq!(result, expected_value);
}
```

## Given-When-Then Structure (Mandatory)

Every test follows the Given-When-Then pattern with **MANDATORY** `//* Given`, `//* When`, and `//* Then` marker comments. The markers are keyword-only: no trailing text on the marker line; any prose goes on the next line as an ordinary `//` comment.

| Marker | Required | Purpose | Content |
|---|---|---|---|
| `//* Given` | Required | Preconditions, test data, mocks, system state | Variable declarations, database setup, mock configuration; the bare constants and literals when there is nothing to construct |
| `//* When` | Required | Execute **exactly one** function under test | **Only** the single call being tested |
| `//* Then` | Required | Assert outcomes and side effects | **Only** assertions and assertion helpers such as `.expect()` used to extract a value |

All three markers appear in every test, with no exceptions. A test that constructs nothing still has a precondition, so `//* Given` binds it to a named local: the empty string, the id, the value the case turns on. Naming it is what leaves `//* When` holding the call and nothing else, and what makes the scenario in the test's name findable in its body.

More than one call in `//* When` means the test scope is too broad and failure attribution is impossible. Business logic in `//* Then` obscures what is being verified: if a value must be transformed before asserting, the transformation belongs in `//* Given`, or the test is verifying two things and should be split.

```rust
// ✅ Good — one call under test, and the Then section only asserts
#[tokio::test]
async fn insert_record_with_valid_data_succeeds() {
    //* Given
    let db = temp_cache().await;
    let test_data = create_test_record();
    let expected_status = RangeStatus::Scheduled;

    //* When
    let result = insert_record(&db.pool, &test_data).await;

    //* Then
    assert!(result.is_ok(), "record insertion should succeed with valid data");
    let record_id = result.expect("should return valid record ID");
    assert!(record_id.as_i64() > 0, "record ID should be positive");
    let inserted_record = get_record_by_id(&db.pool, record_id).await
        .expect("should retrieve inserted record")
        .expect("record should exist");
    assert_eq!(inserted_record.status, expected_status);
}

// ✅ Good — nothing to construct, so Given names the literal the case turns on
#[test]
fn validate_worker_id_with_empty_input_fails() {
    //* Given
    let worker_id = "";

    //* When
    let result = validate_worker_id(worker_id);

    //* Then
    assert!(result.is_err(), "validation should fail for an empty extractor id");
    let error = result.expect_err("should return validation error");
    assert!(matches!(error, ValidationError::EmptyInput),
        "Expected EmptyInput error, got {:?}", error);
}
```

```rust
// ❌ Bad — no markers, so the reader cannot tell setup from action from assertion
#[test]
fn validate_input_with_valid_data_succeeds() {
    let input = "test";
    let result = validate_input(input);
    assert!(result.is_ok());
}

// ❌ Bad — two functions in When, so a failure names neither of them
#[tokio::test]
async fn update_user_with_existing_user_succeeds() {
    //* Given
    let db = temp_cache().await;

    //* When
    let user = create_user(&db.pool, "test").await;
    let result = update_user(&db.pool, user.id).await;

    //* Then
    assert!(result.is_ok());
}

// ❌ Bad — business logic in Then hides which behavior is actually under test
#[tokio::test]
async fn get_user_with_existing_id_returns_user() {
    //* Given
    let db = temp_cache().await;

    //* When
    let result = get_user(&db.pool, user_id).await;

    //* Then
    assert!(result.is_ok());
    let user = result.expect("should get user");
    let processed_name = user.name.to_uppercase();
    let expected_email = format!("{}@test.com", processed_name);
    assert_eq!(user.email, expected_email);
}
```

## Forbidden Patterns

### Never Use `unwrap()` in Tests

A panicking `unwrap()` reports only "called `Result::unwrap()` on an `Err` value". `.expect("...")` turns the same panic into an actionable message naming what was expected and what happened.

```rust
// ❌ Bad — panics with no context about what was expected
let result = risky_operation(input).await.unwrap();

// ✅ Good — the panic message names the expectation and prints the actual error
let result = risky_operation(input).await
    .expect("risky_operation should succeed with valid input");
```

### Never Test Multiple Functions in One Test

One test exercises exactly one function, as required by the `//* When` rule above. Two calls under test means a failure names neither of them; split the test in two.

## Assertion Patterns

Every assertion carries a descriptive failure message.

```rust
// ✅ Good — each assertion states what should hold, so failures read as sentences
fn assertions() {
    assert_eq!(actual, expected, "values should be equal");
    assert_ne!(actual, unexpected, "values should be different");
    assert!(condition, "condition should be true");
    assert!(result.is_ok(), "operation should succeed");
    assert!(result.is_err(), "operation should fail");

    // For Option types
    assert!(option.is_some(), "should contain value");
    assert!(option.is_none(), "should be empty");

    // For custom error types
    let error = result.expect_err("operation should fail with invalid input");
    assert!(matches!(error, MyError::ValidationError(_)),
        "Expected ValidationError, got {:?}", error);

    // For Result types
    let value = result.expect("operation should succeed with valid input");
}
```

For collections, assert the shape first, then locate individual items and assert on them.

```rust
// ✅ Good — the length assertion fails first and explains a size mismatch before item lookups panic
#[tokio::test]
async fn process_users_with_two_users_marks_both_processed() {
    //* Given
    let input = UserBatch {
        users: vec![
            User { id: 1, name: "Alice".to_string(), age: 30 },
            User { id: 2, name: "Bob".to_string(), age: 25 },
        ],
    };

    //* When
    let result = process_users(input).await
        .expect("user processing should succeed");

    //* Then
    assert_eq!(result.processed_users.len(), 2, "should process both users");
    let alice = result.processed_users.iter()
        .find(|u| u.id == 1)
        .expect("Alice should be in processed results");
    assert_eq!(alice.name, "Alice");
    assert!(alice.processed, "Alice should be marked as processed");
}
```

## Checklist

Before submitting a test function for review, verify:

- [ ] Test name follows `<function_name>_<scenario>_<expected_outcome>` format
- [ ] Test name does NOT include the word "test" (it's already marked with `#[test]`)
- [ ] Test uses correct framework: `#[test]` for sync, `#[tokio::test]` for async
- [ ] Test has all three `//* Given`, `//* When`, and `//* Then` comments
- [ ] `//* Given` is present even when nothing is constructed, naming the constants and literals the case turns on
- [ ] Marker comments are keyword-only; explanatory prose goes on a following `//` line
- [ ] `//* When` section calls EXACTLY ONE function under test
- [ ] `//* Then` section contains ONLY assertions and assertion helpers
- [ ] No `unwrap()` calls - all use `.expect("descriptive message")` instead
- [ ] All assertions have descriptive failure messages
- [ ] Test focuses on a single scenario (not testing multiple functions or workflows)
- [ ] Test name is descriptive and explains what is being tested

## References

- [test-files](test-files.md) - Related: Where test modules and files live in the directory structure
- [test-organization](test-organization.md) - Related: Test tier selection (unit, integration, e2e) and nextest profiles
