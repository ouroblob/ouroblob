# Build and test tasks for ouroblob. CI runs these same recipes.

# List the recipes.
default:
    @just --list

# Format the code.
fmt:
    cargo fmt --all

# Check formatting without changing files.
fmt-check:
    cargo fmt --all --check

# Lint with clippy, warnings as errors.
lint:
    cargo clippy --workspace --all-targets -- -D warnings

# Run the tests.
test *args:
    cargo test --workspace {{args}}

# Build the API docs, warnings as errors.
doc:
    RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps

# Everything a change must pass before it lands.
check: fmt-check lint test doc
