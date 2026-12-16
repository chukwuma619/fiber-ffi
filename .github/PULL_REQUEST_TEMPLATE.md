## Summary

<!-- Briefly describe what this PR changes and why. -->

## Checklist

- [ ] `cargo fmt --all -- --check` passes
- [ ] `cargo clippy` passes with `-D warnings` across the relevant feature combinations
- [ ] `cargo test` passes across the relevant feature combinations
- [ ] If any C ABI struct or signature changed, `crates/fiber-ffi/include/fiber_ffi.h` and affected examples are updated and C syntax checks pass
- [ ] Documentation / `CHANGELOG.md` updated if user-facing behavior changed
