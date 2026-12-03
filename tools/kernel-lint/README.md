# Structural Rust checks

This tool uses ast-grep 0.37.0 to find repository-specific Rust syntax. It does not resolve
types, expand macros or prove that a suggested source change preserves behavior.

Install the pinned CLI, or set `AST_GREP` to an installed executable of that version:

```sh
npm install --prefix /tmp/kernel-ast-grep --no-save --package-lock=false @ast-grep/cli@0.37.0
export AST_GREP=/tmp/kernel-ast-grep/node_modules/.bin/ast-grep
```

From the repository root:

```sh
python3 tools/kernel-lint/run.py test
python3 -m unittest discover -s tools/kernel-lint -p 'test_*.py'
python3 tools/kernel-lint/run.py check
python3 tools/kernel-lint/run.py scan --format json
```

The default scan includes Git-tracked and untracked, nonignored Rust files throughout the
repository. Pass source paths after `check` or `scan` for a targeted scan; `--root PATH` before
the command selects another checkout. `check` fails on every finding. There is no baseline or
automatic rewrite. Native per-rule ast-grep ignores are honored; use a narrow directive with
a nearby reason and review it with the source change. Record existing and newly added source
ignores separately from fixes; do not add an ignore just to make a rollout appear complete.
Intentional positive cases live in the YAML rule fixtures and are tested separately.

## Error substring assertions

`kernel-test-error-message-helper` finds adjacent assertions in test code which first require
an error and then require a substring from the same result's error message:

```rust
assert!(result.is_err());
assert!(result.unwrap_err().to_string().contains("Invalid version range"));
```

Use the existing helper and keep the same expected substring:

```rust
assert_result_error_with_message(result, "Invalid version range");
```

Import it from `crate::unit_test_utils` for unit tests or `test_utils` for integration tests. The helper retains the error-and-substring contract;
its panic wording differs. Keep error-only checks, exact-message and variant assertions,
multiple-message checks and useful custom failure diagnostics. The rule deliberately excludes
dynamic expected messages, different result bindings and intervening statements.

The rule provides advice without an automatic fix. Review the concrete result/helper types,
then format, compile, test and run Clippy on the source changes. Before enabling a new rule,
fix every authored-source occurrence and verify the complete source tree is clean; test
fixtures and any reviewed semantic exclusions must be counted separately.
