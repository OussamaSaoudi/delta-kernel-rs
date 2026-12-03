### rule_14: prefer concise method references and linear control flow

**Applies when:** Reviewing changed Rust code for method-reference or nesting simplifications,
especially error paths. Findings are optional convention notes, subject to the review's existing
three-note cap and changed-code scope.

**Question:** Can the code express the same behavior more directly, usually in fewer formatted
lines? For method references, first compare short current-crate names: import the owner, such as
`use crate::actions::Metadata;` with `.map(Metadata::configuration)`, rather than treating a long
`crate::` or `super::` path as unavoidable. Suggest the reference only when total formatted LOC
falls after counting necessary imports, aliases, and wrapping. Local function/block imports and
`use Enum::*` are allowed for this review; this specific rule overrides generic import-placement
guidance. Qualification of external crates, including other workspace crates and
`std`/`core`/`alloc`/`proc_macro`, may remain. For nesting, assess branches within the function and
whether guards make success and error paths more linear.

**A finding must show:** A concrete simpler form supported by the surrounding source, preserving
method resolution, borrowing, evaluation and iteration order, error behavior, and drop order.
A method-reference suggestion must establish an overall formatted-line reduction including imports.
The reviewer uses read-only source tools: rely on clear layouts or supplied formatter evidence;
omit uncertain formatting wins and never claim to have run Clippy or rustfmt.

**Do not flag:** Code already covered by configured linters for the affected crate and allowances;
module/impl wrapper depth; or flat `let ... else` guards merely because they contain a block.
A closure can be clearer or shorter after import costs. Extra helpers, annotations, or lint
allowances introduced only to lower warning counts do not establish a simplification.

**Example input (illustrative):** `Metadata` is not imported or otherwise named in this scope,
and each of these map expressions fits on one formatted line.

**Incorrect:** Recommend adding a new import solely for this one replacement:

```rust
use crate::actions::Metadata;
let configuration = metadata.map(Metadata::configuration);
```

**Correct:** Keep the shorter complete form when the extra import outweighs the reference:

```rust
let configuration = metadata.map(|metadata| metadata.configuration());
```

**Basis:** Clippy's
[`redundant_closure_for_method_calls`](https://rust-lang.github.io/rust-clippy/master/index.html#redundant_closure_for_method_calls)
and [`excessive_nesting`](https://rust-lang.github.io/rust-clippy/master/index.html#excessive_nesting)
are review prompts; apply the
[maintainer concision guidance](../skills/delta-kernel-review/references/shared/maintainer.md#lines-of-code-loc--brevity-recurring-review-patterns)
with the evidence and exceptions above.
