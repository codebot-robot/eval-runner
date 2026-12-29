# Agent Guidelines

## Terminology

- Use the canonical domain nouns defined in [docs/terminology.md](docs/terminology.md) across Go identifiers, Kubernetes API fields, UI copy, documentation, and error messages.
- Do not introduce synonyms for established concepts (for example, use `trajectory` not `playbook`, `service portal` not `proxy`, and `eval`/`evalSet`/`run` not `task`/`taskSet`/`job`).

## PR scope

- **One idea, one issue, one PR.** If a PR can be split into two ideas, split it; unrelated bugs or cleanups discovered during work or review belong in separate issues.
- **Keep PRs small (~200 lines as a guideline, including tests).** Review cost grows superlinearly with diff size, so keep both implementation and tests in proportion so changes stay easy to review. If a single idea genuinely needs more than ~200 lines, explain why on the issue first and propose how to split or sequence the work.

## Commit messages and PR descriptions

The code and its commit history must stand on their own; PR descriptions do not enter git history.

- **Subject line:** `area: imperative summary` (at most ~72 characters), where `area` is the package or component touched (for example `controller`, `sessionserver`, `discovery`, `docs`).
- **Commit body: explain *why*, not just *what*.** Record what the diff alone does not make obvious:
  - **Bug fixes:** symptom, root cause, why the change fixes it, and which test suite covers the regression.
  - **Design changes:** approach chosen, trade-offs, and alternatives rejected.
  - **Performance changes:** measurements, workload, and configuration.
  - **Review answers:** if a reviewer had to ask, add the explanation to the commit message.
- **Keep commit messages true to the final code.** Do not leave a commit message describing an approach that was later revised or removed.
- **PR descriptions:** Use `Fixes #<issue>` only. Do not include a summary, pasted commit messages, a review revision changelog, or `Part of #N`.

## Code style

### Naming

- Spell identifiers out. Do not abbreviate a word to save characters: `candidateCommit` not `candCommit`, `requestedBy` not `reqBy`, `previousRun` not `prevRun`, `action` not `act`.
- An abbreviation is acceptable only when it pays for itself: it is universally understood by Go programmers and already used consistently in this codebase (`ctx`, `err`, `cfg`, `cr`, `req`/`resp` in HTTP handlers, `id`, `url`).
- Exception: loop variables may be single characters. `i`, `j`, `k` for integer loops are preferred; `for _, run := range runs` style is also fine.
- When extending existing code, match the existing name rather than introducing a second spelling; when adding new code, use the full word.

### Error handling

- **Never silently ignore errors.** Every error must be handled in one of three ways:
  - **Return** it to the caller when the function cannot safely complete or recover.
  - **Log with context** when the operation is best-effort or cleanup where failure should not abort the caller.
  - **Handle explicitly** when a specific error condition is expected and benign (for example, `errors.Is(err, os.ErrNotExist)` or `apierrors.IsNotFound(err)`).
- Always place wrapped errors (`%w`) at the end of `fmt.Errorf` format strings, following Go style guidelines (for example, `fmt.Errorf("uploading artifact %q: %w", path, err)` rather than `fmt.Errorf("uploading artifact: %w (%s)", err, path)`).

### Logging

- Route logging through `pkg/scoped` (`scoped.Log(ctx)` / `scoped.WithLog(ctx, logger)`) rather than stdlib `log` or `zap`.
- Prefer structured key-value pairs (`logger.Info("message", "key", value)`, `logger.Error(err, "message", "key", value)`) over `fmt`-formatted log strings.

### Go API

- **Do not use variadic parameters as a substitute for optional single-value arguments.** When a function needs a new input, add an explicit parameter and update every call site so the compiler verifies each caller made a deliberate choice rather than silently inheriting a zero value.
- Variadic parameters are appropriate when the input is genuinely a list (such as `fmt`-style arguments or `errors.Join(errs...)`) or the functional-options pattern (`opts ...Option`) for optional configuration with sensible defaults—not for single-value modes, flags, or triggers.

## Tests

- **Prefer catching failures with the real code in `tests/e2e/` (`kind`).** The e2e suite runs on every PR against real `eval-runner` components; do not rebuild the system out of fake clients, mock sinks, or fake sandboxes just to prove what e2e already exercises.
- **Test the outcome, not the implementation.** Verify real behavior and realistic failure modes rather than asserting internal call counts or call order, mocking every collaborator, or checking static constants, embedded CSS strings, or hardcoded HTML template copy.
- **Let the compiler do its job.** Because Go is compiled, typos and structural mismatches are caught at compile time. Tests must catch logical errors rather than mirror or restate straightforward code (for example, forcing an error at a call site only to assert that the same error is returned).
- **Keep tests in proportion to the change.** Short input/output unit tests for pure or tricky logic (such as parsers, statistical estimators, validators, or bin-packing algorithms) are welcome; a 300-line fake-client or fake-sandbox harness for a small change is not. Avoid adding test-only constructor seams or duplicating tests across wrapper layers.
- **Extend `tests/e2e/` when it cannot reach a failure.** Add the scenario, fault, or assertion in `tests/e2e/` before writing a large mocked scenario test.
- **For a bug fix, identify which existing suite would catch the regression** and note it in the commit message. A new unit test is not mandatory when `tests/e2e/` already covers the failure mode.
