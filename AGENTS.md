# Agent Guidelines

## Terminology

- Use the canonical domain nouns defined in [docs/terminology.md](docs/terminology.md) across Go identifiers, Kubernetes API fields, UI copy, documentation, and error messages.
- Do not introduce synonyms for established concepts (for example, use `trajectory` not `playbook`, `service portal` not `proxy`, and `eval`/`evalSet`/`run` not `task`/`taskSet`/`job`).

## Code style

### Naming

- Spell identifiers out. Do not abbreviate a word to save characters: `candidateCommit` not `candCommit`, `requestedBy` not `reqBy`, `previousRun` not `prevRun`, `action` not `act`.
- An abbreviation is acceptable only when it pays for itself: it is universally understood by Go programmers and already used consistently in this codebase (`ctx`, `err`, `cfg`, `cr`, `req`/`resp` in HTTP handlers, `id`, `url`).
- Exception: loop variables may be single characters. `i`, `j`, `k` for integer loops are preferred; `for _, run := range runs` style is also fine.
- When extending existing code, match the existing name rather than introducing a second spelling; when adding new code, use the full word.

### Error handling

- Always place wrapped errors (`%w`) at the end of `fmt.Errorf` format strings, following Go style guidelines (for example, `fmt.Errorf("uploading artifact %q: %w", path, err)` rather than `fmt.Errorf("uploading artifact: %w (%s)", err, path)`).

## Tests

- Write tests that verify real behavior and realistic failure modes rather than checking static constants, embedded CSS strings, or hardcoded HTML template copy.
- Because Go is a compiled language, typos and structural mismatches are caught at compile time. Tests should catch logical errors, not restate the code in a different way. For tricky logic, pass test values and verify outputs; do not write tests that just duplicate the implementation (for example, directly forcing an error at a call site only to assert that the expected error is returned).
- Prefer end-to-end tests over unit tests, reserving unit tests for truly complicated logic (such as a bin-packing algorithm).
- In this repo, "end-to-end tests" means running the real `eval-runner` in `kind` (`tests/e2e/`), not building heavy fake-client, mock-sink, or fake-sandbox unit harnesses. Prefer running the real code over setting up mocks.
- Avoid adding test-only constructor seams or heavy fake scaffolding just to unit-test simple wiring fixes.
- Keep test volume proportional to actual risk rather than duplicating tests across every wrapper layer or restating straightforward code.
