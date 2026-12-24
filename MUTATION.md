# Mutation testing

> Fleet rule: `.claude/rules/fleet/property-and-fuzz-testing.md` section 4. Tool: gremlins v0.6.0, settings in
> `.gremlins.yaml` (1 worker, timeout coefficient 30, efficacy 83, mutant coverage 88; gremlins fails when a
> value is `<=` its threshold).

## What runs where

| Where | Command | Packages |
|---|---|---|
| PR / push: CI job `mutation-fast` | `ulimit -v 4000000; make mutation` | every `./internal/domain/*/` package (`packlevel`, `planning`, `transfer`), then `./internal/analytics/report/`, one gremlins run each; the first package below a threshold fails the job |
| local | `make mutation` | the same loop (`MUTATION_PKGS` in the Makefile is the single list; a new domain package is gated automatically) |
| weekly schedule / dispatch: CI job `mutation` | `gremlins unleash ./internal/domain --workers 1 --timeout-coefficient 30` | the whole domain tree in one run (advisory, opens the `harness:red` issue) |

Before this change `mutation-fast` mutated only `transfer` and `analytics/report`, and the thresholds in
`.gremlins.yaml` were quoted (`"83"`, `"88"`). gremlins reads a quoted threshold as 0, so the gate never failed:
`transfer` sat at 87.06% mutant coverage on develop, below its documented 88, and CI stayed green. The thresholds
are now plain numbers with the same values, measured first (below).

## Per package (local, `go clean -testcache`, private GOCACHE, `.gremlins.yaml` with plain thresholds)

| Package | Class (PBT.md) | Before: killed / lived / not covered | Before: efficacy / coverage | After: killed / lived / not covered | After: efficacy / coverage | Gate |
|---|---|---|---|---|---|---|
| `internal/domain/packlevel` | B | 11 / 0 / 0 | 100.00 / 100.00 | 11 / 0 / 0 | 100.00 / 100.00 | passes |
| `internal/domain/planning` | B | 45 / 1 / 0 | 97.83 / 100.00 | 46 / 0 / 0 | 100.00 / 100.00 | passes |
| `internal/domain/transfer` | A | 185 / 37 / 33 | 83.33 / **87.06** (below 88: exit 11) | 210 / 24 / 21 | 89.74 / 91.76 | passes |
| `internal/analytics/report` | B + D | 34 / 0 / 0 | 100.00 / 100.00 | 34 / 0 / 0 | 100.00 / 100.00 | passes |

"Before" is origin/develop; "after" is this branch. The CI job reports the same numbers (PR #179: about 4.5 minutes for the
whole loop; locally on a loaded laptop `transfer` alone took about 15). The model tests run inside every mutant's
test command, as the rule requires; the job timeout is 30 minutes.

## Remaining survivors in `internal/domain/transfer`

Equivalent mutants (no test can tell them apart):

| Where | Mutator | Why it is equivalent |
|---|---|---|
| `analytics.go:93` | INVERT_NEGATIVES, ARITHMETIC_BASE | `make([]StateAdvanced, 0, len(audit)-loaded)`: only the capacity hint changes. |
| `planner.go:125, 128, 131, 133`; `scheduled_planner.go:215, 218, 221` | CONDITIONALS_BOUNDARY | `<` -> `<=` in a comparator branch guarded by `a != b`: on unequal keys both answer the same. The negations are killed by `TestProposalOrderMatchesReferenceProp`. |
| `planner.go:142` | CONDITIONALS_BOUNDARY | `min`: at `left == right` both arms return the same value. |
| `model.go:45` | CONDITIONALS_BOUNDARY | `Deficit`: at `deficit == 0` both arms return 0. |
| `planner.go:86` | CONDITIONALS_BOUNDARY | `quantity <= 0` -> `< 0`: a zero-quantity candidate is then refused by `Proposal.Valid` (quantity must be positive), so the output is the same. |
| `stuck.go:114` | CONDITIONALS_BOUNDARY | `age <= 0` -> `< 0`: an age of 0 is never above a threshold, which is always positive (`ThresholdFor`). |
| `scheduled_planner.go:157-160, 173` | CONDITIONALS_BOUNDARY / NEGATION | The lane and policy pre-sorts of the scheduled planner: candidates are re-sorted by `lessProposal` (a total order on the proposal key) before allocation and the output is sorted again, so the pre-sort order is not observable. |
| `scheduled_planner.go:204` | CONDITIONALS_BOUNDARY | `len(key) > len(prefix)` -> `>=`: a key equal to `"<site>\x00"` would need an empty SKU, which a demand fact cannot have. |

Weak spots left as they are (killable, not needed for the gate; candidates for a follow-up):

- `scheduled_planner.go:44` (`headroom - origin.SafetyStock` in the first pass) and `:62` (`rejected + refused`):
  the first pass only pre-filters candidates and `allocate` re-applies the same budget, so a test needs a
  candidate that is refused in the second pass after passing the first (`scheduled_planner.go:128, 135`, NOT
  COVERED today) together with a first-pass rejection.

NOT COVERED that tests cannot reach:

- `catalogue.go:32-44, 53-61` (19 mutants): `Policy.Validate` and `Lane.Validate` are tagless `switch { case ...: }`
  chains, and the coverage profile gremlins reads does not instrument `case` expressions (HARNESS.md). The
  conditions ARE tested (`TestPolicyValidate`, `TestLaneValidate`, `TestCatalogueEntriesModelProp`, which injects
  every documented fault). The fleet fix is a behaviour-preserving if-chain rewrite (as `casemultiple.go` already
  did); it is a production change, so it is not made here (PBT.md, open decision).
- `stuck.go:15` (1 mutant): `const DefaultStuckThreshold = 24 * time.Hour`, a constant declaration.

## Hand mutations

Every new property was also checked against hand mutations gremlins cannot generate (dropped copies, dropped
`.UTC()`, swapped event fields, wrong guard subjects); see PBT.md "Model-based coverage".
