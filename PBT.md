# Property-based and fuzz tests

> Fleet rule: `.claude/rules/fleet/property-and-fuzz-testing.md`. Run: `make prop` (rapid, 1000 checks), `make fuzz-smoke` (every `Fuzz*`, 10s each).

## Fuzz targets (Go native fuzzing)

| Target | Package | Contract |
|---|---|---|
| `FuzzDecodeStrictAcceptsOnlyOneJSONValue` | `internal/adapters/inbound/a2a` | FuzzDecodeStrictAcceptsOnlyOneJSONValue: any bytes either decode or are rejected; an accepted document is one JSON value (trailing data, including a stray closing bracket, is never accepted), or empty (documented: an absent docume |
| `FuzzParseSkillRequestText` | `internal/adapters/inbound/a2a` | FuzzParseSkillRequestText: a text part holding any string never panics the request parser; an accepted request names a skill and came from valid JSON; a rejected one is a 4xx-style malformed-request problem, never a half-filled re |
| `FuzzSkillArguments` | `internal/adapters/inbound/a2a` | FuzzSkillArguments: arbitrary argument bytes to either skill (with no read side wired) never panic and always come back as a problem: 400 for unusable arguments, 503 once they are valid. |
| `FuzzGetTransferID` | `internal/adapters/inbound/mcp` | FuzzGetTransferID: any transfer_id either finds a fixture transfer (after trimming) and returns exactly that transfer, or is a tool error; never a transport error and never a panic. |
| `FuzzListTransfersArguments` | `internal/adapters/inbound/mcp` | FuzzListTransfersArguments: the call fails exactly when the state is unknown or the limit is outside 0..200; a successful page honours the state and site filters and the page size. |
| `FuzzFindStuckArguments` | `internal/adapters/inbound/mcp` | FuzzFindStuckArguments: the call fails exactly when the threshold is not positive, the state is unknown or terminal, or the limit is outside 0..200; every transfer a successful call returns is non-terminal, matches the state filte |
| `FuzzToolCallRawArguments` | `internal/adapters/inbound/mcp` | FuzzToolCallRawArguments: any JSON arguments to any tool name never panic the server and never poison the session: a well-formed call afterwards still succeeds. |
| `FuzzGenerateRequestBody` | `internal/adapters/inbound/http` | FuzzGenerateRequestBody: any body to POST /v1/transfer-proposal-runs is answered with a JSON proposal list or a problem; never a 5xx. |
| `FuzzCatalogueRequestBody` | `internal/adapters/inbound/http` | FuzzCatalogueRequestBody: any body and If-Match to the policy and lane PUT endpoints is answered with the stored entry or a problem; never a 5xx. |
| `FuzzDecodeCursor` | `internal/adapters/inbound/http/page` | FuzzDecodeCursor: any string is either rejected with ErrInvalidCursor or decodes to a position with a non-empty id that re-encodes to a cursor decoding to the same position. |
| `FuzzLimitAndCursorQuery` | `internal/adapters/inbound/http/page` | FuzzLimitAndCursorQuery: any raw query string never panics the query readers, and Limit only ever returns a value inside 1..MaxLimit. |
| `FuzzConsumersHandleEventData` | `internal/adapters/inbound/kafka` | FuzzConsumersHandleEventData: a well-formed CloudEvents 1.0 envelope around ANY data payload never panics a consumer and never makes it return an error (deterministic problems are logged or dead-lettered, never retried). |
| `FuzzConsumersHandleRawMessage` | `internal/adapters/inbound/kafka` | FuzzConsumersHandleRawMessage: any bytes at all on the topic never panic a consumer and never make it return an error (a non-CloudEvent is logged and skipped). |
| `FuzzParseStuckThresholds` | `internal/domain/transfer` | FuzzParseStuckThresholds: never panics; an accepted configuration names only real states with positive durations and keeps the defaults for states it does not mention. |

## Properties (pgregory.net/rapid)

| Test | Package | Property |
|---|---|---|
| `TestFindStuckArgumentsValidationProp` | `internal/adapters/inbound/a2a` | TestFindStuckArgumentsValidationProp: with no read side wired, find_stuck_transfers answers 503 (the arguments were fine) exactly when olderThanMinutes is in 1..ten years and limit is absent or in 1..MaxListLimit; otherwise 400 na |
| `TestIdempotencyKeyShapeProp` | `internal/adapters/inbound/http` | TestIdempotencyKeyShapeProp: validIdempotencyKey accepts exactly the strings of at most maxIdempotencyKeyLen printable, non-space ASCII bytes (0x21..0x7e); a control byte, space, DEL or any non-ASCII byte anywhere, or one byte too |
| `TestIdempotencyKeyAgreesWithItsDefinitionProp` | `internal/adapters/inbound/http` | TestIdempotencyKeyAgreesWithItsDefinitionProp: on arbitrary strings the verdict equals the definition "short enough and every byte in 0x21..0x7e". |
| `TestCursorRoundTripProp` | `internal/adapters/inbound/http/page` | TestCursorRoundTripProp: Decode(Encode(p)) == p for every position with a non-empty id. |
| `TestPagesConcatenateToTheFullListProp` | `internal/adapters/inbound/http/page` | TestPagesConcatenateToTheFullListProp: walking a keyset-ordered collection page by page returns every row once, in order, never more than `limit` per page, and ends on a page without a cursor. |
| `TestLimitProp` | `internal/adapters/inbound/http/page` | TestLimitProp: Limit accepts exactly the integers 1..MaxLimit and rejects everything else. |
| `TestNewValidatesEveryFieldProp` | `internal/domain/packlevel` | TestNewValidatesEveryFieldProp: New succeeds exactly when the SKU and GTIN are non-blank, the level is one of the four, units per pack >= 1 and the version >= 1, and otherwise reports the first failing field in documented order; a |
| `TestPackLevelLifecycleProp` | `internal/domain/packlevel` | TestPackLevelLifecycleProp: a pack level is active exactly on [effectiveFrom, effectiveTo); Retire is accepted only for the same GTIN and a strictly newer version, never mutates the receiver, and the retired copy is active strictl |
| `TestBuildSnapshotIsFailClosedProp` | `internal/domain/planning` | TestBuildSnapshotIsFailClosedProp: a site is in the snapshot exactly when it has a capability, a plan and demand facts and none of them is stale (exactly at the budget is fresh); the snapshot aggregates exactly the ACTIVE demand d |
| `TestRoundToCasesProp` | `internal/domain/transfer` | TestRoundToCasesProp: the rounded quantity is a whole number of cases, never above what the origin can give, never below one case, and (among the multiples the origin can give) the one closest to the request; the remainder is requ |
| `TestGenerateMatchesTheAdvisoryRuleProp` | `internal/domain/transfer` | TestGenerateMatchesTheAdvisoryRuleProp: Generate proposes exactly the (lane, SKU) pairs the rule above admits, with exactly that quantity, over enabled lanes only, ordered by descending score then SKU, origin, destination; and the |
| `TestGenerateWithCaseMultiplesStaysWithinTheOriginProp` | `internal/domain/transfer` | TestGenerateWithCaseMultiplesStaysWithinTheOriginProp: with case multiples, every proposal is a whole number of cases the origin can give (never more than usable - safety stock), consistent with its own rounding record, and Valid. |
| `TestPlanFromSnapshotRespectsItsBudgetsProp` | `internal/domain/transfer` | TestPlanFromSnapshotRespectsItsBudgetsProp: without case multiples, the scheduled planner never asks an origin for more than its capacity headroom, never moves more into a (site, SKU) than its need (demand capped by target stock), |
| `TestStuckEvaluateProp` | `internal/domain/transfer` | TestStuckEvaluateProp: a transfer is reported stuck exactly when its state is non-terminal and it has been there strictly longer than that state's threshold; the reported age and threshold are the ones that decided it. |
| `TestTransferSagaProp` | `internal/domain/transfer` | TestTransferSagaProp drives one transfer through random saga actions with good and bad payloads and checks it against the model: an action is legal only from its documented source states, a refused action (illegal state, refused p |

## Not covered, and why

- `ValidateApproval`, the use cases' persistence interplay (outbox, idempotency store, optimistic versions) and the REST approve/cancel handlers: they need the Postgres-backed ports; example, BDD and integration tests cover them.
- Kafka consumers run against never-failing fakes, so retry and rollback behaviour (transient failure, claim rollback, DLQ write failure) stays with the existing example tests.
- `ScheduledPlanner` with case multiples: only the hard bounds of the plain planner are asserted (a rounded quantity may legitimately exceed the remaining need by up to half a case).
- Projector replay and database-backed behaviour: integration tests (testcontainers) cover them.

## Findings

- `decodeStrict` in the A2A adapter accepted a stray closing bracket (`{}}`): `dec.More()` is false before `}`/`]`. Fixed (the second token must be EOF); regression seeds are in `FuzzDecodeStrictAcceptsOnlyOneJSONValue`.

## Observations (behaviour left unchanged, for the owner)

- MCP `find_stuck_transfers`: `older_than_minutes` is multiplied by `time.Minute` with no upper bound (`internal/adapters/inbound/mcp/tools.go`), so a value above ~153.7 million minutes (~292 years) overflows `time.Duration`. Depending on the value the wrapped duration is negative (the tool answers `invalid-query: older_than must be positive, got -1757008h...` for a positive request, e.g. 9e15) or a smaller positive one (e.g. 2e15 silently becomes ~20 years). The A2A skill already bounds the same argument at ten years (`maxOlderThanMinutes`). Adding the same bound to the MCP tool is a contract change, so it is not made here; `FuzzFindStuckArguments` skips values above ten years and says why.
- REST request bodies (`generate`, `approve`, `cancel`, `PUT` policies and lanes) are read with `json.Decoder.Decode` and no end-of-input check, so trailing data after the first JSON value (`{...} garbage`, `{...}}`) is accepted (a policy PUT with `}} garbage` after a valid body answers 201). The A2A skill decoder rejects it. Tightening it would change REST behaviour; not done here.
- Kafka consumers: with never-failing fakes every outcome is nil, including dead-lettered poison (a nil/fake DLQ writer). A failing DLQ write is the one deliberate retryable error and is not exercised by the fuzz targets.

- cloudevents.Decode tolerates member order and numbers beyond float64 inside `data` (harness-template decision 0003): the SDK failed the envelope, dropped the members after `data` or cut `data` short, so a valid event was rejected as not-a-CloudEvent. `cloudevents_order_test.go` pins it.
