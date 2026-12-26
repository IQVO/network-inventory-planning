# ADR-0028: Computed policy proposals

Status: Proposed

## Context

Rebalance Policies are typed by hand (ADR 0015). This context already holds
line demand (`site_sku_demand`) and the lead times of the transfer lanes, so it
can suggest safety stock and target stock. Neither input is a history store
made for that purpose.

## Decision

1. `POST /v1/policy-proposal-runs` computes draft proposals on request, from
   local read models only. Nothing is scheduled.
2. A draft changes nothing. A planner approves each one with
   `POST /v1/policy-proposals/{id}/approvals`; that is an ordinary catalogue
   write whose precondition is the revision the run saw (412
   `version-mismatch` when the policy changed since). Drafts expire after 7 days.
3. Per site and SKU, over the last 56 complete UTC days, not starting before the
   site's first demand day (`D_d` = ACTIVE units due on day `d`, missing = 0):

   ```
   eligible: days >= 28 and days with D_d > 0 >= 7
   mu = mean(D_d)     sigma = sample standard deviation(D_d)
   L  = largest lead time, in fractional days, of the enabled lanes INTO the site
   R  = review period in days (request, default 1)
   z  = 0.90: 1.2816 | 0.95: 1.6449 | 0.975: 1.9600 | 0.99: 2.3263
   safety = ceil(z * sigma * sqrt(L + R))
   target = ceil(mu * (L + R)) + safety
   ```

   `ceil` ignores excess below 1e-9, which is floating-point noise.
4. A pair that gets no proposal is reported with one reason, checked in this
   order: `insufficient-history`, `sparse-demand`, `no-inbound-lane`. The pairs
   considered are those with any ACTIVE demand row; a policy without demand is
   not listed.
5. `UnitPriority` is kept from the current policy; a new policy takes the run's
   `unitPriority`. `Version` is `computed-<runId>`.
6. The method is **single-echelon**: each site and SKU is computed on its own.
   It is not multi-echelon optimisation, it models **demand variability only**
   (lead time is a constant typed by an operator, with no observed value and no
   variability), and it uses a normal approximation.
7. No new event, no money. The routes are off unless
   `NIP_POLICY_PROPOSALS_ENABLED=true`.

## What the demand data leaves out

- **Unallocated demand.** order-management publishes a line's demand when it is
  allocated, so backordered units are missing. Targets are biased low.
- **Orders with no fulfillment site** and no configured static site are never
  published; neither are lines of an order with no promise date.
- **Outbound transfers** between sites are not demand here.
- **The order or ship date.** A unit is dated by `due_at`, the promised cutoff.
  A re-promise moves it to another day.
- **Cancelled lines** are flipped to REMOVED and not counted.
- **Anything older than what the consumer read.** History starts at the oldest
  message consumed; topic retention bounds it.
- A day without a row cannot be told apart from a day without data.

Also out of scope: supplier replenishment and supplier lead times (transfer
lanes only), and stock positions. This context holds none, so it cannot measure
stockout days or stock held above target.

## Consequences

- Intermittent items are skipped rather than guessed.
- Demand rows are now relied on as history: a future retention job must keep at
  least 56 days of `due_at`.
- The scheduled planner uses `TargetStock` only as a cap on in-window demand and
  subtracts the origin's `SafetyStock` from capacity headroom, not from stock.
  A higher computed safety stock therefore reduces donations, and the benefit of
  better targets is limited until stock positions exist.
- Migration `0011_policy_proposals` is additive. Runs are not purged.

## Rejected

- Forecasting from the network demand forecast: another context, so either a
  synchronous call or a new local copy.
- Multi-echelon optimisation.
- Automatic approval or scheduled runs before planners trust the numbers.
