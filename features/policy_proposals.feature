# Derived from: apis/openapi.yaml (computePolicyProposals,
# getPolicyProposalRun, approvePolicyProposal) and ADR 0028 (computed policy
# proposals). The scenario clock is 2026-10-06T15:00:00Z.
@bdd
Feature: Computed policy proposals
  As a network planner
  I want safety and target stock suggested from the demand history
  So that I approve computed policies instead of typing them

  Scenario: Steady demand with a two-day lane gives the expected target
    Given computed policy proposals are enabled
    And the lane catalogue holds an enabled lane from "WH1" to "WH2" with lead time 48 hours and unit handling cost 1
    And site "WH2" demanded SKU "SKU-1" for the last 28 days, alternating 12 and 8 units
    When I compute policy proposals at service target 0.95
    Then the response status is 201
    And the JSON field "proposalCount" is 1
    When I read the policy proposal run
    Then the JSON field "items.0.inputs.meanDailyDemand" is 10
    And the JSON field "items.0.inputs.leadTimeDays" is 2
    And the JSON field "items.0.policy.SafetyStock" is 6
    And the JSON field "items.0.policy.TargetStock" is 36
    And the JSON field "items.0.policy.UnitPriority" is 7

  Scenario: Doubling the variability raises the safety stock
    Given computed policy proposals are enabled
    And the lane catalogue holds an enabled lane from "WH1" to "WH2" with lead time 48 hours and unit handling cost 1
    And site "WH2" demanded SKU "SKU-1" for the last 28 days, alternating 14 and 6 units
    When I compute policy proposals at service target 0.95
    And I read the policy proposal run
    Then the JSON field "items.0.policy.SafetyStock" is 12
    And the JSON field "items.0.policy.TargetStock" is 42

  Scenario: An unapproved proposal changes no policy
    Given computed policy proposals are enabled
    And the lane catalogue holds an enabled lane from "WH1" to "WH2" with lead time 48 hours and unit handling cost 1
    And the policy catalogue holds, for site "WH2", policy "pv-1" for SKU "SKU-1" with safety stock 1, target stock 2 and unit priority 3
    And site "WH2" demanded SKU "SKU-1" for the last 28 days, alternating 12 and 8 units
    When I compute policy proposals at service target 0.95
    And I request GET "/v1/rebalance-policies"
    Then the JSON field "items.0.revision" is 1
    And the JSON field "items.0.policy.TargetStock" is 2

  Scenario: Approval creates the next revision, once
    Given computed policy proposals are enabled
    And the lane catalogue holds an enabled lane from "WH1" to "WH2" with lead time 48 hours and unit handling cost 1
    And the policy catalogue holds, for site "WH2", policy "pv-1" for SKU "SKU-1" with safety stock 1, target stock 2 and unit priority 3
    And site "WH2" demanded SKU "SKU-1" for the last 28 days, alternating 12 and 8 units
    When I compute policy proposals at service target 0.95
    And I read the policy proposal run
    And I approve the first policy proposal
    Then the response status is 200
    And the JSON field "revision" is 2
    And the JSON field "policy.TargetStock" is 36
    And the JSON field "policy.UnitPriority" is 3
    And the JSON field "policy.Version" starts with "computed-ppr-"
    When I approve the first policy proposal
    Then the response status is 409
    And the problem detail type is "policy-proposal-already-approved"

  Scenario: A policy edited since the run is not overwritten
    Given computed policy proposals are enabled
    And the lane catalogue holds an enabled lane from "WH1" to "WH2" with lead time 48 hours and unit handling cost 1
    And site "WH2" demanded SKU "SKU-1" for the last 28 days, alternating 12 and 8 units
    When I compute policy proposals at service target 0.95
    And I read the policy proposal run
    Given the policy catalogue holds, for site "WH2", policy "typed" for SKU "SKU-1" with safety stock 1, target stock 2 and unit priority 3
    When I approve the first policy proposal
    Then the response status is 412
    And the problem detail type is "version-mismatch"
    When I request GET "/v1/rebalance-policies"
    Then the JSON field "items.0.policy.Version" is "typed"

  Scenario: A proposal expires after seven days
    Given computed policy proposals are enabled
    And the lane catalogue holds an enabled lane from "WH1" to "WH2" with lead time 48 hours and unit handling cost 1
    And site "WH2" demanded SKU "SKU-1" for the last 28 days, alternating 12 and 8 units
    When I compute policy proposals at service target 0.95
    And I read the policy proposal run
    And 7 days pass
    And I approve the first policy proposal
    Then the response status is 422
    And the problem detail type is "proposal-expired"

  Scenario: Short history and a missing inbound lane are reported as skips
    Given computed policy proposals are enabled
    And site "WH2" demanded SKU "SKU-1" for the last 27 days, alternating 12 and 8 units
    And site "WH3" demanded SKU "SKU-1" for the last 28 days, alternating 12 and 8 units
    When I compute policy proposals at service target 0.95
    Then the JSON field "proposalCount" is 0
    And the JSON field "skippedCount" is 2
    When I request the first 1 entry of the policy proposal run
    Then the JSON field "items.0.skipReason" is "insufficient-history"
    And the JSON field "items.0.proposalId" is absent
    When I request the next page of the policy proposal run
    Then the JSON field "items.0.skipReason" is "no-inbound-lane"
    And the JSON field "nextCursor" is absent

  Scenario: An unsupported service target is refused
    Given computed policy proposals are enabled
    When I compute policy proposals at service target 0.5
    Then the response status is 422
    And the problem detail type is "invalid-policy-proposal-request"

  Scenario: Unknown ids are not found
    Given computed policy proposals are enabled
    When I request GET "/v1/policy-proposal-runs/ppr-none"
    Then the response status is 404
    And the problem detail type is "policy-proposal-run-not-found"
    When I send POST "/v1/policy-proposals/pp-none/approvals" with this body:
      """
      """
    Then the response status is 404
    And the problem detail type is "policy-proposal-not-found"

  Scenario: With the feature off the new routes are disabled and nothing else changes
    Given the lane catalogue holds an enabled lane from "WH1" to "WH2" with lead time 24 hours and unit handling cost 1
    When I compute policy proposals at service target 0.95
    Then the response status is 503
    And the problem detail type is "policy-proposals-disabled"
    When I request GET "/v1/policy-proposal-runs/any"
    Then the problem detail type is "policy-proposals-disabled"
    When I send POST "/v1/policy-proposals/any/approvals" with this body:
      """
      """
    Then the problem detail type is "policy-proposals-disabled"
    When I send PUT "/v1/rebalance-policies" with this body:
      """
      {"Version":"pv-1","Site":"WH2","SKU":"SKU-1","SafetyStock":5,"TargetStock":50,"UnitPriority":10}
      """
    Then the response status is 201
    And the response header "ETag" is "1"
    When I request GET "/v1/rebalance-policies"
    Then the JSON field "items.0.policy.TargetStock" is 50
    When the scheduled rebalance runs
    And I request GET "/v1/rebalance-runs"
    Then the response status is 200
    And the JSON array "items" has 1 element
