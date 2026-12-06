package mcp

import (
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// Agentic Standard v2 (AS-1, ADR 0025): every tool this server registers
// declares exactly one authority level in its Meta under authorityMetaKey;
// the fleet rule is agent-authority (warehouse-docs
// agents/fleet/agent-authority.md). L1 reads facts, L2 is a pure
// recommendation, L3 mutates state, L4 is an autonomous write. This server
// is read-only (ADR 0008) and no tool ranks or proposes, so only L1 is in
// use and declared — the repo's unused/unparam checkers fail on dead
// constants and on a level parameter that only ever receives L1.
const (
	// authorityMetaKey is the tools/list _meta key carrying a tool's level.
	authorityMetaKey = "com.warehouse/authority"
	// authorityL1 reads facts and changes nothing.
	authorityL1 = "L1"
)

// authorityL1Meta is the Meta a read tool registers to declare L1. A fresh
// map per tool, so no two tools share (and could mutate) one Meta. The level
// is a declaration for callers and reviewers, not access control: the
// surface stays unauthenticated like REST. A future L2/L3 tool adds its
// constant and turns this into authorityMeta(level).
func authorityL1Meta() mcp.Meta { return mcp.Meta{authorityMetaKey: authorityL1} }
