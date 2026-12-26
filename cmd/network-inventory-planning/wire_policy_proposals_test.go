package main

import "testing"

func TestPolicyProposalsFromEnv(t *testing.T) {
	for raw, want := range map[string]bool{"": false, "false": false, "0": false, "true": true, "1": true} {
		t.Setenv(envPolicyProposals, raw)
		api, err := policyProposalsFromEnv()
		if err != nil || (api != nil) != want {
			t.Errorf("%q: got enabled=%v err=%v, want %v", raw, api != nil, err, want)
		}
	}
	t.Setenv(envPolicyProposals, "yes please")
	if _, err := policyProposalsFromEnv(); err == nil {
		t.Error("an unparsable value must fail the boot")
	}
}
