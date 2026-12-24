package transfer

import (
	"sort"
	"testing"

	"pgregory.net/rapid"
)

// modelCoverage counts, across one or more rapid.Check runs, which actions of a model-based
// test ran, which model states were reached and which outcomes (accepted commands) happened
// ("test your generators", Hughes section 4). A model test that never reaches the interesting
// states passes without testing anything. A nil *modelCoverage counts nothing, so the plain
// property and its coverage twin share one harness.
type modelCoverage struct {
	declared map[string]bool
	actions  map[string]int
	states   map[string]int
}

func newModelCoverage() *modelCoverage {
	return &modelCoverage{declared: map[string]bool{}, actions: map[string]int{}, states: map[string]int{}}
}

// repeat runs t.Repeat over actions with check as the invariant action ("") and records,
// after every step, the action that ran and the state the model is in.
func (c *modelCoverage) repeat(t *rapid.T, actions map[string]func(*rapid.T), check func(*rapid.T), state func() string) {
	wrapped := make(map[string]func(*rapid.T), len(actions)+1)
	for name, act := range actions {
		if c != nil {
			c.declared[name] = true
		}
		wrapped[name] = func(t *rapid.T) {
			act(t)
			if c != nil {
				c.actions[name]++
			}
		}
	}
	wrapped[""] = func(t *rapid.T) {
		check(t)
		if c != nil {
			c.states[state()]++
		}
	}
	t.Repeat(wrapped)
}

// ran records an outcome label (for example "ok:approve"); require can then demand it.
func (c *modelCoverage) ran(label string) {
	if c != nil {
		c.states[label]++
	}
}

// require fails unless every declared action ran and every state or outcome label in labels
// was reached.
func (c *modelCoverage) require(t *testing.T, labels ...string) {
	t.Helper()
	var missing []string
	for name := range c.declared {
		if c.actions[name] == 0 {
			missing = append(missing, "action "+name)
		}
	}
	for _, s := range labels {
		if c.states[s] == 0 {
			missing = append(missing, "state "+s)
		}
	}
	t.Logf("actions %v, states %v", c.actions, c.states)
	sort.Strings(missing)
	if len(missing) > 0 {
		t.Fatalf("generator never reached %v (actions %v, states %v)", missing, c.actions, c.states)
	}
}
