package internal

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestIsStuckJobStatus(t *testing.T) {
	terminalSuccess := mustJSON(t, JobStatus{Succeeded: 1})
	terminalFail := mustJSON(t, JobStatus{Failed: 1})
	active := mustJSON(t, JobStatus{Active: 1})
	skipped := mustJSON(t, JobStatus{Skipped: true})
	unknown := mustJSON(t, JobStatus{OutcomeUnknown: true})

	cases := []struct {
		name  string
		input string
		want  bool
	}{
		{"empty status is stuck", "", true},
		{"active-only status is stuck", active, true},
		{"zero-value status is stuck", `{}`, true},
		{"succeeded status is terminal", terminalSuccess, false},
		{"failed status is terminal", terminalFail, false},
		{"skipped status is not stuck", skipped, false},
		{"outcome-unknown status is not stuck", unknown, false},
		{"corrupted non-empty json is not stuck", `{not-json`, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := isStuckJobStatus(tc.input); got != tc.want {
				t.Errorf("isStuckJobStatus(%q) = %v, want %v", tc.input, got, tc.want)
			}
		})
	}
}

func TestConditionalStatusWhere(t *testing.T) {
	query, args := ConditionalStatusWhere("neutron-job-1")
	validFinal, finalArgs := validFinalWhereArgs()
	wantQuery := "name = ? AND COALESCE(status, '') NOT LIKE ? AND NOT " + validFinal
	wantArgs := append([]interface{}{"neutron-job-1", OutcomeUnknownStatusClause}, finalArgs...)
	if query != wantQuery {
		t.Fatalf("query = %q, want %q", query, wantQuery)
	}
	if len(args) != len(wantArgs) {
		t.Fatalf("args = %v, want %v", args, wantArgs)
	}
	for i := range wantArgs {
		if args[i] != wantArgs[i] {
			t.Errorf("args[%d] = %v, want %v", i, args[i], wantArgs[i])
		}
	}

	derivedQuery, derivedArgs := DerivedTerminalStatusWhere("neutron-job-1")
	wantDerived := "name = ? AND NOT " + validFinal
	if derivedQuery != wantDerived {
		t.Fatalf("derived query = %q, want %q", derivedQuery, wantDerived)
	}
	wantDerivedArgs := append([]interface{}{"neutron-job-1"}, finalArgs...)
	if len(derivedArgs) != len(wantDerivedArgs) {
		t.Fatalf("derived args = %v, want %v", derivedArgs, wantDerivedArgs)
	}
	for i := range wantDerivedArgs {
		if derivedArgs[i] != wantDerivedArgs[i] {
			t.Errorf("derived args[%d] = %v, want %v", i, derivedArgs[i], wantDerivedArgs[i])
		}
	}

	cases := []struct {
		name        string
		status      string
		wantAllowed bool           // non-final writes (StatusWriteAllowed)
		wantDerived bool           // K8s-derived terminal writes (DerivedTerminalWriteAllowed)
	}{
		{"empty status", "", true, true},
		{"active-only status", mustJSON(t, JobStatus{Active: 1}), true, true},
		{"runner final report", mustJSON(t, JobStatus{Succeeded: 1, Final: true}), false, false},
		{"reconciler final status", mustJSON(t, JobStatus{Failed: 1, Final: true}), false, false},
		{"outcome unknown status", mustJSON(t, JobStatus{OutcomeUnknown: true}), false, true},
		{"malformed final without outcome", mustJSON(t, JobStatus{Final: true, Active: 1}), true, true},
		{"per-step success without final", mustJSON(t, JobStatus{Succeeded: 1}), true, true},
		// A quoted `"final":true` inside Description is escaped in JSON, so the
		// LIKE clauses must not mistake it for the Final key.
		{"escaped text in description", mustJSON(t, JobStatus{Description: `saw "final":true in logs`}), true, true},
		{"corrupted status", `{not-json`, true, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := StatusWriteAllowed(tc.status); got != tc.wantAllowed {
				t.Errorf("StatusWriteAllowed(%q) = %v, want %v", tc.status, got, tc.wantAllowed)
			}
			if got := DerivedTerminalWriteAllowed(tc.status); got != tc.wantDerived {
				t.Errorf("DerivedTerminalWriteAllowed(%q) = %v, want %v", tc.status, got, tc.wantDerived)
			}
		})
	}
}

func TestIsConvergedPodPhase(t *testing.T) {
	cases := []struct {
		phase  string
		target string
		want   bool
	}{
		{"Succeeded", "Failed", true},
		{"Failed", "Succeeded", true},
		{"Unknown", "Succeeded", false},
		{"Unknown", "Failed", false},
		{"Unknown", "Unknown", true},
		{"Running", "Unknown", false},
		{"Pending", "Succeeded", false},
	}
	for _, tc := range cases {
		if got := IsConvergedPodPhase(tc.phase, tc.target); got != tc.want {
			t.Errorf("IsConvergedPodPhase(%q, %q) = %v, want %v", tc.phase, tc.target, got, tc.want)
		}
	}
}

func TestNeedsHeal(t *testing.T) {
	terminalSuccess := mustJSON(t, JobStatus{Succeeded: 1})
	active := mustJSON(t, JobStatus{Active: 1})
	outcomeUnknown := mustJSON(t, JobStatus{OutcomeUnknown: true})

	cases := []struct {
		name   string
		status string
		pods   []PipelinePod
		want   bool
	}{
		{
			name:   "non-terminal status needs heal",
			status: active,
			want:   true,
		},
		{
			name:   "empty status needs heal",
			status: "",
			want:   true,
		},
		{
			name:   "terminal status with terminal pods is fine",
			status: terminalSuccess,
			pods:   []PipelinePod{{Phase: "Succeeded"}},
			want:   false,
		},
		{
			name:   "terminal status with no pods is fine",
			status: terminalSuccess,
			want:   false,
		},
		{
			name:   "terminal status with running pod needs heal",
			status: terminalSuccess,
			pods:   []PipelinePod{{Phase: "Running"}},
			want:   true,
		},
		{
			name:   "terminal status with pending pod needs heal",
			status: terminalSuccess,
			pods:   []PipelinePod{{Phase: "Pending"}},
			want:   true,
		},
		{
			name:   "terminal status with failed pod is fine",
			status: terminalSuccess,
			pods:   []PipelinePod{{Phase: "Failed"}},
			want:   false,
		},
		{
			name:   "outcome-unknown status with unknown pod is converged",
			status: outcomeUnknown,
			pods:   []PipelinePod{{Phase: "Unknown"}},
			want:   false,
		},
		{
			name:   "outcome-unknown status still heals a running pod",
			status: outcomeUnknown,
			pods:   []PipelinePod{{Phase: "Running"}},
			want:   true,
		},
		{
			name:   "terminal status with Unknown pod needs real phase write",
			status: terminalSuccess,
			pods:   []PipelinePod{{Phase: "Unknown"}},
			want:   true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := needsHeal(tc.status, tc.pods); got != tc.want {
				t.Errorf("needsHeal(%q, %+v) = %v, want %v", tc.status, tc.pods, got, tc.want)
			}
		})
	}
}

func TestStatusSearchClause(t *testing.T) {
	cases := []struct {
		word   string
		wantOK bool
		// what the clause must match, expressed as a JSON status payload
		matches []string
		misses  []string
	}{
		{
			word:    "running",
			wantOK:  true,
			matches: []string{mustJSON(t, JobStatus{Active: 1})},
			misses: []string{
				"", mustJSON(t, JobStatus{Succeeded: 1}), mustJSON(t, JobStatus{Failed: 1}),
				// The value is a 0/1 flag today, but the LIKE must not match a
				// multi-digit value whose first digit happens to be 1.
				mustJSON(t, JobStatus{Active: 10}),
			},
		},
		{
			word:    "failed",
			wantOK:  true,
			matches: []string{mustJSON(t, JobStatus{Failed: 1})},
			misses:  []string{"", mustJSON(t, JobStatus{Active: 1})},
		},
		{
			// Pending used to be a client-side notion: no outcome flag set at
			// all, usually an empty status. It must stay searchable.
			word:    "pending",
			wantOK:  true,
			matches: []string{"", `{}`, mustJSON(t, JobStatus{})},
			misses: []string{
				mustJSON(t, JobStatus{Active: 1}),
				mustJSON(t, JobStatus{Succeeded: 1}),
				mustJSON(t, JobStatus{Failed: 1}),
				mustJSON(t, JobStatus{Skipped: true}),
				mustJSON(t, JobStatus{OutcomeUnknown: true}),
				// Deliberately loose on the negated side: any occurrence of the
				// flag means there is activity, so the run is not pending.
				mustJSON(t, JobStatus{Active: 10}),
			},
		},
		{
			word:    "skipped",
			wantOK:  true,
			matches: []string{mustJSON(t, JobStatus{Skipped: true})},
			misses:  []string{"", mustJSON(t, JobStatus{Active: 1})},
		},
		{
			word:    "skip",
			wantOK:  true,
			matches: []string{mustJSON(t, JobStatus{Skipped: true})},
			misses:  []string{"", mustJSON(t, JobStatus{Succeeded: 1})},
		},
		{word: "order-service", wantOK: false},
		{word: "", wantOK: false},
	}

	for _, tc := range cases {
		t.Run(tc.word, func(t *testing.T) {
			clause, ok := statusSearchClause(tc.word)
			if ok != tc.wantOK {
				t.Fatalf("statusSearchClause(%q) ok = %v, want %v", tc.word, ok, tc.wantOK)
			}
			if !ok {
				return
			}
			for _, status := range tc.matches {
				if !clauseMatchesStatus(t, clause, status) {
					t.Errorf("clause for %q should match status %s", tc.word, status)
				}
			}
			for _, status := range tc.misses {
				if clauseMatchesStatus(t, clause, status) {
					t.Errorf("clause for %q should NOT match status %s", tc.word, status)
				}
			}
		})
	}
}

// clauseMatchesStatus evaluates one of the statusSearchClause predicates the way
// MySQL would for a single status value, so the clauses can be checked without a
// database. Supported shape: OR-ed groups of AND-ed atoms, where an atom is a
// LIKE, a negated LIKE, an emptiness check, or an IS NULL check on status.
func clauseMatchesStatus(t *testing.T, clause, status string) bool {
	t.Helper()
	clause = strings.TrimSuffix(strings.TrimPrefix(strings.TrimSpace(clause), "("), ")")
	for _, group := range strings.Split(clause, " OR ") {
		matched := true
		for _, atom := range strings.Split(strings.Trim(group, "()"), " AND ") {
			if !atomMatchesStatus(t, strings.TrimSpace(atom), status) {
				matched = false
				break
			}
		}
		if matched {
			return true
		}
	}
	return false
}

func atomMatchesStatus(t *testing.T, atom, status string) bool {
	t.Helper()
	switch {
	case atom == "status IS NULL":
		return false // the column is written as '' rather than NULL
	case atom == "status = ''":
		return status == ""
	case strings.HasPrefix(atom, "status NOT LIKE '%"):
		needle := strings.TrimSuffix(strings.TrimPrefix(atom, "status NOT LIKE '%"), "%'")
		return !strings.Contains(status, needle)
	case strings.HasPrefix(atom, "status LIKE '%"):
		needle := strings.TrimSuffix(strings.TrimPrefix(atom, "status LIKE '%"), "%'")
		return strings.Contains(status, needle)
	default:
		t.Fatalf("unsupported clause atom %q — update the test helper", atom)
		return false
	}
}

func mustJSON(t *testing.T, v interface{}) string {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	return string(b)
}
