package internal

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestIsStuckJobStatus(t *testing.T) {
	terminalSuccess := mustJSON(t, JobStatus{Final: true, Succeeded: 1})
	terminalFail := mustJSON(t, JobStatus{Final: true, Failed: 1})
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
		{"clean final succeeded is terminal", terminalSuccess, false},
		{"clean final failed is terminal", terminalFail, false},
		{"skipped status is not stuck", skipped, false},
		{"outcome-unknown status is not stuck", unknown, false},
		{"corrupted non-empty json is not stuck", `{not-json`, false},
		{"dirty active plus succeeded needs heal", mustJSON(t, JobStatus{Active: 1, Succeeded: 1}), true},
		{"dirty active plus failed needs heal", mustJSON(t, JobStatus{Active: 1, Failed: 1, Final: true}), true},
		{"step success without final needs heal", mustJSON(t, JobStatus{Succeeded: 1}), true},
		{"final with both outcomes needs heal", mustJSON(t, JobStatus{Final: true, Succeeded: 1, Failed: 1}), true},
		{"final with out-of-range outcome needs heal", mustJSON(t, JobStatus{Final: true, Succeeded: 2}), true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := isStuckJobStatus(tc.input); got != tc.want {
				t.Errorf("isStuckJobStatus(%q) = %v, want %v", tc.input, got, tc.want)
			}
		})
	}
}

// IsValidFinalStatus is the canonical contract shared by validateIncomingReport,
// isFinalReport, the conditional write helpers and (mirrored by) the SQL
// predicates.
func TestIsValidFinalStatus(t *testing.T) {
	cases := []struct {
		name   string
		status JobStatus
		want   bool
	}{
		{"canonical success", JobStatus{Final: true, Active: 0, Succeeded: 1}, true},
		{"canonical failure", JobStatus{Final: true, Active: 0, Failed: 1}, true},
		{"running", JobStatus{Active: 1}, false},
		{"per-step success without final", JobStatus{Succeeded: 1}, false},
		{"final with active", JobStatus{Final: true, Active: 1, Succeeded: 1}, false},
		{"final with succeeded out of range", JobStatus{Final: true, Succeeded: 2}, false},
		{"final with negative success", JobStatus{Final: true, Succeeded: -1}, false},
		{"final with both outcomes", JobStatus{Final: true, Succeeded: 1, Failed: 1}, false},
		{"final without outcome", JobStatus{Final: true}, false},
		{"final skipped", JobStatus{Final: true, Succeeded: 1, Skipped: true}, false},
		{"final outcome unknown", JobStatus{Final: true, Failed: 1, OutcomeUnknown: true}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := IsValidFinalStatus(tc.status); got != tc.want {
				t.Errorf("IsValidFinalStatus(%+v) = %v, want %v", tc.status, got, tc.want)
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
		// Anything that does not satisfy the canonical contract is recoverable.
		{"dirty active plus final success", mustJSON(t, JobStatus{Active: 1, Succeeded: 1, Final: true}), true, true},
		{"final with out-of-range success", mustJSON(t, JobStatus{Final: true, Succeeded: 2}), true, true},
		{"final with both outcomes", mustJSON(t, JobStatus{Final: true, Succeeded: 1, Failed: 1}), true, true},
		{"final with negative outcome", mustJSON(t, JobStatus{Final: true, Succeeded: -1}), true, true},
		{"final with outcome unknown flag", mustJSON(t, JobStatus{Final: true, Failed: 1, OutcomeUnknown: true}), false, true},
		{"final with skipped flag", mustJSON(t, JobStatus{Final: true, Succeeded: 1, Skipped: true}), true, true},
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

func TestMarkCompletedWhere(t *testing.T) {
	query, args := MarkCompletedWhere("neutron-job-1")
	if query != "name = ? AND completed = ?" {
		t.Fatalf("query = %q, want first-completion predicate", query)
	}
	if len(args) != 2 || args[0] != "neutron-job-1" || args[1] != false {
		t.Fatalf("args = %v, want [neutron-job-1 false]", args)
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
	terminalSuccess := mustJSON(t, JobStatus{Final: true, Succeeded: 1})
	stepSuccess := mustJSON(t, JobStatus{Active: 0, Succeeded: 1, Failed: 0})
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
		{
			name:   "dirty active plus succeeded status needs heal",
			status: mustJSON(t, JobStatus{Active: 1, Succeeded: 1, Final: true}),
			pods:   []PipelinePod{{Phase: "Succeeded"}},
			want:   true,
		},
		{
			name:   "step success without final and no pods needs heal",
			status: stepSuccess,
			want:   true,
		},
		{
			name:   "step success without final with failed pod needs heal",
			status: stepSuccess,
			pods:   []PipelinePod{{Phase: "Failed"}},
			want:   true,
		},
		{
			name:   "step success without final with succeeded pod needs heal",
			status: stepSuccess,
			pods:   []PipelinePod{{Phase: "Succeeded"}},
			want:   true,
		},
		{
			name:   "dirty active final with no pods needs heal",
			status: mustJSON(t, JobStatus{Active: 1, Succeeded: 1, Final: true}),
			want:   true,
		},
		{
			name:   "corrupted status is not healed",
			status: `{not-json`,
			want:   false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := NeedsHeal(tc.status, tc.pods); got != tc.want {
				t.Errorf("NeedsHeal(%q, %+v) = %v, want %v", tc.status, tc.pods, got, tc.want)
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
		{
			word:    "unknown",
			wantOK:  true,
			matches: []string{mustJSON(t, JobStatus{OutcomeUnknown: true})},
			misses: []string{
				"", mustJSON(t, JobStatus{Active: 1}),
				mustJSON(t, JobStatus{Description: "unknown host"}),
			},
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

// TestFinalStatusSQLEvaluatesLikeGoContract evaluates the actual SQL predicates
// returned by validFinalWhereArgs / ConditionalStatusWhere /
// DerivedTerminalStatusWhere against the same persisted JSON values as the Go
// helpers. If either side drifts (e.g. succeeded:2 or active:1), this fails.
func TestFinalStatusSQLEvaluatesLikeGoContract(t *testing.T) {
	const jobName = "neutron-job-1"
	statuses := []JobStatus{
		{},
		{Active: 1},
		{Active: 10},
		{Active: 2, Final: true, Succeeded: 1},
		{Succeeded: 1},
		{Failed: 1},
		{Final: true, Succeeded: 1},
		{Final: true, Failed: 1},
		{Final: true, Active: 1, Succeeded: 1},
		{Final: true, Succeeded: 2},
		{Final: true, Succeeded: -1},
		{Final: true, Succeeded: 1, Failed: 1},
		{Final: true},
		{Final: true, Succeeded: 1, Skipped: true},
		{Final: true, Failed: 1, OutcomeUnknown: true},
		{OutcomeUnknown: true},
		{Skipped: true},
		{Description: `saw "final":true and "succeeded":1`},
	}
	// Full cross-product from the review: with active=0, final=true, any
	// (succeeded, failed) combination other than (1,0)/(0,1) must be invalid.
	for _, s := range []int{-1, 0, 1, 2} {
		for _, f := range []int{-1, 0, 1, 2} {
			statuses = append(statuses, JobStatus{Final: true, Active: 0, Succeeded: s, Failed: f})
		}
	}
	payloads := []string{"", "{}", `{not-json`}
	for _, st := range statuses {
		payloads = append(payloads, mustJSON(t, st))
	}

	validExpr, validArgs := validFinalWhereArgs()
	condExpr, condArgs := ConditionalStatusWhere(jobName)
	derivedExpr, derivedArgs := DerivedTerminalStatusWhere(jobName)

	for _, payload := range payloads {
		var parsed JobStatus
		if payload != "" {
			_ = json.Unmarshal([]byte(payload), &parsed)
		}
		env := sqlEnv{name: jobName, status: payload}
		if got, want := evalSQL(t, validExpr, validArgs, env), IsValidFinalStatus(parsed); got != want {
			t.Errorf("validFinal SQL(%s) = %v, want IsValidFinalStatus = %v", payload, got, want)
		}
		if got, want := evalSQL(t, condExpr, condArgs, env), StatusWriteAllowed(payload); got != want {
			t.Errorf("ConditionalStatusWhere(%s) = %v, want StatusWriteAllowed = %v", payload, got, want)
		}
		if got, want := evalSQL(t, derivedExpr, derivedArgs, env), DerivedTerminalWriteAllowed(payload); got != want {
			t.Errorf("DerivedTerminalStatusWhere(%s) = %v, want DerivedTerminalWriteAllowed = %v", payload, got, want)
		}
	}
}

type sqlEnv struct {
	name   string
	status string
}

// evalSQL evaluates the small SQL subset produced by the status predicates:
// parentheses, AND/OR/NOT, `name = ?`, and
// `COALESCE(status, '') [NOT] LIKE ?`. It mirrors MySQL precedence
// (NOT > AND > OR) and LIKE patterns containing `%`.
func evalSQL(t *testing.T, expr string, args []interface{}, env sqlEnv) bool {
	t.Helper()
	expr = strings.ReplaceAll(expr, "COALESCE(status, '')", "COALESCE_STATUS")
	expr = strings.ReplaceAll(expr, "(", " ( ")
	expr = strings.ReplaceAll(expr, ")", " ) ")
	fields := strings.Fields(expr)
	pos, argIdx := 0, 0

	nextArg := func() string {
		if argIdx >= len(args) {
			t.Fatalf("SQL predicate used more placeholders than args: %q", expr)
		}
		s, ok := args[argIdx].(string)
		if !ok {
			t.Fatalf("arg %d is %T, want string", argIdx, args[argIdx])
		}
		argIdx++
		return s
	}

	var parseOr, parseAnd, parseNot, parsePrimary func() bool
	parseOr = func() bool {
		v := parseAnd()
		for pos < len(fields) && fields[pos] == "OR" {
			pos++
			rhs := parseAnd()
			v = v || rhs
		}
		return v
	}
	parseAnd = func() bool {
		v := parseNot()
		for pos < len(fields) && fields[pos] == "AND" {
			pos++
			rhs := parseNot()
			v = v && rhs
		}
		return v
	}
	parseNot = func() bool {
		if pos < len(fields) && fields[pos] == "NOT" {
			pos++
			return !parseNot()
		}
		return parsePrimary()
	}
	parsePrimary = func() bool {
		if pos >= len(fields) {
			t.Fatalf("unexpected end of SQL predicate %q", expr)
		}
		switch fields[pos] {
		case "(":
			pos++
			v := parseOr()
			if pos >= len(fields) || fields[pos] != ")" {
				t.Fatalf("unbalanced parentheses in %q", expr)
			}
			pos++
			return v
		case "name":
			if pos+2 >= len(fields) || fields[pos+1] != "=" || fields[pos+2] != "?" {
				t.Fatalf("unsupported name predicate in %q", expr)
			}
			pos += 3
			return env.name == nextArg()
		case "COALESCE_STATUS":
			pos++
			neg := false
			if pos < len(fields) && fields[pos] == "NOT" {
				neg = true
				pos++
			}
			if pos+1 >= len(fields) || fields[pos] != "LIKE" || fields[pos+1] != "?" {
				t.Fatalf("unsupported status predicate near %v", fields[pos:])
			}
			pos += 2
			matched := sqlLike(env.status, nextArg())
			if neg {
				return !matched
			}
			return matched
		default:
			t.Fatalf("unsupported SQL token %q in %q", fields[pos], expr)
			return false
		}
	}

	got := parseOr()
	if pos != len(fields) {
		t.Fatalf("SQL predicate not fully consumed: %v", fields[pos:])
	}
	if argIdx != len(args) {
		t.Fatalf("SQL predicate consumed %d args, got %d", argIdx, len(args))
	}
	return got
}

func sqlLike(s, pattern string) bool {
	parts := strings.Split(pattern, "%")
	if len(parts) == 1 {
		return s == pattern
	}
	if !strings.HasPrefix(s, parts[0]) {
		return false
	}
	s = s[len(parts[0]):]
	for _, mid := range parts[1 : len(parts)-1] {
		idx := strings.Index(s, mid)
		if idx < 0 {
			return false
		}
		s = s[idx+len(mid):]
	}
	return strings.HasSuffix(s, parts[len(parts)-1])
}
