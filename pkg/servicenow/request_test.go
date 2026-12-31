package servicenow

import (
	"context"
	"net/http"
	"testing"
)

func newTestRequest(t *testing.T) *http.Request {
	t.Helper()
	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "https://example.service-now.com/api/now/table/sys_user", nil)
	if err != nil {
		t.Fatalf("unexpected error building request: %v", err)
	}
	return req
}

func applyReqOpts(req *http.Request, opts ...ReqOpt) {
	for _, o := range opts {
		o(req)
	}
}

func TestBuildDomainQuery(t *testing.T) {
	tests := []struct {
		name    string
		field   string
		domains []string
		want    string
	}{
		{
			name:    "multiple domains are OR'd",
			field:   "user.email",
			domains: []string{"example.com", "example.org"},
			want:    "user.emailENDSWITH@example.com^ORuser.emailENDSWITH@example.org",
		},
		{
			name:    "single domain",
			field:   "email",
			domains: []string{"a.com"},
			want:    "emailENDSWITH@a.com",
		},
		{
			name:    "no domains is a no-op",
			field:   "email",
			domains: nil,
			want:    "",
		},
		{
			name:    "blank domains are skipped",
			field:   "email",
			domains: []string{"", "   "},
			want:    "",
		},
		{
			name:    "domains are trimmed and lowercased",
			field:   "email",
			domains: []string{" Example.com "},
			want:    "emailENDSWITH@example.com",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := buildDomainQuery(tc.field, tc.domains)
			if got != tc.want {
				t.Errorf("buildDomainQuery(%q, %v) = %q, want %q", tc.field, tc.domains, got, tc.want)
			}
		})
	}
}

// TestPrepareUserFilters_Regression pins the pre-refactor byte-for-byte
// output of prepareUserFilters now that it's built on top of buildDomainQuery.
func TestPrepareUserFilters_Regression(t *testing.T) {
	got := prepareUserFilters([]string{"a.com"}, nil)
	want := "emailENDSWITH@a.com"
	if got.Query != want {
		t.Errorf("prepareUserFilters(...).Query = %q, want %q", got.Query, want)
	}
}

func TestPrepareUserToRoleFilter(t *testing.T) {
	tests := []struct {
		name    string
		userId  string
		roleId  string
		domains []string
		want    string
	}{
		{
			name:    "enumeration (Grants) with allowed domains filters by domain",
			userId:  "",
			roleId:  "ROLE1",
			domains: []string{"example.com"},
			want:    "role=ROLE1^user.emailENDSWITH@example.com",
		},
		{
			name:    "enumeration with multiple allowed domains ORs the domain conditions, ANDed with role=",
			userId:  "",
			roleId:  "ROLE1",
			domains: []string{"example.com", "example.org"},
			want:    "role=ROLE1^user.emailENDSWITH@example.com^ORuser.emailENDSWITH@example.org",
		},
		{
			name:    "provisioning check for a specific user does not filter by domain",
			userId:  "USER1",
			roleId:  "ROLE1",
			domains: []string{"example.com"},
			want:    "user=USER1^role=ROLE1",
		},
		{
			name:    "no allowed domains is a no-op",
			userId:  "",
			roleId:  "ROLE1",
			domains: nil,
			want:    "role=ROLE1",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := prepareUserToRoleFilter(tc.userId, tc.roleId, tc.domains)
			if got.Query != tc.want {
				t.Errorf("prepareUserToRoleFilter(%q, %q, %v).Query = %q, want %q", tc.userId, tc.roleId, tc.domains, got.Query, tc.want)
			}
		})
	}
}

func TestPrepareUserToGroupFilter(t *testing.T) {
	tests := []struct {
		name    string
		userId  string
		groupId string
		domains []string
		want    string
	}{
		{
			name:    "enumeration (Grants) with allowed domains filters by domain",
			userId:  "",
			groupId: "GROUP1",
			domains: []string{"example.com"},
			want:    "group=GROUP1^user.emailENDSWITH@example.com",
		},
		{
			name:    "enumeration with multiple allowed domains ORs the domain conditions, ANDed with group=",
			userId:  "",
			groupId: "GROUP1",
			domains: []string{"example.com", "example.org"},
			want:    "group=GROUP1^user.emailENDSWITH@example.com^ORuser.emailENDSWITH@example.org",
		},
		{
			name:    "provisioning check for a specific user does not filter by domain",
			userId:  "USER1",
			groupId: "GROUP1",
			domains: []string{"example.com"},
			want:    "user=USER1^group=GROUP1",
		},
		{
			name:    "no allowed domains is a no-op",
			userId:  "",
			groupId: "GROUP1",
			domains: nil,
			want:    "group=GROUP1",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := prepareUserToGroupFilter(tc.userId, tc.groupId, tc.domains)
			if got.Query != tc.want {
				t.Errorf("prepareUserToGroupFilter(%q, %q, %v).Query = %q, want %q", tc.userId, tc.groupId, tc.domains, got.Query, tc.want)
			}
		})
	}
}

func TestKeysetCursorFragment(t *testing.T) {
	tests := []struct {
		name   string
		lastID string
		want   string
	}{
		{
			name:   "first page orders by sys_id without seeking",
			lastID: "",
			want:   "ORDERBYsys_id",
		},
		{
			name:   "subsequent page seeks past lastID with the literal > operator",
			lastID: "abc123",
			want:   "sys_id>abc123^ORDERBYsys_id",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := keysetCursorFragment(tc.lastID)
			if got != tc.want {
				t.Errorf("keysetCursorFragment(%q) = %q, want %q", tc.lastID, got, tc.want)
			}
		})
	}
}

// TestKeysetPaginationVarsToReqOptions_ComposesWithFilterQuery mirrors how
// client.go builds requests: filter options first, then keyset pagination
// options appended after in the same ReqOpt slice. The seek condition must
// AND onto the existing filter query rather than clobbering it.
func TestKeysetPaginationVarsToReqOptions_ComposesWithFilterQuery(t *testing.T) {
	filterOpts := filterToReqOptions(prepareUserToRoleFilter("", "ROLE1", []string{"example.com"}))
	paginationOpts := keysetPaginationVarsToReqOptions(&KeysetPaginationVars{Limit: 50, LastID: "abc123"})

	req := newTestRequest(t)
	applyReqOpts(req, filterOpts...)
	applyReqOpts(req, paginationOpts...)

	wantQuery := "role=ROLE1^user.emailENDSWITH@example.com^sys_id>abc123^ORDERBYsys_id"
	if got := req.URL.Query().Get("sysparm_query"); got != wantQuery {
		t.Errorf("sysparm_query = %q, want %q", got, wantQuery)
	}
	if got := req.URL.Query().Get("sysparm_limit"); got != "50" {
		t.Errorf("sysparm_limit = %q, want %q", got, "50")
	}
}

// TestKeysetPaginationVarsToReqOptions_ComposesWithMultiDomainFilterQuery is
// the 2+ allowed-domains variant of the test above: the seek condition must
// AND onto the *entire* filter query, including every OR'd domain branch,
// not just the last one. Confirmed against a real ServiceNow instance: a
// role/group scope combined with a 2-domain filter and an unsatisfiable seek
// (sys_id greater than the max possible value) returned zero rows, proving
// the seek constrains every branch rather than only the trailing one.
func TestKeysetPaginationVarsToReqOptions_ComposesWithMultiDomainFilterQuery(t *testing.T) {
	filterOpts := filterToReqOptions(prepareUserToRoleFilter("", "ROLE1", []string{"example.com", "example.org"}))
	paginationOpts := keysetPaginationVarsToReqOptions(&KeysetPaginationVars{Limit: 50, LastID: "abc123"})

	req := newTestRequest(t)
	applyReqOpts(req, filterOpts...)
	applyReqOpts(req, paginationOpts...)

	wantQuery := "role=ROLE1^user.emailENDSWITH@example.com^ORuser.emailENDSWITH@example.org^sys_id>abc123^ORDERBYsys_id"
	if got := req.URL.Query().Get("sysparm_query"); got != wantQuery {
		t.Errorf("sysparm_query = %q, want %q", got, wantQuery)
	}
}

func TestNextKeysetToken(t *testing.T) {
	type item struct{ id string }
	idFn := func(i item) string { return i.id }

	// ServiceNow doesn't reliably honor sysparm_limit's exact row count, so a
	// short-but-nonempty page must still yield a cursor, or the listing
	// silently truncates.
	t.Run("short but nonempty page continues pagination", func(t *testing.T) {
		items := []item{{"a"}, {"b"}}
		got, err := nextKeysetToken(items, idFn)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if got != "b" {
			t.Errorf("nextKeysetToken(...) = %q, want %q (must not treat a short page as the last one)", got, "b")
		}
	})

	t.Run("full page continues from the last row's sys_id", func(t *testing.T) {
		items := []item{{"a"}, {"b"}, {"c"}}
		got, err := nextKeysetToken(items, idFn)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if got != "c" {
			t.Errorf("nextKeysetToken(...) = %q, want %q", got, "c")
		}
	})

	t.Run("empty page terminates pagination", func(t *testing.T) {
		got, err := nextKeysetToken([]item{}, idFn)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if got != "" {
			t.Errorf("nextKeysetToken(...) = %q, want empty token", got)
		}
	})

	// sys_user_role/sys_user_has_role/sys_group_has_role rows written by
	// third-party update sets can carry non-canonical sys_ids -- short,
	// human-chosen names, or hex with a stray trailing character. These must
	// still produce a usable cursor instead of poisoning the next page.
	t.Run("non-canonical human-chosen sys_id still produces a cursor", func(t *testing.T) {
		items := []item{{"vendor_user_role"}}
		got, err := nextKeysetToken(items, idFn)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if got != "vendor_user_role" {
			t.Errorf("nextKeysetToken(...) = %q, want %q", got, "vendor_user_role")
		}
	})

	t.Run("31-hex-plus-trailing-char sys_id still produces a cursor", func(t *testing.T) {
		items := []item{{"0123456789abcdef0123456789abcdeg"}}
		got, err := nextKeysetToken(items, idFn)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if got != "0123456789abcdef0123456789abcdeg" {
			t.Errorf("nextKeysetToken(...) = %q, want %q", got, "0123456789abcdef0123456789abcdeg")
		}
	})

	t.Run("mixed-case sys_id is preserved, not lowercased", func(t *testing.T) {
		items := []item{{"AbC123"}}
		got, err := nextKeysetToken(items, idFn)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if got != "AbC123" {
			t.Errorf("nextKeysetToken(...) = %q, want %q (case must survive the round trip)", got, "AbC123")
		}
	})

	t.Run("sys_id with a query-injection character is rejected at the producing page", func(t *testing.T) {
		items := []item{{"abc^ORDERBYname"}}
		if _, err := nextKeysetToken(items, idFn); err == nil {
			t.Error("nextKeysetToken(...) = nil error, want a rejection: this sys_id could break out of the sysparm_query fragment")
		}
	})

	// : has no meaning in sysparm_query -- it was only rejected because the
	// token format used to delimit cursor/offset with it. The delimiter is
	// now ^, so a sys_id containing : must round-trip like any other.
	t.Run("sys_id containing a colon still produces a cursor", func(t *testing.T) {
		items := []item{{"qa:colon:example"}}
		got, err := nextKeysetToken(items, idFn)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if got != "qa:colon:example" {
			t.Errorf("nextKeysetToken(...) = %q, want %q", got, "qa:colon:example")
		}
	})
}

// TestParseKeysetToken_RoundTripsNonCanonicalCursors: the cursor produced by
// EncodeKeysetToken must parse back byte-for-byte,
// including case, for the sys_id shapes that broke pagination permanently.
func TestParseKeysetToken_RoundTripsNonCanonicalCursors(t *testing.T) {
	tests := []struct {
		name   string
		lastID string
		offset int
	}{
		{name: "canonical 32-hex", lastID: "0123456789abcdef0123456789abcde0", offset: 0},
		{name: "human-chosen short id", lastID: "vendor_user_role", offset: 0},
		{name: "31-hex plus trailing non-hex char", lastID: "0123456789abcdef0123456789abcdeg", offset: 0},
		{name: "mixed case", lastID: "AbC123", offset: 0},
		{name: "32-digit all-numeric sys_id", lastID: "00000000000000000000000000000042", offset: 0},
		{name: "short all-numeric sys_id", lastID: "12345", offset: 0},
		{name: "short all-numeric sys_id with a skip offset", lastID: "12345", offset: 50},
		{name: "with a skip offset", lastID: "vendor_user_role", offset: 50},
		{name: "colon-bearing sys_id", lastID: "qa:colon:example", offset: 0},
		{name: "colon-bearing sys_id with a skip offset", lastID: "qa:colon:example", offset: 50},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			token, err := EncodeKeysetToken(tc.lastID, tc.offset)
			if err != nil {
				t.Fatalf("EncodeKeysetToken(%q, %d) returned an error: %v", tc.lastID, tc.offset, err)
			}

			gotID, gotOffset, err := ParseKeysetToken(token)
			if err != nil {
				t.Fatalf("ParseKeysetToken(%q) returned an error: %v", token, err)
			}
			if gotID != tc.lastID {
				t.Errorf("ParseKeysetToken(%q) id = %q, want %q", token, gotID, tc.lastID)
			}
			if gotOffset != tc.offset {
				t.Errorf("ParseKeysetToken(%q) offset = %d, want %d", token, gotOffset, tc.offset)
			}
		})
	}
}

// TestEncodeKeysetToken_RejectsQueryInjectionCharacters guards the reason the
// cursor charset is restricted at all: the cursor is interpolated unescaped
// into a sysparm_query fragment (keysetCursorFragment), so characters like
// ^ or = must never reach EncodeKeysetToken's output.
func TestEncodeKeysetToken_RejectsQueryInjectionCharacters(t *testing.T) {
	for _, lastID := range []string{"abc^ORDERBYname", "abc=1", "abc>1", "abc def", "abc'1"} {
		if _, err := EncodeKeysetToken(lastID, 0); err == nil {
			t.Errorf("EncodeKeysetToken(%q, 0) = nil error, want a rejection", lastID)
		}
	}
}

// TestEncodeKeysetToken_RejectsJavascriptSchemePrefix: keysetCursorFragment
// interpolates the cursor directly after "sys_id>", so a cursor beginning
// with "javascript:" would land exactly where ServiceNow's encoded-query
// idiom evaluates a script server-side (e.g.
// "sys_created_on>javascript:gs.beginningOfToday()"). ':' is otherwise a
// legal cursor character, so this prefix needs its own check.
func TestEncodeKeysetToken_RejectsJavascriptSchemePrefix(t *testing.T) {
	for _, lastID := range []string{"javascript:gs.beginningOfToday()", "JavaScript:alert(1)"} {
		if _, err := EncodeKeysetToken(lastID, 0); err == nil {
			t.Errorf("EncodeKeysetToken(%q, 0) = nil error, want a rejection", lastID)
		}
	}
	// A sys_id that merely contains "javascript:" past the start must still
	// round-trip -- only the prefix position is dangerous.
	token, err := EncodeKeysetToken("qa_javascript:not_a_prefix", 0)
	if err != nil {
		t.Fatalf("EncodeKeysetToken(...) returned an error for a non-prefix occurrence: %v", err)
	}
	if token != "qa_javascript:not_a_prefix" {
		t.Errorf("EncodeKeysetToken(...) = %q, want the cursor unchanged", token)
	}
}

// TestParseKeysetToken_RejectsJavascriptSchemePrefix mirrors
// TestEncodeKeysetToken_RejectsJavascriptSchemePrefix on the parse side:
// ParseKeysetToken re-validates the charset independently of EncodeKeysetToken
// (its only intended producer), so it must not trust that a javascript:-prefixed
// cursor could only have arrived pre-rejected. Covers both the bare-cursor and
// "cursor^offset" shapes, since the prefix is dangerous in either.
func TestParseKeysetToken_RejectsJavascriptSchemePrefix(t *testing.T) {
	for _, token := range []string{"javascript:gs.beginningOfToday()", "JavaScript:alert(1)", "javascript:gs.foo()^0"} {
		if _, _, err := ParseKeysetToken(token); err == nil {
			t.Errorf("ParseKeysetToken(%q) = nil error, want a rejection (javascript: scheme prefix)", token)
		}
	}
}

// TestParseKeysetToken_RejectsLegacyColonOffsetShape guards the
// v1.1.19-v1.1.22 ':'-delimited "cursor:offset" format (released, though
// never promoted to the stable channel): now that ':' is a legal cursor
// character, a bare token ending in ":<digits>" is genuinely ambiguous
// between "a real cursor that happens to end that way" and "a legacy
// cursor/offset pair" persisted before a connector upgrade. ParseKeysetToken
// must reject it -- silently reading it as a bare cursor would drop the
// offset and seek from a cursor that never existed.
func TestParseKeysetToken_RejectsLegacyColonOffsetShape(t *testing.T) {
	for _, token := range []string{"vendor_user_role:50", "0123456789abcdef0123456789abcde0:50"} {
		if _, _, err := ParseKeysetToken(token); err == nil {
			t.Errorf("ParseKeysetToken(%q) = nil error, want a rejection (looks like a legacy cursor:offset pair)", token)
		}
	}
}

// TestEncodeKeysetToken_ColonOffsetSuffixSysIDRoundTrips guards the producer
// side of the same ambiguity: a live sys_id that happens to end in
// ":<digits>" (e.g. "vendor_user_role:50") must not be encoded bare, or
// ParseKeysetToken would reject it as a legacy cursor/offset pair on the
// very next page -- the same permanent-sync-failure shape
// TestEncodeKeysetToken_ShortAllNumericSysIDRoundTrips guards for a stale
// pre-keyset token. EncodeKeysetToken must force the "^offset" form instead,
// same as it does for a short all-numeric cursor.
func TestEncodeKeysetToken_ColonOffsetSuffixSysIDRoundTrips(t *testing.T) {
	token, err := EncodeKeysetToken("vendor_user_role:50", 0)
	if err != nil {
		t.Fatalf("EncodeKeysetToken(%q, 0) returned an error: %v", "vendor_user_role:50", err)
	}

	gotID, gotOffset, err := ParseKeysetToken(token)
	if err != nil {
		t.Fatalf("ParseKeysetToken(%q) returned an error: %v (the token EncodeKeysetToken just produced must be parseable)", token, err)
	}
	if gotID != "vendor_user_role:50" {
		t.Errorf("ParseKeysetToken(%q) id = %q, want %q", token, gotID, "vendor_user_role:50")
	}
	if gotOffset != 0 {
		t.Errorf("ParseKeysetToken(%q) offset = %d, want 0", token, gotOffset)
	}
}

// TestEncodeKeysetToken_ShortAllNumericSysIDRoundTrips guards against
// EncodeKeysetToken applying ParseKeysetToken's stale-legacy-token heuristic
// (reject a short all-numeric string) to a live row's sys_id -- and against
// the two functions disagreeing about the encoded shape. An earlier version
// of this fix relaxed EncodeKeysetToken to accept "12345" but left it encoded
// bare, which ParseKeysetToken then rejected as a stale legacy token: the
// same permanent-sync-failure bug, just moved from encode to parse. Asserting
// only the encoded string (not the round trip) is exactly how that went
// unnoticed, so this checks both.
func TestEncodeKeysetToken_ShortAllNumericSysIDRoundTrips(t *testing.T) {
	token, err := EncodeKeysetToken("12345", 0)
	if err != nil {
		t.Fatalf("EncodeKeysetToken(%q, 0) returned an error: %v", "12345", err)
	}

	gotID, gotOffset, err := ParseKeysetToken(token)
	if err != nil {
		t.Fatalf("ParseKeysetToken(%q) returned an error: %v (the token EncodeKeysetToken just produced must be parseable)", token, err)
	}
	if gotID != "12345" {
		t.Errorf("ParseKeysetToken(%q) id = %q, want %q", token, gotID, "12345")
	}
	if gotOffset != 0 {
		t.Errorf("ParseKeysetToken(%q) offset = %d, want 0", token, gotOffset)
	}
}

// TestParseKeysetToken_RejectsPreKeysetOffsetToken guards the boundary with
// baton-servicenow's pre-keyset (<=v1.1.18) pagination, which persisted a
// bare integer page offset with no delimiter at all -- a different format
// from anything ParseKeysetToken produces. v1.1.19 deliberately dropped
// special-casing for that shape (a failed sync never replaces the last
// completed one, so failing loudly is safe and preferable to permanent
// migration code); this pins that a short all-numeric token still fails
// loudly rather than silently mis-seeking under the current '^'-delimited
// format.
func TestParseKeysetToken_RejectsPreKeysetOffsetToken(t *testing.T) {
	if _, _, err := ParseKeysetToken("150"); err == nil {
		t.Error(`ParseKeysetToken("150") = nil error, want a rejection: this is a pre-keyset offset token, not a sys_id cursor`)
	}
}

// TestCappedForDomainFilter covers the page-size cap for the
// allowed-domains dot-walk filter (user.emailENDSWITH). The cap must apply
// only when the domain filter itself would apply (enumeration, userId=="",
// with allowed-domains configured) -- never to provisioning checks or when
// no domains are set.
func TestCappedForDomainFilter(t *testing.T) {
	tests := []struct {
		name    string
		userId  string
		domains []string
		limit   int
		want    int
	}{
		{
			name:    "enumeration with allowed domains caps a larger limit",
			userId:  "",
			domains: []string{"example.com"},
			limit:   200,
			want:    domainFilteredPageSize,
		},
		{
			name:    "enumeration with allowed domains leaves an already-small limit alone",
			userId:  "",
			domains: []string{"example.com"},
			limit:   10,
			want:    10,
		},
		{
			name:    "provisioning check (specific userId) is never capped",
			userId:  "USER1",
			domains: []string{"example.com"},
			limit:   200,
			want:    200,
		},
		{
			name:    "no allowed domains is never capped",
			userId:  "",
			domains: nil,
			limit:   200,
			want:    200,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := cappedForDomainFilter(tc.userId, tc.domains, KeysetPaginationVars{Limit: tc.limit})
			if got.Limit != tc.want {
				t.Errorf("cappedForDomainFilter(%q, %v, Limit:%d).Limit = %d, want %d", tc.userId, tc.domains, tc.limit, got.Limit, tc.want)
			}
		})
	}
}
