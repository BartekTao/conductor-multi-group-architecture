package coordinator

// Unit tests for the Coordinator's core decision logic (MVP-4 spec
// section 9): round-robin selection with unhealthy/draining skips,
// search merge sort + paging + partial assembly, metadata dedup and
// drift detection, idempotency digest binding and replay semantics.
// Upstreams are httptest fakes; the store is the real JSON store in
// a temp dir. Behaviour against real Conductor/MariaDB stays covered
// by deploy/mvp*/real-test.sh.

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// fakeGroup is a stand-in Conductor group. health=false makes
// /health answer 503; searchBody/metaBody are returned verbatim.
type fakeGroup struct {
	health     bool
	searchBody string
	metaBody   string
	creates    int
}

func (f *fakeGroup) server(t *testing.T) *httptest.Server {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		if !f.health {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		fmt.Fprint(w, `{"healthy":true}`)
	})
	mux.HandleFunc("/api/workflow/search", func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, f.searchBody)
	})
	mux.HandleFunc("/api/metadata/taskdefs", func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, f.metaBody)
	})
	mux.HandleFunc("/api/metadata/workflow", func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, f.metaBody)
	})
	mux.HandleFunc("/api/workflow/", func(w http.ResponseWriter, r *http.Request) {
		f.creates++
		fmt.Fprintf(w, `"wf-%d"`, f.creates)
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv
}

func newTestCoordinator(t *testing.T, fakes map[string]*fakeGroup, order []string) *Coordinator {
	t.Helper()
	var groups []Group
	for _, name := range order {
		groups = append(groups, Group{Name: name, BaseURL: fakes[name].server(t).URL})
	}
	store, err := OpenJSONStore(filepath.Join(t.TempDir(), "state.json"), time.Hour, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	cfg := Config{Listen: "127.0.0.1:0", Groups: groups, CreateTimeoutMs: 5000}
	c := New(cfg, store)
	c.rr.Store(0) // deterministic starting offset for tests
	return c
}

func TestNextGroupRoundRobin(t *testing.T) {
	fakes := map[string]*fakeGroup{
		"group-a": {health: true}, "group-b": {health: true}, "group-c": {health: true},
	}
	c := newTestCoordinator(t, fakes, []string{"group-a", "group-b", "group-c"})
	want := []string{"group-a", "group-b", "group-c", "group-a", "group-b", "group-c"}
	for i, w := range want {
		g, ok, err := c.nextGroup(context.Background())
		if err != nil || !ok || g.Name != w {
			t.Fatalf("pick %d = %v,%v,%v want %s", i, g.Name, ok, err, w)
		}
	}
}

func TestNextGroupSkipsUnhealthyAndDraining(t *testing.T) {
	fakes := map[string]*fakeGroup{
		"group-a": {health: true}, "group-b": {health: false}, "group-c": {health: true},
	}
	c := newTestCoordinator(t, fakes, []string{"group-a", "group-b", "group-c"})
	if err := c.store.SetGroupState(context.Background(), "group-c", GroupDraining); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 6; i++ {
		g, ok, err := c.nextGroup(context.Background())
		if err != nil || !ok || g.Name != "group-a" {
			t.Fatalf("pick %d = %v,%v,%v want group-a (b unhealthy, c draining)", i, g.Name, ok, err)
		}
	}
	// Disabled is skipped the same way; nothing eligible -> ok=false.
	if err := c.store.SetGroupState(context.Background(), "group-a", GroupDisabled); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := c.nextGroup(context.Background()); err != nil || ok {
		t.Fatalf("all ineligible: ok=%v err=%v want ok=false", ok, err)
	}
}

func searchPage(hits ...string) string {
	return fmt.Sprintf(`{"totalHits":%d,"results":[%s]}`, len(hits), strings.Join(hits, ","))
}

func hit(id string, startMs int64) string {
	return fmt.Sprintf(`{"workflowId":%q,"startTime":%d}`, id, startMs)
}

func TestSearchMergeSortPagePartial(t *testing.T) {
	fakes := map[string]*fakeGroup{
		// Interleaved startTimes across groups; tie at 300 broken by workflowId.
		"group-a": {health: true, searchBody: searchPage(hit("wf-a2", 300), hit("wf-a1", 100))},
		"group-b": {health: true, searchBody: searchPage(hit("wf-b1", 300), hit("wf-b2", 200))},
	}
	c := newTestCoordinator(t, fakes, []string{"group-a", "group-b"})
	h := c.Handler()

	// DESC default: 300(wf-a2),300(wf-b1),200,100; page [1,3) = wf-b1,wf-b2.
	req := httptest.NewRequest("GET", "/api/workflow/search?start=1&size=2", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Fatalf("search status %d body %s", rec.Code, rec.Body)
	}
	var page struct {
		TotalHits int              `json:"totalHits"`
		Results   []map[string]any `json:"results"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &page); err != nil {
		t.Fatal(err)
	}
	if page.TotalHits != 4 || len(page.Results) != 2 ||
		page.Results[0]["workflowId"] != "wf-b1" || page.Results[1]["workflowId"] != "wf-b2" ||
		page.Results[0]["conductorGroup"] != "group-b" {
		t.Fatalf("merged page wrong: %+v", page)
	}
	if rec.Header().Get("X-Partial") != "" {
		t.Fatalf("unexpected partial header: %v", rec.Header())
	}

	// ASC order + start beyond end clamps to empty page.
	req = httptest.NewRequest("GET", "/api/workflow/search?start=10&size=5&sort=startTime:ASC", nil)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 || !strings.Contains(rec.Body.String(), `"results":[]`) {
		t.Fatalf("beyond-end page: %d %s", rec.Code, rec.Body)
	}

	// Deep page and bad sort are rejected without fan-out.
	for _, u := range []string{
		"/api/workflow/search?start=900&size=200",
		"/api/workflow/search?sort=workflowType:DESC",
		"/api/workflow/search?sort=startTime:sideways",
	} {
		rec = httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest("GET", u, nil))
		if rec.Code != 400 {
			t.Fatalf("%s: status %d want 400", u, rec.Code)
		}
	}

	// One group failing -> 200 partial naming it; both -> 502.
	fakes["group-b"].searchBody = "not json"
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/api/workflow/search?size=10", nil))
	if rec.Code != 200 || rec.Header().Get("X-Partial") != "true" ||
		rec.Header().Get("X-Failed-Groups") != "group-b" {
		t.Fatalf("partial search: %d headers %v", rec.Code, rec.Header())
	}
	fakes["group-a"].searchBody = "not json"
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/api/workflow/search?size=10", nil))
	if rec.Code != 502 {
		t.Fatalf("all-failed search: %d want 502", rec.Code)
	}
}

func TestMetadataDedupAndDrift(t *testing.T) {
	// Same taskdef in both groups, only registration timestamps
	// differ: dedup to one entry, no drift.
	fakes := map[string]*fakeGroup{
		"group-a": {health: true, metaBody: `[{"name":"t1","retryCount":1,"createTime":111}]`},
		"group-b": {health: true, metaBody: `[{"name":"t1","retryCount":1,"createTime":222},{"name":"t2","retryCount":0}]`},
	}
	c := newTestCoordinator(t, fakes, []string{"group-a", "group-b"})
	h := c.Handler()
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/api/metadata/taskdefs", nil))
	var items []map[string]any
	if rec.Code != 200 || json.Unmarshal(rec.Body.Bytes(), &items) != nil || len(items) != 2 {
		t.Fatalf("dedup list: %d %s", rec.Code, rec.Body)
	}

	// Content drift on t1 -> 409 naming key and groups.
	fakes["group-b"].metaBody = `[{"name":"t1","retryCount":9}]`
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/api/metadata/taskdefs", nil))
	if rec.Code != 409 || !strings.Contains(rec.Body.String(), `"t1"`) ||
		!strings.Contains(rec.Body.String(), "group-a") {
		t.Fatalf("drift: %d %s", rec.Code, rec.Body)
	}

	// Workflow defs key on name+version: same name, two versions coexist.
	fakes["group-a"].metaBody = `[{"name":"w","version":1,"tasks":[]}]`
	fakes["group-b"].metaBody = `[{"name":"w","version":2,"tasks":[]}]`
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/api/metadata/workflow", nil))
	items = nil
	if rec.Code != 200 || json.Unmarshal(rec.Body.Bytes(), &items) != nil || len(items) != 2 {
		t.Fatalf("workflow versions: %d %s", rec.Code, rec.Body)
	}
}

func TestRequestDigest(t *testing.T) {
	a := requestDigest("wf", []byte(`{"x":1}`))
	if a != requestDigest("wf", []byte(`{"x":1}`)) {
		t.Fatal("digest not stable")
	}
	if a == requestDigest("wf", []byte(`{"x": 1}`)) {
		t.Fatal("whitespace-different body must digest differently (byte-identical contract)")
	}
	if a == requestDigest("other", []byte(`{"x":1}`)) {
		t.Fatal("workflow name must bind into digest")
	}
	if len(a) != 64 {
		t.Fatalf("digest len %d want 64 hex", len(a))
	}
}

func TestIdempotentCreateReplayAndDigestConflict(t *testing.T) {
	fakes := map[string]*fakeGroup{"group-a": {health: true}}
	c := newTestCoordinator(t, fakes, []string{"group-a"})
	h := c.Handler()
	create := func(body, key string) *httptest.ResponseRecorder {
		req := httptest.NewRequest("POST", "/api/workflow/wf", strings.NewReader(body))
		if key != "" {
			req.Header.Set("Idempotency-Key", key)
		}
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}
	r1 := create(`{"x":1}`, "k1")
	if r1.Code != 200 || strings.TrimSpace(r1.Body.String()) != "wf-1" {
		t.Fatalf("first create: %d %s", r1.Code, r1.Body)
	}
	r2 := create(`{"x":1}`, "k1")
	if r2.Code != 200 || strings.TrimSpace(r2.Body.String()) != "wf-1" ||
		r2.Header().Get("X-Idempotent-Replay") != "true" || fakes["group-a"].creates != 1 {
		t.Fatalf("replay: %d %s creates=%d", r2.Code, r2.Body, fakes["group-a"].creates)
	}
	r3 := create(`{"x":2}`, "k1")
	if r3.Code != 409 || fakes["group-a"].creates != 1 {
		t.Fatalf("digest conflict: %d %s creates=%d", r3.Code, r3.Body, fakes["group-a"].creates)
	}
	// Unkeyed creates always go upstream.
	create(`{"x":1}`, "")
	create(`{"x":1}`, "")
	if fakes["group-a"].creates != 3 {
		t.Fatalf("unkeyed creates=%d want 3", fakes["group-a"].creates)
	}
}

func TestParseSortAndSortValue(t *testing.T) {
	if f, d, err := parseSort(""); f != "startTime" || !d || err != nil {
		t.Fatalf("default sort %s %v %v", f, d, err)
	}
	if f, d, err := parseSort("endTime:asc"); f != "endTime" || d || err != nil {
		t.Fatalf("asc sort %s %v %v", f, d, err)
	}
	if _, _, err := parseSort("bogus"); err == nil {
		t.Fatal("bogus sort field accepted")
	}
	// ISO-8601 string times (Conductor search summary shape).
	item := map[string]any{"startTime": "2026-12-11T04:00:00.500Z"}
	if got := sortValue(item, "startTime"); got != float64(time.Date(2026, 12, 11, 4, 0, 0, 500_000_000, time.UTC).UnixMilli()) {
		t.Fatalf("sortValue ISO = %v", got)
	}
	if got := sortValue(map[string]any{}, "startTime"); got != 0 {
		t.Fatalf("sortValue missing = %v want 0", got)
	}
}
