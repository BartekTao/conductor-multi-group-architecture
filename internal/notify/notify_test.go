package notify

// Unit tests for Notify's core decision logic (MVP-4 spec section
// 9): dedup key + TTL, coalesce buffering/retry, K selection with
// round-robin rotation, subscriber matching (incl. empty-domain
// semantics), and ingest field filtering (input/output never
// persisted). Redis/Conductor behaviour stays in the real tests.

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	notifyv1 "github.com/BartekTao/conductor-multi-group-architecture/internal/notify/notifyv1"
)

func testServer(wakeK int) *Server {
	cfg := Config{
		HTTPListen: "127.0.0.1:0", GRPCListen: "127.0.0.1:0",
		RedisAddr: "127.0.0.1:1", // unreachable on purpose; ingest tests avoid XAdd paths
		Groups:    []string{"group-a", "group-b"},
		WakeK:     wakeK, Token: "tok",
	}
	if err := cfg.Validate(); err != nil {
		panic(err)
	}
	return New(cfg)
}

func addSub(s *Server, id, group, domain string, types ...string) chan *notifyv1.Wakeup {
	ch := make(chan *notifyv1.Wakeup, 16)
	s.subs[id] = &subscriber{
		req:  &notifyv1.SubscribeRequest{WorkerId: id, GroupId: group, Domain: domain, TaskTypes: types},
		send: ch,
	}
	return ch
}

func TestDedupKeyAndTTL(t *testing.T) {
	s := testServer(3)
	ev := event{GroupID: "group-a", TaskType: "t", TaskID: "id1", RetryCount: 0, ScheduledTime: "2026-12-11T04:00:00Z"}
	if s.dedup(ev) {
		t.Fatal("first sighting reported as duplicate")
	}
	if !s.dedup(ev) {
		t.Fatal("second sighting not deduplicated")
	}
	// Retry attempt (retryCount/scheduledTime change) is a new event.
	ev2 := ev
	ev2.RetryCount, ev2.ScheduledTime = 1, "2026-12-11T04:00:05Z"
	if s.dedup(ev2) {
		t.Fatal("retry event wrongly deduplicated")
	}
	// Same taskId in another group is a different event.
	ev3 := ev
	ev3.GroupID = "group-b"
	if s.dedup(ev3) {
		t.Fatal("cross-group event wrongly deduplicated")
	}
	// Expired entry is forgotten (TTL sweep on next dedup call).
	s.mu.Lock()
	s.seen[ev.dedupKey()] = time.Now().Add(-time.Second)
	s.mu.Unlock()
	if s.dedup(ev) {
		t.Fatal("expired dedup entry still suppresses")
	}
}

func TestMatchesDomainSemantics(t *testing.T) {
	ev := event{GroupID: "group-a", TaskType: "t", Domain: ""}
	cases := []struct {
		req  *notifyv1.SubscribeRequest
		want bool
	}{
		{&notifyv1.SubscribeRequest{GroupId: "group-a", Domain: "", TaskTypes: []string{"t"}}, true},
		// Empty-domain subscriber must NOT match domained tasks, and vice versa.
		{&notifyv1.SubscribeRequest{GroupId: "group-a", Domain: "d1", TaskTypes: []string{"t"}}, false},
		{&notifyv1.SubscribeRequest{GroupId: "group-b", Domain: "", TaskTypes: []string{"t"}}, false},
		{&notifyv1.SubscribeRequest{GroupId: "group-a", Domain: "", TaskTypes: []string{"other"}}, false},
		{&notifyv1.SubscribeRequest{GroupId: "group-a", Domain: "", TaskTypes: []string{"x", "t"}}, true},
	}
	for i, tc := range cases {
		if got := matches(tc.req, ev); got != tc.want {
			t.Fatalf("case %d matches=%v want %v", i, got, tc.want)
		}
	}
	ev.Domain = "d1"
	if matches(&notifyv1.SubscribeRequest{GroupId: "group-a", Domain: "", TaskTypes: []string{"t"}}, ev) {
		t.Fatal("domain-less subscriber matched domained task")
	}
}

func TestDispatchKWakeAndRotation(t *testing.T) {
	s := testServer(3)
	var chans []chan *notifyv1.Wakeup
	for i := 0; i < 7; i++ {
		chans = append(chans, addSub(s, fmt.Sprintf("w%d", i), "group-a", "", "t"))
	}
	addSub(s, "other-group", "group-b", "", "t")
	ev := event{GroupID: "group-a", TaskType: "t", ScheduledTime: "2026-12-11T04:00:00Z"}

	wokenPerRound := []map[int]bool{}
	for round := 0; round < 3; round++ {
		if matched := s.dispatch(ev, 5); matched != 7 {
			t.Fatalf("round %d matched=%d want 7", round, matched)
		}
		woken := map[int]bool{}
		for i, ch := range chans {
			select {
			case wk := <-ch:
				woken[i] = true
				if wk.CoalescedCount != 5 || wk.GroupId != "group-a" {
					t.Fatalf("wakeup payload wrong: %+v", wk)
				}
			default:
			}
		}
		if len(woken) != 3 {
			t.Fatalf("round %d woken=%d want K=3", round, len(woken))
		}
		wokenPerRound = append(wokenPerRound, woken)
	}
	// Rotation: consecutive rounds must not wake the identical set.
	same := len(wokenPerRound[0]) == len(wokenPerRound[1])
	if same {
		for i := range wokenPerRound[0] {
			if !wokenPerRound[1][i] {
				same = false
			}
		}
	}
	if same {
		t.Fatal("K selection did not rotate between dispatches")
	}
	// No matching subscriber -> matched 0 (coalescer holds the hint).
	if got := s.dispatch(event{GroupID: "group-a", TaskType: "nope"}, 1); got != 0 {
		t.Fatalf("unmatched dispatch=%d want 0", got)
	}
}

func TestCoalescerBufferAndRetry(t *testing.T) {
	c := newCoalescer()
	evA := event{GroupID: "group-a", TaskType: "t"}
	evB := event{GroupID: "group-a", TaskType: "u"}
	c.add(evA, "1-0")
	c.add(evA, "2-0")
	c.add(evA, "3-0")
	c.add(evB, "4-0")

	var calls []string
	dispatch := func(ev event, n int) int {
		calls = append(calls, fmt.Sprintf("%s:%d", ev.TaskType, n))
		if ev.TaskType == "u" {
			return 0 // no subscriber yet
		}
		return 2
	}
	now := time.Now()
	ack := c.flush(now, dispatch)
	if len(ack) != 3 {
		t.Fatalf("ack=%v want 3 ids of coalesced t burst", ack)
	}
	// u held for retry: not acked, not redispatched before nextTry.
	if len(c.buffers) != 1 {
		t.Fatalf("buffers=%d want 1 held", len(c.buffers))
	}
	calls = nil
	if ack := c.flush(now.Add(500*time.Millisecond), dispatch); len(ack) != 0 || len(calls) != 0 {
		t.Fatalf("early retry flush ack=%v calls=%v", ack, calls)
	}
	// Retry budget: 15 holds then ack+drop even with no subscriber.
	ack = nil
	for i := 0; i < 20; i++ {
		ack = append(ack, c.flush(now.Add(time.Duration(i+2)*time.Second), dispatch)...)
	}
	if len(c.buffers) != 0 || len(ack) != 1 || ack[0] != "4-0" {
		t.Fatalf("after retry budget buffers=%d ack=%v", len(c.buffers), ack)
	}
}

func TestIngestFiltering(t *testing.T) {
	s := testServer(3)
	h := s.Handler()
	post := func(path, body string) int {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest("POST", path, strings.NewReader(body)))
		return rec.Code
	}
	// Workflow events (publisher side effect) are discarded with 200.
	if code := post("/tok/group-a/workflow_status", `{"status":"COMPLETED"}`); code != 200 {
		t.Fatalf("workflow_status code=%d want 200", code)
	}
	// Non-SCHEDULED task events are discarded before touching Redis.
	if code := post("/tok/group-a/task_status", `{"taskId":"1","status":"COMPLETED"}`); code != 200 {
		t.Fatalf("non-SCHEDULED code=%d want 200", code)
	}
	// Wrong token / unknown group -> 404.
	if code := post("/wrong/group-a/task_status", `{"status":"SCHEDULED"}`); code != 404 {
		t.Fatalf("wrong token code=%d want 404", code)
	}
	if code := post("/tok/group-z/task_status", `{"status":"SCHEDULED"}`); code != 404 {
		t.Fatalf("unknown group code=%d want 404", code)
	}
	// SCHEDULED reaches Redis; unreachable Redis -> 503 (publisher retries).
	if code := post("/tok/group-a/task_status",
		`{"taskId":"1","taskType":"t","status":"SCHEDULED","input":"{secret=1}","output":"{x=2}"}`); code != http.StatusServiceUnavailable {
		t.Fatalf("SCHEDULED with dead redis code=%d want 503", code)
	}
	// Field filtering: input/output are not decoded into anything
	// persisted; streamValues carries exactly the six kept fields.
	var pe publisherEvent
	raw := `{"taskId":"1","taskType":"t","domain":null,"status":"SCHEDULED","retryCount":2,` +
		`"scheduledTime":"2026-12-11T04:00:00Z","input":"{secret=1}","output":"{x=2}"}`
	if err := json.Unmarshal([]byte(raw), &pe); err != nil {
		t.Fatal(err)
	}
	vals := streamValues(event{GroupID: "group-a", TaskType: pe.TaskType, TaskID: pe.TaskID,
		RetryCount: pe.RetryCount, ScheduledTime: pe.ScheduledTime})
	if len(vals) != 6 {
		t.Fatalf("streamValues has %d fields want 6: %v", len(vals), vals)
	}
	for k := range vals {
		if k == "input" || k == "output" {
			t.Fatalf("streamValues leaks %s", k)
		}
	}
}

func TestParseEvent(t *testing.T) {
	ev := parseEvent(map[string]any{
		"groupId": "group-a", "taskType": "t", "domain": "d",
		"taskId": "id", "retryCount": "3", "scheduledTime": "ts",
	})
	if ev.GroupID != "group-a" || ev.RetryCount != 3 || ev.Domain != "d" {
		t.Fatalf("parseEvent wrong: %+v", ev)
	}
	if ev.key() != "group-a|t|d" {
		t.Fatalf("key=%s", ev.key())
	}
}
