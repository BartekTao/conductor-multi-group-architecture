// Package notify implements the MVP-3 Notify service: it ingests
// Conductor task-status publisher events over HTTP, buffers them in
// Redis Streams, and wakes a bounded number of matching workers over
// a gRPC server stream. Wakeups are hints only; workers keep a
// fallback poll because the publisher can drop events.
package notify

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	notifyv1 "github.com/BartekTao/conductor-multi-group-architecture/internal/notify/notifyv1"
)

type Config struct {
	HTTPListen    string   `json:"httpListen"`    // ingest, e.g. "[::1]:18090"
	GRPCListen    string   `json:"grpcListen"`    // worker stream, e.g. "127.0.0.1:18091"
	RedisAddr     string   `json:"redisAddr"`     // e.g. "127.0.0.1:16379"
	Stream        string   `json:"stream"`        // default "notify:task-scheduled"
	ConsumerGroup string   `json:"consumerGroup"` // default "notify"
	ConsumerName  string   `json:"consumerName"`  // default hostname
	Token         string   `json:"token"`         // path token segment + worker token
	Groups        []string `json:"groups"`        // accepted groupIds
	WakeK         int      `json:"wakeK"`         // workers woken per coalesced event, default 3
	CoalesceMs    int      `json:"coalesceMs"`    // default 150
	HeartbeatSec  int      `json:"heartbeatSec"`  // default 15
	StreamMaxLen  int64    `json:"streamMaxLen"`  // approximate trim, default 100000
}

func (c *Config) Validate() error {
	if c.HTTPListen == "" || c.GRPCListen == "" || c.RedisAddr == "" {
		return fmt.Errorf("httpListen, grpcListen and redisAddr are required")
	}
	if len(c.Groups) == 0 {
		return fmt.Errorf("at least one group is required")
	}
	if c.Stream == "" {
		c.Stream = "notify:task-scheduled"
	}
	if c.ConsumerGroup == "" {
		c.ConsumerGroup = "notify"
	}
	if c.ConsumerName == "" {
		host, _ := os.Hostname()
		c.ConsumerName = host
	}
	if c.WakeK <= 0 {
		c.WakeK = 3
	}
	if c.CoalesceMs <= 0 {
		c.CoalesceMs = 150
	}
	if c.HeartbeatSec <= 0 {
		c.HeartbeatSec = 15
	}
	if c.StreamMaxLen <= 0 {
		c.StreamMaxLen = 100000
	}
	return nil
}

type event struct {
	GroupID       string
	TaskType      string
	Domain        string
	TaskID        string
	RetryCount    int
	ScheduledTime string
}

func (e event) key() string { return e.GroupID + "|" + e.TaskType + "|" + e.Domain }
func (e event) dedupKey() string {
	return fmt.Sprintf("%s|%s|%d|%s", e.GroupID, e.TaskID, e.RetryCount, e.ScheduledTime)
}

type subscriber struct {
	req  *notifyv1.SubscribeRequest
	send chan *notifyv1.Wakeup
}

type Server struct {
	notifyv1.UnimplementedNotifyServer
	cfg   Config
	redis *redis.Client

	mu   sync.Mutex
	subs map[string]*subscriber // worker_id -> subscriber
	rr   map[string]int         // coalesce key -> round-robin cursor
	seen map[string]time.Time   // dedup key -> expiry
}

func New(cfg Config) *Server {
	return &Server{
		cfg:   cfg,
		redis: redis.NewClient(&redis.Options{Addr: cfg.RedisAddr}),
		subs:  map[string]*subscriber{},
		rr:    map[string]int{},
		seen:  map[string]time.Time{},
	}
}

// --- HTTP ingest -------------------------------------------------------

// publisherEvent is the subset of the Conductor task-status publisher
// payload Notify keeps. input/output are deliberately not decoded
// into anything persisted or logged (Java Map stringification, may
// contain sensitive data).
type publisherEvent struct {
	TaskID        string  `json:"taskId"`
	TaskType      string  `json:"taskType"`
	Domain        *string `json:"domain"`
	Status        string  `json:"status"`
	RetryCount    int     `json:"retryCount"`
	ScheduledTime string  `json:"scheduledTime"`
}

func (s *Server) groupOK(g string) bool {
	for _, x := range s.cfg.Groups {
		if x == g {
			return true
		}
	}
	return false
}

// Handler routes: POST /{token}/{group}/task_status and
// POST /{token}/{group}/workflow_status (discarded side effect of
// enabling workflow_publisher). Token segment omitted when unset.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /{a}/{b}/{c}", s.handleIngest)
	mux.HandleFunc("POST /{a}/{b}", s.handleIngest)
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		err := s.redis.Ping(r.Context()).Err()
		w.Header().Set("Content-Type", "application/json")
		if err != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			fmt.Fprintf(w, `{"healthy":false,"redis":%q}`, err.Error())
			return
		}
		s.mu.Lock()
		n := len(s.subs)
		s.mu.Unlock()
		fmt.Fprintf(w, `{"healthy":true,"subscribers":%d}`, n)
	})
	return mux
}

func (s *Server) handleIngest(w http.ResponseWriter, r *http.Request) {
	parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
	if s.cfg.Token != "" {
		if len(parts) != 3 || parts[0] != s.cfg.Token {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		parts = parts[1:]
	}
	if len(parts) != 2 || !s.groupOK(parts[0]) {
		http.Error(w, "unknown group", http.StatusNotFound)
		return
	}
	group, kind := parts[0], parts[1]
	if kind == "workflow_status" {
		w.WriteHeader(http.StatusOK) // discard workflow events
		return
	}
	if kind != "task_status" {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	var pe publisherEvent
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&pe); err != nil {
		http.Error(w, "bad payload", http.StatusBadRequest)
		return
	}
	if pe.Status != "SCHEDULED" {
		w.WriteHeader(http.StatusOK) // only SCHEDULED wakes workers
		return
	}
	domain := ""
	if pe.Domain != nil {
		domain = *pe.Domain
	}
	err := s.redis.XAdd(r.Context(), &redis.XAddArgs{
		Stream: s.cfg.Stream,
		MaxLen: s.cfg.StreamMaxLen,
		Approx: true,
		Values: map[string]any{
			"groupId": group, "taskType": pe.TaskType, "domain": domain,
			"taskId": pe.TaskID, "retryCount": pe.RetryCount,
			"scheduledTime": pe.ScheduledTime,
		},
	}).Err()
	if err != nil {
		// Publisher retries a few times; a 503 gives Redis a chance
		// to come back. If it stays down the event is lost and the
		// worker fallback poll covers it.
		log.Printf("ingest xadd failed group=%s task=%s: %v", group, pe.TaskID, err)
		http.Error(w, "redis unavailable", http.StatusServiceUnavailable)
		return
	}
	w.WriteHeader(http.StatusOK)
}

// --- Redis Streams consumer -------------------------------------------

type pending struct {
	ev      event
	ids     []string
	n       int
	tries   int
	nextTry time.Time
}

// Consume reads the stream via the consumer group, dedups, coalesces
// per (group, taskType, domain) for CoalesceMs, dispatches wakeups,
// then acks. Unacked entries from a previous run (same consumer
// name) are replayed first; stale pending from other consumers is
// reclaimed periodically so a dead Notify replica does not strand
// events.
func (s *Server) Consume(ctx context.Context) {
	for {
		err := s.redis.XGroupCreateMkStream(ctx, s.cfg.Stream, s.cfg.ConsumerGroup, "0").Err()
		if err == nil || strings.Contains(err.Error(), "BUSYGROUP") {
			break
		}
		log.Printf("xgroup create: %v (retrying)", err)
		select {
		case <-ctx.Done():
			return
		case <-time.After(2 * time.Second):
		}
	}

	buffers := map[string]*pending{}
	flush := func() {
		for key, p := range buffers {
			if time.Now().Before(p.nextTry) {
				continue
			}
			// No matching subscriber yet (workers reconnecting after
			// a Notify restart): hold briefly instead of acking the
			// wakeup away. Workers also poll-first on reconnect, so
			// after the retry budget the hint can be dropped safely.
			if s.dispatch(p.ev, p.n) == 0 && p.tries < 15 {
				p.tries++
				p.nextTry = time.Now().Add(time.Second)
				continue
			}
			if err := s.redis.XAck(ctx, s.cfg.Stream, s.cfg.ConsumerGroup, p.ids...).Err(); err != nil {
				log.Printf("xack %s: %v", key, err)
			}
			delete(buffers, key)
		}
	}
	ticker := time.NewTicker(time.Duration(s.cfg.CoalesceMs) * time.Millisecond)
	defer ticker.Stop()
	reclaim := time.NewTicker(30 * time.Second)
	defer reclaim.Stop()

	// Replay own pending (unacked from previous run) before new entries.
	readID := "0"
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			flush()
			continue
		case <-reclaim.C:
			s.reclaimStale(ctx)
			continue
		default:
		}
		streams, err := s.redis.XReadGroup(ctx, &redis.XReadGroupArgs{
			Group: s.cfg.ConsumerGroup, Consumer: s.cfg.ConsumerName,
			Streams: []string{s.cfg.Stream, readID},
			Count:   100, Block: 200 * time.Millisecond,
		}).Result()
		if err == redis.Nil {
			if readID == "0" {
				readID = ">" // pending drained
			}
			continue
		}
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			log.Printf("xreadgroup: %v", err)
			time.Sleep(time.Second)
			continue
		}
		empty := true
		for _, st := range streams {
			for _, msg := range st.Messages {
				empty = false
				ev := parseEvent(msg.Values)
				if s.dedup(ev) {
					// Duplicate from publisher retry: ack and drop.
					s.redis.XAck(ctx, s.cfg.Stream, s.cfg.ConsumerGroup, msg.ID)
					continue
				}
				p := buffers[ev.key()]
				if p == nil {
					p = &pending{ev: ev}
					buffers[ev.key()] = p
				}
				p.ids = append(p.ids, msg.ID)
				p.n++
			}
		}
		if empty && readID == "0" {
			readID = ">"
		}
	}
}

func (s *Server) reclaimStale(ctx context.Context) {
	// Claim entries idle >60s from other (presumed dead) consumers.
	start := "0-0"
	for {
		msgs, next, err := s.redis.XAutoClaim(ctx, &redis.XAutoClaimArgs{
			Stream: s.cfg.Stream, Group: s.cfg.ConsumerGroup,
			Consumer: s.cfg.ConsumerName, MinIdle: 60 * time.Second,
			Start: start, Count: 100,
		}).Result()
		if err != nil || len(msgs) == 0 {
			return
		}
		for _, msg := range msgs {
			ev := parseEvent(msg.Values)
			if !s.dedup(ev) {
				s.dispatch(ev, 1)
			}
			s.redis.XAck(ctx, s.cfg.Stream, s.cfg.ConsumerGroup, msg.ID)
		}
		if next == "0-0" {
			return
		}
		start = next
	}
}

func parseEvent(v map[string]any) event {
	get := func(k string) string {
		if x, ok := v[k].(string); ok {
			return x
		}
		return ""
	}
	rc, _ := strconv.Atoi(get("retryCount"))
	return event{
		GroupID: get("groupId"), TaskType: get("taskType"),
		Domain: get("domain"), TaskID: get("taskId"),
		RetryCount: rc, ScheduledTime: get("scheduledTime"),
	}
}

// dedup reports whether this event was already seen within the TTL.
func (s *Server) dedup(ev event) bool {
	now := time.Now()
	s.mu.Lock()
	defer s.mu.Unlock()
	for k, exp := range s.seen {
		if now.After(exp) {
			delete(s.seen, k)
		}
	}
	if _, ok := s.seen[ev.dedupKey()]; ok {
		return true
	}
	s.seen[ev.dedupKey()] = now.Add(5 * time.Minute)
	return false
}

// --- Worker registry / dispatch ---------------------------------------

func matches(req *notifyv1.SubscribeRequest, ev event) bool {
	if req.GroupId != ev.GroupID || req.Domain != ev.Domain {
		return false
	}
	for _, t := range req.TaskTypes {
		if t == ev.TaskType {
			return true
		}
	}
	return false
}

// dispatch wakes at most WakeK matching subscribers, round-robin so
// the same workers are not always woken first. Returns matched count.
func (s *Server) dispatch(ev event, count int) int {
	s.mu.Lock()
	var matched []*subscriber
	for _, sub := range s.subs {
		if matches(sub.req, ev) {
			matched = append(matched, sub)
		}
	}
	start := 0
	if len(matched) > 0 {
		start = s.rr[ev.key()] % len(matched)
		s.rr[ev.key()] = start + s.cfg.WakeK
	}
	s.mu.Unlock()

	if len(matched) == 0 {
		log.Printf("wake group=%s task=%s domain=%q events=%d matched=0", ev.GroupID, ev.TaskType, ev.Domain, count)
		return 0
	}
	eventMs := time.Now().UnixMilli()
	if t, err := time.Parse(time.RFC3339Nano, ev.ScheduledTime); err == nil {
		eventMs = t.UnixMilli()
	}
	woken := 0
	for i := 0; i < len(matched) && woken < s.cfg.WakeK; i++ {
		sub := matched[(start+i)%len(matched)]
		select {
		case sub.send <- &notifyv1.Wakeup{
			Kind: notifyv1.Wakeup_WAKEUP, GroupId: ev.GroupID,
			TaskType: ev.TaskType, Domain: ev.Domain,
			EventTimeMs: eventMs, CoalescedCount: int32(count),
		}:
			woken++
		default: // slow subscriber: skip rather than block dispatch
		}
	}
	log.Printf("wake group=%s task=%s domain=%q events=%d matched=%d woken=%d",
		ev.GroupID, ev.TaskType, ev.Domain, count, len(matched), woken)
	return len(matched)
}

func (s *Server) Subscribe(req *notifyv1.SubscribeRequest, stream notifyv1.Notify_SubscribeServer) error {
	if s.cfg.Token != "" && req.Token != s.cfg.Token {
		return status.Error(codes.Unauthenticated, "bad token")
	}
	if req.WorkerId == "" || !s.groupOK(req.GroupId) || len(req.TaskTypes) == 0 {
		return status.Error(codes.InvalidArgument, "worker_id, known group_id and task_types required")
	}
	sub := &subscriber{req: req, send: make(chan *notifyv1.Wakeup, 16)}
	s.mu.Lock()
	s.subs[req.WorkerId] = sub
	s.mu.Unlock()
	log.Printf("subscribe worker=%s group=%s tasks=%v domain=%q", req.WorkerId, req.GroupId, req.TaskTypes, req.Domain)
	defer func() {
		s.mu.Lock()
		if s.subs[req.WorkerId] == sub {
			delete(s.subs, req.WorkerId)
		}
		s.mu.Unlock()
		log.Printf("unsubscribe worker=%s", req.WorkerId)
	}()

	heartbeat := time.NewTicker(time.Duration(s.cfg.HeartbeatSec) * time.Second)
	defer heartbeat.Stop()
	for {
		select {
		case <-stream.Context().Done():
			return stream.Context().Err()
		case <-heartbeat.C:
			if err := stream.Send(&notifyv1.Wakeup{Kind: notifyv1.Wakeup_HEARTBEAT}); err != nil {
				return err
			}
		case w := <-sub.send:
			if err := stream.Send(w); err != nil {
				return err
			}
		}
	}
}

// Run starts ingest HTTP, gRPC and the stream consumer until ctx ends.
func (s *Server) Run(ctx context.Context) error {
	grpcLis, err := net.Listen("tcp", s.cfg.GRPCListen)
	if err != nil {
		return err
	}
	grpcSrv := grpc.NewServer()
	notifyv1.RegisterNotifyServer(grpcSrv, s)
	go func() {
		<-ctx.Done()
		grpcSrv.GracefulStop()
	}()
	go func() {
		log.Printf("notify grpc listening on %s", s.cfg.GRPCListen)
		if err := grpcSrv.Serve(grpcLis); err != nil {
			log.Printf("grpc serve: %v", err)
		}
	}()

	httpSrv := &http.Server{Addr: s.cfg.HTTPListen, Handler: s.Handler()}
	go func() {
		<-ctx.Done()
		httpSrv.Close()
	}()
	go s.Consume(ctx)
	log.Printf("notify ingest listening on %s groups=%v wakeK=%d coalesceMs=%d",
		s.cfg.HTTPListen, s.cfg.Groups, s.cfg.WakeK, s.cfg.CoalesceMs)
	if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		return err
	}
	return nil
}
