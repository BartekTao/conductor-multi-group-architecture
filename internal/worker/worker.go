// Package worker is the example MVP-3 worker: it subscribes to
// Notify over a gRPC stream and only polls its Conductor group when
// woken, plus a low-frequency fallback poll. Wakeups are hints, so
// every wake drains the queue (poll until empty) and an empty poll
// right after a wake is retried briefly (retry tasks are announced
// before they become pollable).
package worker

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"math/rand"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"

	notifyv1 "github.com/BartekTao/conductor-multi-group-architecture/internal/notify/notifyv1"
)

// GroupConfig is one Conductor group a worker polls/subscribes to.
type GroupConfig struct {
	GroupID      string `json:"groupId"`
	ConductorURL string `json:"conductorURL"`
}

type Config struct {
	WorkerID     string `json:"workerId"`
	GroupID      string `json:"groupId"`
	ConductorURL string `json:"conductorURL"` // own group only, e.g. http://127.0.0.1:8081
	// Groups, when set, overrides GroupID/ConductorURL: the worker
	// subscribes to wakeups for every listed group and polls each
	// group (test/composite deployments where workflows round-robin
	// across groups but one worker pool serves all of them).
	Groups     []GroupConfig `json:"groups"`
	NotifyAddr string        `json:"notifyAddr"` // gRPC, e.g. 127.0.0.1:18091
	// NotifyAddrs lists Notify replicas in preference order; on
	// reconnect the worker rotates to the next address, so losing
	// one replica fails over to another. Overrides NotifyAddr.
	NotifyAddrs []string `json:"notifyAddrs"`
	Token       string   `json:"token"`
	// TLSCAFile: CA bundle verifying the Notify server certificate.
	// Empty means plaintext gRPC (local dev only). TLSServerName
	// overrides the verified name (default: host part of the dial
	// address).
	TLSCAFile     string   `json:"tlsCAFile"`
	TLSServerName string   `json:"tlsServerName"`
	TaskTypes     []string `json:"taskTypes"`
	Domain        string   `json:"domain"`
	// FallbackPollSec is the safety-net poll interval (30-60 in
	// production; tests shorten it). Jitter of +/-25% is added.
	FallbackPollSec int `json:"fallbackPollSec"`
}

func (c *Config) Validate() error {
	if len(c.NotifyAddrs) == 0 && c.NotifyAddr != "" {
		c.NotifyAddrs = []string{c.NotifyAddr}
	}
	if len(c.Groups) == 0 && c.GroupID != "" && c.ConductorURL != "" {
		c.Groups = []GroupConfig{{GroupID: c.GroupID, ConductorURL: c.ConductorURL}}
	}
	if c.WorkerID == "" || len(c.Groups) == 0 ||
		len(c.NotifyAddrs) == 0 || len(c.TaskTypes) == 0 {
		return fmt.Errorf("workerId, group(s), notifyAddr(s) and taskTypes are required")
	}
	for i := range c.Groups {
		if c.Groups[i].GroupID == "" || c.Groups[i].ConductorURL == "" {
			return fmt.Errorf("groups[%d]: groupId and conductorURL are required", i)
		}
		c.Groups[i].ConductorURL = strings.TrimRight(c.Groups[i].ConductorURL, "/")
	}
	c.ConductorURL = strings.TrimRight(c.ConductorURL, "/")
	if c.FallbackPollSec <= 0 {
		c.FallbackPollSec = 45
	}
	return nil
}

type Worker struct {
	cfg    Config
	client *http.Client
	polls  int
	wakes  int
}

func New(cfg Config) *Worker {
	return &Worker{cfg: cfg, client: &http.Client{Timeout: 10 * time.Second}}
}

type task struct {
	TaskID             string         `json:"taskId"`
	WorkflowInstanceID string         `json:"workflowInstanceId"`
	TaskDefName        string         `json:"taskDefName"`
	RetryCount         int            `json:"retryCount"`
	InputData          map[string]any `json:"inputData"`
}

// pollOnce polls each task type once; returns tasks executed.
func (w *Worker) pollOnce(ctx context.Context, reason string) int {
	done := 0
	for _, g := range w.cfg.Groups {
		for _, tt := range w.cfg.TaskTypes {
			for {
				t, err := w.poll(ctx, g, tt)
				if err != nil {
					log.Printf("worker=%s group=%s poll %s error: %v", w.cfg.WorkerID, g.GroupID, tt, err)
					break
				}
				if t == nil {
					break
				}
				w.execute(ctx, g, t)
				done++
			}
		}
	}
	log.Printf("worker=%s poll reason=%s executed=%d polls_total=%d wakes_total=%d",
		w.cfg.WorkerID, reason, done, w.polls, w.wakes)
	return done
}

func (w *Worker) poll(ctx context.Context, g GroupConfig, taskType string) (*task, error) {
	q := url.Values{"workerid": {w.cfg.WorkerID}}
	if w.cfg.Domain != "" {
		q.Set("domain", w.cfg.Domain)
	}
	u := fmt.Sprintf("%s/api/tasks/poll/%s?%s", g.ConductorURL, taskType, q.Encode())
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, err
	}
	w.polls++
	resp, err := w.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK || len(bytes.TrimSpace(body)) == 0 {
		return nil, nil
	}
	var t task
	if err := json.Unmarshal(body, &t); err != nil {
		return nil, err
	}
	return &t, nil
}

// execute is the example handler. Input conventions for tests:
// {"failFirst":true} fails the first attempt (retry wakeup),
// {"sleepMs":N} sleeps before completing (fork timing / kill
// mid-task; "sleepFirstAttemptOnly":true limits it to retryCount 0),
// {"value":"x"} completes with result "x><taskDefName>" so chained
// workflows can verify data flow. Otherwise echo completion.
func (w *Worker) execute(ctx context.Context, g GroupConfig, t *task) {
	log.Printf("worker=%s executing group=%s type=%s task=%s workflow=%s retryCount=%d",
		w.cfg.WorkerID, g.GroupID, t.TaskDefName, t.TaskID, t.WorkflowInstanceID, t.RetryCount)
	if ms, _ := t.InputData["sleepMs"].(float64); ms > 0 {
		firstOnly, _ := t.InputData["sleepFirstAttemptOnly"].(bool)
		if !firstOnly || t.RetryCount == 0 {
			if ms > 60000 {
				ms = 60000
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Duration(ms) * time.Millisecond):
			}
		}
	}
	status := "COMPLETED"
	output := map[string]any{"result": "done-by-" + w.cfg.WorkerID, "worker": w.cfg.WorkerID}
	if v, _ := t.InputData["value"].(string); v != "" {
		output["result"] = v + ">" + t.TaskDefName
	}
	if fail, _ := t.InputData["failFirst"].(bool); fail && t.RetryCount == 0 {
		status = "FAILED"
		output = map[string]any{"error": "failFirst"}
	}
	body, _ := json.Marshal(map[string]any{
		"workflowInstanceId": t.WorkflowInstanceID,
		"taskId":             t.TaskID,
		"status":             status,
		"outputData":         output,
	})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost,
		g.ConductorURL+"/api/tasks", bytes.NewReader(body))
	if err != nil {
		log.Printf("worker=%s update build: %v", w.cfg.WorkerID, err)
		return
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := w.client.Do(req)
	if err != nil {
		log.Printf("worker=%s update task=%s: %v", w.cfg.WorkerID, t.TaskID, err)
		return
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	log.Printf("worker=%s executed group=%s type=%s task=%s workflow=%s status=%s retryCount=%d http=%d",
		w.cfg.WorkerID, g.GroupID, t.TaskDefName, t.TaskID, t.WorkflowInstanceID, status, t.RetryCount, resp.StatusCode)
}

// wakeRepollBackoff is the short re-poll sequence after an empty
// wake poll (retry tasks are announced before they are pollable).
var wakeRepollBackoff = []time.Duration{500 * time.Millisecond, time.Second, 2 * time.Second, 5 * time.Second}

// nextReconnectBackoff doubles the Notify reconnect delay, capped.
func nextReconnectBackoff(d time.Duration) time.Duration {
	if d < 30*time.Second {
		return d * 2
	}
	return d
}

// onWake drains the queue; if nothing was pollable yet (retry
// announced early), re-poll with 0.5s/1s/2s/5s backoff, then sleep.
func (w *Worker) onWake(ctx context.Context) {
	if w.pollOnce(ctx, "wake") > 0 {
		return
	}
	for _, d := range wakeRepollBackoff {
		select {
		case <-ctx.Done():
			return
		case <-time.After(d):
		}
		if w.pollOnce(ctx, "wake-repoll") > 0 {
			return
		}
	}
}

// Run subscribes to Notify with reconnect/backoff. After every
// (re)connect it polls once before waiting, so events missed while
// disconnected are covered. The fallback ticker runs regardless of
// stream state.
func (w *Worker) Run(ctx context.Context) error {
	// true = real wakeup (drain + short re-poll), false = poll-first
	// after (re)connect (single poll, no re-poll chain).
	wakeCh := make(chan bool, 1)
	for _, g := range w.cfg.Groups {
		go w.subscribeLoop(ctx, g.GroupID, wakeCh)
	}

	fallback := time.NewTimer(w.fallbackDelay())
	defer fallback.Stop()
	// Initial poll: cover tasks scheduled before we started.
	w.pollOnce(ctx, "startup")
	for {
		select {
		case <-ctx.Done():
			return nil
		case wake := <-wakeCh:
			if wake {
				w.wakes++
				w.onWake(ctx)
			} else {
				w.pollOnce(ctx, "reconnect")
			}
		case <-fallback.C:
			w.pollOnce(ctx, "fallback")
			fallback.Reset(w.fallbackDelay())
		}
	}
}

func (w *Worker) fallbackDelay() time.Duration {
	base := time.Duration(w.cfg.FallbackPollSec) * time.Second
	jitter := time.Duration(rand.Int63n(int64(base) / 2)) // +/-25%
	return base - base/4 + jitter
}

func (w *Worker) subscribeLoop(ctx context.Context, groupID string, wakeCh chan<- bool) {
	backoff := time.Second
	attempt := 0
	for ctx.Err() == nil {
		// Rotate replicas per attempt: first try is the preferred
		// address, reconnects fail over to the next replica.
		addr := w.cfg.NotifyAddrs[attempt%len(w.cfg.NotifyAddrs)]
		attempt++
		established, err := w.subscribeOnce(ctx, addr, groupID, wakeCh)
		if established {
			backoff = time.Second // healthy stream: reset backoff
		}
		if ctx.Err() != nil {
			return
		}
		log.Printf("worker=%s notify stream ended: %v (reconnect in %s)", w.cfg.WorkerID, err, backoff)
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		backoff = nextReconnectBackoff(backoff)
	}
}

func (w *Worker) transportCredentials() (credentials.TransportCredentials, error) {
	if w.cfg.TLSCAFile == "" {
		return insecure.NewCredentials(), nil
	}
	pem, err := os.ReadFile(w.cfg.TLSCAFile)
	if err != nil {
		return nil, err
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pem) {
		return nil, fmt.Errorf("tlsCAFile %s: no certificates parsed", w.cfg.TLSCAFile)
	}
	return credentials.NewTLS(&tls.Config{
		RootCAs:    pool,
		ServerName: w.cfg.TLSServerName, // empty: derived from dial address
		MinVersion: tls.VersionTLS12,
	}), nil
}

func (w *Worker) subscribeOnce(ctx context.Context, addr, groupID string, wakeCh chan<- bool) (bool, error) {
	creds, err := w.transportCredentials()
	if err != nil {
		return false, err
	}
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(creds))
	if err != nil {
		return false, err
	}
	defer conn.Close()
	stream, err := notifyv1.NewNotifyClient(conn).Subscribe(ctx, &notifyv1.SubscribeRequest{
		WorkerId: w.cfg.WorkerID, GroupId: groupID,
		TaskTypes: w.cfg.TaskTypes, Domain: w.cfg.Domain, Token: w.cfg.Token,
	})
	if err != nil {
		return false, err
	}
	// The server sends an immediate heartbeat once the subscription
	// is accepted; only then is the stream established (a bad token
	// surfaces as an error on the first Recv instead).
	first := true
	for {
		msg, err := stream.Recv()
		if err != nil {
			return !first, err
		}
		if first {
			first = false
			log.Printf("worker=%s subscribed notify=%s group=%s tasks=%v domain=%q",
				w.cfg.WorkerID, addr, groupID, w.cfg.TaskTypes, w.cfg.Domain)
			// Poll-first on (re)connect: cover anything missed while away.
			select {
			case wakeCh <- false:
			default:
			}
		}
		if msg.Kind == notifyv1.Wakeup_WAKEUP {
			log.Printf("worker=%s wakeup group=%s task=%s domain=%q coalesced=%d event_age_ms=%d",
				w.cfg.WorkerID, msg.GroupId, msg.TaskType, msg.Domain,
				msg.CoalescedCount, time.Now().UnixMilli()-msg.EventTimeMs)
			select {
			case wakeCh <- true:
			default: // already waking; drain covers it
			}
		}
	}
}
