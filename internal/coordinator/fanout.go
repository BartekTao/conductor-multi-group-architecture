package coordinator

// MVP-2 cross-group fan-out/merge: workflow search, metadata lists, and
// unknown-workflowId lookup. Partial failure is reported via headers
// (X-Partial / X-Failed-Groups) so response bodies keep Conductor's
// original schema.

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// maxSearchWindow bounds deep pagination: over-fetch cost per group is
// O(start+size), so the window is capped instead of silently degrading.
const maxSearchWindow = 1000

var searchSortFields = map[string]bool{
	"startTime":  true,
	"endTime":    true,
	"updateTime": true,
}

type groupResult struct {
	group  Group
	status int
	body   []byte
	err    error
}

func (r groupResult) failed() bool { return r.err != nil || r.status >= 300 }

// fanout issues the same request to every non-disabled group in
// parallel, bounded by fanoutTimeoutMs (draining groups included:
// their data still counts). Disabled groups are not queried; they are
// reported via the returned skipped list so callers can mark the
// result partial instead of silently incomplete. pathFor builds the
// per-group path (search rewrites pagination); results come back in
// config order.
func (c *Coordinator) fanout(r *http.Request, method string, pathFor func(Group) string, body []byte) (results []groupResult, skippedDisabled []string) {
	states, err := c.groupStates(r.Context())
	if err != nil {
		// Fail closed: without drain states we cannot tell a disabled
		// group from an active one. Report every group as failed.
		for _, g := range c.cfg.Groups {
			results = append(results, groupResult{group: g, err: err})
		}
		return results, nil
	}
	ctx, cancel := context.WithTimeout(r.Context(), c.fanoutTimeout())
	defer cancel()

	var targets []Group
	for _, g := range c.cfg.Groups {
		if stateOf(states, g.Name) == GroupDisabled {
			skippedDisabled = append(skippedDisabled, g.Name)
			continue
		}
		targets = append(targets, g)
	}
	results = make([]groupResult, len(targets))
	var wg sync.WaitGroup
	for i, g := range targets {
		wg.Add(1)
		go func(i int, g Group) {
			defer wg.Done()
			status, respBody, err := c.forwardCtx(ctx, g, method, pathFor(g), body, r.Header)
			results[i] = groupResult{group: g, status: status, body: respBody, err: err}
		}(i, g)
	}
	wg.Wait()
	return results, skippedDisabled
}

// setPartialHeaders marks a response that only covers some groups.
func setPartialHeaders(w http.ResponseWriter, failed []string) {
	if len(failed) == 0 {
		return
	}
	w.Header().Set("X-Partial", "true")
	w.Header().Set("X-Failed-Groups", strings.Join(failed, ","))
}

func failedGroups(results []groupResult) []string {
	var failed []string
	for _, r := range results {
		if r.failed() {
			failed = append(failed, r.group.Name)
		}
	}
	return failed
}

func writeAllFailed(w http.ResponseWriter, results []groupResult) {
	errors := make([]string, 0, len(results))
	for _, r := range results {
		errors = append(errors, fmt.Sprintf("%s: status=%d err=%v", r.group.Name, r.status, r.err))
	}
	writeJSON(w, http.StatusBadGateway, map[string]any{"errors": errors})
}

// handleSearch merges workflow search across groups. Global pagination
// cannot reuse the client page per group: each group is asked for its
// first start+size hits, then results are merged, globally sorted, and
// sliced to [start, start+size).
func (c *Coordinator) handleSearch(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	start, err := queryInt(q, "start", 0)
	if err != nil || start < 0 {
		http.Error(w, "invalid start", http.StatusBadRequest)
		return
	}
	size, err := queryInt(q, "size", 100)
	if err != nil || size <= 0 {
		http.Error(w, "invalid size", http.StatusBadRequest)
		return
	}
	if start+size > maxSearchWindow {
		http.Error(w, fmt.Sprintf("start+size must be <= %d", maxSearchWindow), http.StatusBadRequest)
		return
	}
	field, descending, err := parseSort(q.Get("sort"))
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	upstream := cloneQuery(q)
	upstream.Set("start", "0")
	upstream.Set("size", strconv.Itoa(start+size))
	upstream.Set("sort", sortParam(field, descending))
	path := "/api/workflow/search?" + upstream.Encode()

	results, skipped := c.fanout(r, http.MethodGet, func(Group) string { return path }, nil)

	var merged []map[string]any
	totalHits := 0
	var failed []string
	for _, res := range results {
		var page struct {
			TotalHits int              `json:"totalHits"`
			Results   []map[string]any `json:"results"`
		}
		if res.failed() || json.Unmarshal(res.body, &page) != nil {
			failed = append(failed, res.group.Name)
			continue
		}
		totalHits += page.TotalHits
		for _, item := range page.Results {
			item["conductorGroup"] = res.group.Name
			merged = append(merged, item)
		}
	}
	if len(results) == 0 || len(failed) == len(results) {
		writeAllFailed(w, results)
		return
	}
	failed = append(failed, skipped...)

	sort.SliceStable(merged, func(i, j int) bool {
		a, b := sortValue(merged[i], field), sortValue(merged[j], field)
		if a != b {
			if descending {
				return a > b
			}
			return a < b
		}
		// Stable global order regardless of per-group hit order.
		return stringValue(merged[i], "workflowId") < stringValue(merged[j], "workflowId")
	})
	if start > len(merged) {
		start = len(merged)
	}
	end := start + size
	if end > len(merged) {
		end = len(merged)
	}
	page := merged[start:end]
	if page == nil {
		page = []map[string]any{}
	}
	setPartialHeaders(w, failed)
	writeJSON(w, http.StatusOK, map[string]any{"totalHits": totalHits, "results": page})
}

// handleMetadataList merges a metadata list (workflow or taskdefs) across
// groups, de-duplicated by name+version (taskdefs: name). The same key
// with different content means metadata has drifted between groups; that
// is reported as 409 instead of silently picking one copy.
func (c *Coordinator) handleMetadataList(w http.ResponseWriter, r *http.Request) {
	workflow := strings.HasSuffix(r.URL.Path, "/workflow")
	path := r.URL.RequestURI()
	results, skipped := c.fanout(r, http.MethodGet, func(Group) string { return path }, nil)

	type entry struct {
		item      map[string]any
		canonical string
		groups    []string
	}
	byKey := map[string]*entry{}
	var keys []string
	var failed []string
	for _, res := range results {
		var items []map[string]any
		if res.failed() || json.Unmarshal(res.body, &items) != nil {
			failed = append(failed, res.group.Name)
			continue
		}
		for _, item := range items {
			key := metadataKey(item, workflow)
			canonical := canonicalMetadata(item)
			if e, ok := byKey[key]; ok {
				e.groups = append(e.groups, res.group.Name)
				if e.canonical != canonical {
					e.canonical = "" // mark drift; groups list keeps evidence
				}
				continue
			}
			byKey[key] = &entry{item: item, canonical: canonical, groups: []string{res.group.Name}}
			keys = append(keys, key)
		}
	}
	if len(results) == 0 || len(failed) == len(results) {
		writeAllFailed(w, results)
		return
	}
	setPartialHeaders(w, append(failed, skipped...))

	sort.Strings(keys)
	var conflicts []map[string]any
	merged := []map[string]any{}
	for _, key := range keys {
		e := byKey[key]
		if e.canonical == "" {
			conflicts = append(conflicts, map[string]any{"key": key, "groups": e.groups})
			continue
		}
		merged = append(merged, e.item)
	}
	if len(conflicts) > 0 {
		writeJSON(w, http.StatusConflict, map[string]any{
			"error":     "metadata drift between groups",
			"conflicts": conflicts,
		})
		return
	}
	writeJSON(w, http.StatusOK, merged)
}

// lookupWorkflow fans an unknown workflowId out to every group. A hit
// backfills the mapping (self-healing) so later queries go sticky. All
// groups answering 404 means the workflow does not exist; a partial
// failure with no hit is 502, never a false 404.
func (c *Coordinator) lookupWorkflow(w http.ResponseWriter, r *http.Request, id string) {
	path := r.URL.RequestURI()
	results, skipped := c.fanout(r, http.MethodGet, func(Group) string { return path }, nil)

	var failed []string
	for _, res := range results {
		if res.status == http.StatusOK && res.err == nil {
			if err := c.store.RecordRoute(r.Context(), id, res.group.Name); err != nil {
				log.Printf("ERROR backfill mapping workflow=%s group=%s: %v", id, res.group.Name, err)
			} else {
				log.Printf("backfill mapping workflow=%s group=%s", id, res.group.Name)
			}
			setPartialHeaders(w, failedGroups(results))
			w.Header().Set("X-Conductor-Group", res.group.Name)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			w.Write(res.body)
			return
		}
		if res.status != http.StatusNotFound {
			failed = append(failed, res.group.Name)
		}
	}
	if len(failed) > 0 {
		writeAllFailed(w, results)
		return
	}
	if len(skipped) > 0 {
		// Not in any queried group, but a disabled group was not
		// searched: the workflow may belong to it (spec D4 -> 410).
		writeJSON(w, http.StatusGone, map[string]any{
			"error": "workflow not found in active groups; disabled group(s) " +
				strings.Join(skipped, ",") + " not searched",
		})
		return
	}
	http.Error(w, "unknown workflowId (not found in any group)", http.StatusNotFound)
}

func metadataKey(item map[string]any, workflow bool) string {
	name := stringValue(item, "name")
	if !workflow {
		return name
	}
	return fmt.Sprintf("%s:%v", name, item["version"])
}

// canonicalMetadata renders a definition for drift comparison, ignoring
// per-group registration timestamps.
func canonicalMetadata(item map[string]any) string {
	clone := make(map[string]any, len(item))
	for k, v := range item {
		if k == "createTime" || k == "updateTime" {
			continue
		}
		clone[k] = v
	}
	data, err := json.Marshal(clone)
	if err != nil {
		return fmt.Sprintf("%v", clone)
	}
	return string(data)
}

func queryInt(q url.Values, name string, fallback int) (int, error) {
	raw := q.Get(name)
	if raw == "" {
		return fallback, nil
	}
	return strconv.Atoi(raw)
}

func parseSort(raw string) (field string, descending bool, err error) {
	if raw == "" {
		return "startTime", true, nil
	}
	field, dir, found := strings.Cut(raw, ":")
	if !searchSortFields[field] {
		return "", false, fmt.Errorf("unsupported sort field %q (allowed: startTime, endTime, updateTime)", field)
	}
	if !found {
		return field, true, nil
	}
	switch strings.ToUpper(dir) {
	case "DESC":
		return field, true, nil
	case "ASC":
		return field, false, nil
	default:
		return "", false, fmt.Errorf("unsupported sort direction %q", dir)
	}
}

func sortParam(field string, descending bool) string {
	if descending {
		return field + ":DESC"
	}
	return field + ":ASC"
}

func cloneQuery(q url.Values) url.Values {
	clone := make(url.Values, len(q))
	for k, vs := range q {
		clone[k] = append([]string(nil), vs...)
	}
	return clone
}

func sortValue(item map[string]any, field string) float64 {
	switch v := item[field].(type) {
	case float64:
		return v
	case string:
		// Conductor search summaries render times as ISO-8601 strings.
		if t, err := time.Parse(time.RFC3339Nano, v); err == nil {
			return float64(t.UnixMilli())
		}
		n, _ := strconv.ParseFloat(v, 64)
		return n
	default:
		return 0
	}
}

func stringValue(item map[string]any, field string) string {
	s, _ := item[field].(string)
	return s
}
