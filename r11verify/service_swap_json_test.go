package r11verify

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"numaweft/internal/testkit"
	"numaweft/ledger"
	"numaweft/placement"
	"numaweft/service"
	"numaweft/swap"
	"numaweft/topology"
	"numaweft/verify"
)

const swapTopologyJSON = `{
  "version": 2, "epoch": 1,
  "nodes": [
    {"id": 0, "cpus": [0], "tier": "dram", "online": true, "base_capacity": 8192, "huge_capacity": 8388608, "base_page_size": 4096, "huge_page_size": 2097152},
    {"id": 1, "cpus": [1], "tier": "dram", "online": true, "base_capacity": 8192, "huge_capacity": 8388608, "base_page_size": 4096, "huge_page_size": 2097152}
  ],
  "distances": [
    {"from":0,"to":0,"value":10},{"from":0,"to":1,"value":20},
    {"from":1,"to":0,"value":21},{"from":1,"to":1,"value":10}
  ]
}`

func handleLine(t *testing.T, r *service.Router, line string) service.Response {
	t.Helper()
	var q service.Request
	if err := json.Unmarshal([]byte(line), &q); err != nil {
		t.Fatalf("decode request %q: %v", line, err)
	}
	return r.Handle(q)
}

func decodeResult[T any](t *testing.T, resp service.Response) T {
	t.Helper()
	var out T
	raw, err := json.Marshal(resp.Result)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatalf("decode result %s: %v", string(raw), err)
	}
	return out
}

func TestSwapJSONProtocolFailureRetryCheckpointReopen(t *testing.T) {
	r := service.NewRouter()
	if resp := handleLine(t, r, `{"id":"1","op":"load_topology","topology":`+swapTopologyJSON+`}`); !resp.OK {
		t.Fatalf("load_topology: %s", resp.Error)
	}
	lines := []string{
		`{"id":"2","op":"register_process","process":{"id":"alpha","cpus":[1],"allowed_nodes":[0,1]}}`,
		`{"id":"3","op":"register_process","process":{"id":"beta","cpus":[0],"allowed_nodes":[0,1]}}`,
		`{"id":"4","op":"allocate","allocation":{"request_id":"alpha-alloc","process_id":"alpha","mapping_id":"alpha-heap","kind":"base","bytes":8192,"preferred_nodes":[0]}}`,
		`{"id":"5","op":"allocate","allocation":{"request_id":"beta-alloc","process_id":"beta","mapping_id":"beta-heap","kind":"base","bytes":8192,"preferred_nodes":[1]}}`,
		`{"id":"6","op":"inject_move_failure","failure_ordinal":2,"failure_message":"wire failure"}`,
	}
	for _, line := range lines {
		if resp := handleLine(t, r, line); !resp.OK {
			t.Fatalf("setup line failed: %s\nline=%s", resp.Error, line)
		}
	}

	swapLine := `{"id":"7","op":"swap_pages","swap":{"swap_id":"json-swap","page_a":{"process_id":"alpha","mapping_id":"alpha-heap","index":0,"generation":1},"page_b":{"process_id":"beta","mapping_id":"beta-heap","index":0,"generation":1}}}`
	first := handleLine(t, r, swapLine)
	if !first.OK {
		t.Fatalf("first swap call: %s", first.Error)
	}
	partial := decodeResult[swap.Receipt](t, first)
	if partial.Committed || partial.Retriable != 1 || partial.State != ledger.SwapStaging {
		t.Fatalf("partial receipt=%+v", partial)
	}

	// Retry with the identical JSON request: resumes and commits.
	second := handleLine(t, r, swapLine)
	if !second.OK {
		t.Fatalf("retry swap: %s", second.Error)
	}
	done := decodeResult[swap.Receipt](t, second)
	if !done.Committed || done.State != ledger.SwapCommitted {
		t.Fatalf("retry receipt=%+v", done)
	}

	for _, pid := range []string{"alpha", "beta"} {
		resp := handleLine(t, r, `{"id":"v","op":"verify","process_id":"`+pid+`"}`)
		if !resp.OK {
			t.Fatalf("verify %s: %s", pid, resp.Error)
		}
		report := decodeResult[verify.Report](t, resp)
		if !report.Healthy {
			t.Fatalf("verify %s unhealthy: %+v", pid, report.Issues)
		}
	}

	cp := filepath.Join(t.TempDir(), "swap.json")
	cpLine := `{"id":"8","op":"checkpoint","path":"` + cp + `"}`
	if resp := handleLine(t, r, cpLine); !resp.OK {
		t.Fatalf("checkpoint: %s", resp.Error)
	}
	reopen := handleLine(t, r, `{"id":"9","op":"reopen","path":"`+cp+`"}`)
	if !reopen.OK {
		t.Fatalf("reopen: %s", reopen.Error)
	}
	// After reopen the same swap id must be recognized as complete and must
	// not execute the exchange (or its inverse) again.
	replayed := handleLine(t, r, swapLine)
	if !replayed.OK {
		t.Fatalf("post-reopen swap: %s", replayed.Error)
	}
	rec := decodeResult[swap.Receipt](t, replayed)
	if !rec.Committed || !rec.Replayed {
		t.Fatalf("post-reopen receipt=%+v", rec)
	}
	status := handleLine(t, r, `{"id":"10","op":"swap_status","swap_id":"json-swap"}`)
	if !status.OK {
		t.Fatalf("swap_status: %s", status.Error)
	}
	sw := decodeResult[ledger.PageSwap](t, status)
	if sw.State != ledger.SwapCommitted {
		t.Fatalf("swap status=%s", sw.State)
	}
	inspected := handleLine(t, r, `{"id":"11","op":"inspect","process_id":"alpha"}`)
	if !inspected.OK {
		t.Fatalf("inspect: %s", inspected.Error)
	}
	raw, _ := json.Marshal(inspected.Result)
	var info map[string]any
	if err := json.Unmarshal(raw, &info); err != nil {
		t.Fatal(err)
	}
	if _, ok := info["swaps"]; !ok {
		t.Fatalf("inspect result missing swaps: %s", string(raw))
	}
	// Final ledger arrangement through the reopened router service.
	svc := r.Service()
	pa, _ := svc.Ledger().Page(ledger.PageID{ProcessID: "alpha", MappingID: "alpha-heap", Index: 0, Generation: 1})
	pb, _ := svc.Ledger().Page(ledger.PageID{ProcessID: "beta", MappingID: "beta-heap", Index: 0, Generation: 1})
	if pa.Node != 1 || pb.Node != 0 {
		t.Fatalf("final nodes A=%d B=%d want 1/0", pa.Node, pb.Node)
	}
}

func TestSwapJSONFlatAliasesAndStringRefs(t *testing.T) {
	topRaw, err := topology.Encode(testkit.Topology())
	if err != nil {
		t.Fatal(err)
	}
	r := service.NewRouter()
	load := `{"id":"1","op":"load_topology","topology":` + string(topRaw) + `}`
	if resp := handleLine(t, r, load); !resp.OK {
		t.Fatalf("load: %s", resp.Error)
	}
	setup := []string{
		`{"id":"2","op":"register_process","process":{"id":"p1","cpus":[0],"allowed_nodes":[0,1,2]}}`,
		`{"id":"3","op":"register_process","process":{"id":"p2","cpus":[2],"allowed_nodes":[0,1,2]}}`,
		`{"id":"4","op":"allocate","allocation":{"request_id":"r1","process_id":"p1","mapping_id":"m1","kind":"base","bytes":4096,"preferred_nodes":[1]}}`,
		`{"id":"5","op":"allocate","allocation":{"request_id":"r2","process_id":"p2","mapping_id":"m2","kind":"base","bytes":4096,"preferred_nodes":[0]}}`,
	}
	for _, line := range setup {
		if resp := handleLine(t, r, line); !resp.OK {
			t.Fatalf("setup failed: %s", resp.Error)
		}
	}
	// Flat envelope fields, canonical string page refs, and an op alias.
	flat := `{"id":"6","op":"exchange_pages","swap_id":"flat-swap","process_a":"p1","process_b":"p2","page_a":"p1/m1/0@1","page_b":"p2/m2/0@1","retry_failures":true}`
	resp := handleLine(t, r, flat)
	if !resp.OK {
		t.Fatalf("flat swap: %s", resp.Error)
	}
	rec := decodeResult[swap.Receipt](t, resp)
	if !rec.Committed || rec.TempNode != 2 {
		t.Fatalf("flat receipt=%+v", rec)
	}
	svc := r.Service()
	a := ledger.PageID{ProcessID: "p1", MappingID: "m1", Index: 0, Generation: 1}
	b := ledger.PageID{ProcessID: "p2", MappingID: "m2", Index: 0, Generation: 1}
	if p, _ := svc.Ledger().Page(a); p.Node != 0 {
		t.Errorf("p1 page node=%d want 0", p.Node)
	}
	if p, _ := svc.Ledger().Page(b); p.Node != 1 {
		t.Errorf("p2 page node=%d want 1", p.Node)
	}

	// Nested alias keys (id/a/b) with the canonical "swap" op: a distinct swap
	// id is a new exchange and legitimately reverses the pair placement.
	alias := `{"id":"7","op":"swap","swap":{"id":"alias-swap","a":"p1/m1/0@1","b":"p2/m2/0@1"}}`
	resp2 := handleLine(t, r, alias)
	if !resp2.OK {
		t.Fatalf("alias swap: %s", resp2.Error)
	}
	rec2 := decodeResult[swap.Receipt](t, resp2)
	if !rec2.Committed {
		t.Fatalf("alias receipt=%+v", rec2)
	}
	if p, _ := svc.Ledger().Page(a); p.Node != 1 {
		t.Errorf("after second distinct swap p1 node=%d want 1", p.Node)
	}
	if p, _ := svc.Ledger().Page(b); p.Node != 0 {
		t.Errorf("after second distinct swap p2 node=%d want 0", p.Node)
	}
}

func TestSwapJSONValidationErrors(t *testing.T) {
	r := service.NewRouter()
	if resp := handleLine(t, r, `{"id":"1","op":"load_topology","topology":`+swapTopologyJSON+`}`); !resp.OK {
		t.Fatal(resp.Error)
	}
	// Unknown op-adjacent swap without any service state for the pair.
	bad := `{"id":"2","op":"swap_pages","swap":{"swap_id":"x","page_a":"nope/m/0@1","page_b":"nope2/m/0@1"}}`
	resp := handleLine(t, r, bad)
	if resp.OK {
		t.Fatal("expected error for unknown pages")
	}
	if resp.Error == "" {
		t.Fatal("error message missing")
	}
	// swap_status without id.
	resp = handleLine(t, r, `{"id":"3","op":"swap_status"}`)
	if resp.OK {
		t.Fatal("expected error for missing swap_id")
	}
}

func TestSwapJSONPagesPairShapesAndAudit(t *testing.T) {
	r := service.NewRouter()
	topRaw, err := topology.Encode(testkit.Topology())
	if err != nil {
		t.Fatal(err)
	}
	if resp := r.Handle(service.Request{ID: "1", Op: "load_topology", Topology: topRaw}); !resp.OK {
		t.Fatal(resp.Error)
	}
	svc := r.Service()
	if err := svc.RegisterProcess(ledger.Process{ID: "p1", CPUs: []int{0}, AllowedNodes: []int{0, 1, 2}}); err != nil {
		t.Fatal(err)
	}
	if err := svc.RegisterProcess(ledger.Process{ID: "p2", CPUs: []int{2}, AllowedNodes: []int{0, 1, 2}}); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Allocate(placement.Request{RequestID: "r1", ProcessID: "p1", MappingID: "m1", Kind: topology.Base, Bytes: 4096, PreferredNodes: []int{1}}); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Allocate(placement.Request{RequestID: "r2", ProcessID: "p2", MappingID: "m2", Kind: topology.Base, Bytes: 4096, PreferredNodes: []int{0}}); err != nil {
		t.Fatal(err)
	}
	a := ledger.PageID{ProcessID: "p1", MappingID: "m1", Index: 0, Generation: 1}
	b := ledger.PageID{ProcessID: "p2", MappingID: "m2", Index: 0, Generation: 1}

	// Two-element "pages" array form.
	pagesLine := `{"id":"9","op":"swap_pages","swap":{"swap_id":"pages-swap","pages":[{"process_id":"p1","mapping_id":"m1","index":0,"generation":1},{"process_id":"p2","mapping_id":"m2","index":0,"generation":1}]}}`
	resp := handleLine(t, r, pagesLine)
	if !resp.OK {
		t.Fatalf("pages-array swap: %s", resp.Error)
	}
	rec := decodeResult[swap.Receipt](t, resp)
	if !rec.Committed {
		t.Fatalf("pages receipt=%+v", rec)
	}
	if p, _ := svc.Ledger().Page(a); p.Node != 0 {
		t.Errorf("p1 node=%d want 0", p.Node)
	}
	if p, _ := svc.Ledger().Page(b); p.Node != 1 {
		t.Errorf("p2 node=%d want 1", p.Node)
	}

	// The audit operation must report no swap invariant issues after commit.
	ares := handleLine(t, r, `{"id":"10","op":"audit"}`)
	if !ares.OK {
		t.Fatalf("audit: %s", ares.Error)
	}
	var aud struct {
		IssueCount     int `json:"issue_count"`
		SwapIssueCount int `json:"swap_issue_count"`
		Issues         []struct {
			Code string `json:"code"`
		} `json:"issues"`
	}
	if raw, err := json.Marshal(ares.Result); err != nil {
		t.Fatal(err)
	} else if err := json.Unmarshal(raw, &aud); err != nil {
		t.Fatal(err)
	}
	if aud.SwapIssueCount != 0 {
		t.Errorf("swap audit issues after commit: %d", aud.SwapIssueCount)
	}
	for _, iss := range aud.Issues {
		if strings.HasPrefix(iss.Code, "swap-") {
			t.Errorf("swap audit issue after commit: %s", iss.Code)
		}
	}

	// "pair" object with string refs and a fresh swap id performs a new,
	// legitimate exchange back to the original placement.
	pairLine := `{"id":"11","op":"swap_pages","swap":{"swap_id":"pair-swap","pair":{"a":"p1/m1/0@1","b":"p2/m2/0@1"}}}`
	presp := handleLine(t, r, pairLine)
	if !presp.OK {
		t.Fatalf("pair swap: %s", presp.Error)
	}
	prec := decodeResult[swap.Receipt](t, presp)
	if !prec.Committed {
		t.Fatalf("pair receipt=%+v", prec)
	}
	if p, _ := svc.Ledger().Page(a); p.Node != 1 {
		t.Errorf("after pair swap p1 node=%d want 1", p.Node)
	}
	if p, _ := svc.Ledger().Page(b); p.Node != 0 {
		t.Errorf("after pair swap p2 node=%d want 0", p.Node)
	}
}

// TestSwapHTTPStrictDecode exercises the HTTP endpoint, whose decoder rejects
// unknown fields, with the nested swap payload and string page references.
func TestSwapHTTPStrictDecode(t *testing.T) {
	r := service.NewRouter()
	srv := httptest.NewServer(service.NewHTTPServer(r).Handler())
	defer srv.Close()
	post := func(body string) map[string]any {
		t.Helper()
		resp, err := http.Post(srv.URL+"/v1/operations", "application/json", strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		data, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatal(err)
		}
		var out map[string]any
		if err := json.Unmarshal(data, &out); err != nil {
			t.Fatalf("decode response %s: %v", string(data), err)
		}
		if out["ok"] != true {
			t.Fatalf("http operation failed: %s", string(data))
		}
		return out
	}
	topRaw, err := topology.Encode(testkit.Topology())
	if err != nil {
		t.Fatal(err)
	}
	post(`{"id":"1","op":"load_topology","topology":` + string(topRaw) + `}`)
	post(`{"id":"2","op":"register_process","process":{"id":"p1","cpus":[0],"allowed_nodes":[0,1,2]}}`)
	post(`{"id":"3","op":"register_process","process":{"id":"p2","cpus":[2],"allowed_nodes":[0,1,2]}}`)
	post(`{"id":"4","op":"allocate","allocation":{"request_id":"r1","process_id":"p1","mapping_id":"m1","kind":"base","bytes":4096,"preferred_nodes":[1]}}`)
	post(`{"id":"5","op":"allocate","allocation":{"request_id":"r2","process_id":"p2","mapping_id":"m2","kind":"base","bytes":4096,"preferred_nodes":[0]}}`)
	out := post(`{"id":"6","op":"swap_pages","swap":{"swap_id":"http-swap","page_a":"p1/m1/0@1","page_b":"p2/m2/0@1"}}`)
	res, ok := out["result"].(map[string]any)
	if !ok {
		t.Fatalf("result not an object: %#v", out["result"])
	}
	if res["committed"] != true || res["state"] != "committed" {
		t.Fatalf("http swap receipt unexpected: %+v", res)
	}
	// The health endpoint runs verify over every process and must stay green
	// after the confirmed exchange.
	health, err := http.Get(srv.URL + "/healthz")
	if err != nil {
		t.Fatal(err)
	}
	defer health.Body.Close()
	if health.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(health.Body)
		t.Fatalf("health status=%d body=%s", health.StatusCode, body)
	}
}
