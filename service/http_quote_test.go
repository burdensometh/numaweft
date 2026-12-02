package service_test

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"numaweft/internal/testkit"
	"numaweft/ledger"
	"numaweft/placement"
	"numaweft/service"
	"numaweft/topology"
)

func postHTTP(t *testing.T, h http.Handler, body any) service.Response {
	t.Helper()
	raw, _ := json.Marshal(body)
	req := httptest.NewRequest(http.MethodPost, "/v1/operations", bytes.NewReader(raw))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	var resp service.Response
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	return resp
}

func TestHTTPLifecycleQuoteFulfillAudit(t *testing.T) {
	router := service.NewRouter()
	h := service.NewHTTPServer(router).Handler()

	topRaw, err := topology.Encode(testkit.Topology())
	if err != nil {
		t.Fatal(err)
	}
	if r := postHTTP(t, h, service.Request{ID: "1", Op: "load_topology", Topology: topRaw}); !r.OK {
		t.Fatal(r.Error)
	}
	if r := postHTTP(t, h, service.Request{ID: "2", Op: "register_process", Process: &ledger.Process{ID: "p", CPUs: []int{0}, AllowedNodes: []int{0, 1}}}); !r.OK {
		t.Fatal(r.Error)
	}
	// Offer capacity over HTTP.
	qr := postHTTP(t, h, service.Request{ID: "3", Op: "quote", Quote: &placement.QuoteRequest{QuoteID: "q", ProcessID: "p", Kind: topology.Base, Bytes: 8192, TTLSeconds: 30}})
	if !qr.OK {
		t.Fatal(qr.Error)
	}
	var quote placement.QuoteReceipt
	decodeResult(t, qr, &quote)
	if quote.State != ledger.QuoteOffered {
		t.Fatalf("state=%s", quote.State)
	}
	// Audit must show reserved, not used.
	ar := postHTTP(t, h, service.Request{ID: "4", Op: "audit"})
	if !ar.OK {
		t.Fatal(ar.Error)
	}
	var audit ledger.Audit
	decodeResult(t, ar, &audit)
	var found bool
	for _, row := range audit.Capacity {
		if row.Node == 0 && row.Kind == topology.Base {
			found = true
			if row.Reserved != 8192 || row.Used != 0 {
				t.Fatalf("row=%+v", row)
			}
			if row.Free+row.Held != row.Capacity {
				t.Fatalf("free/held/capacity inconsistent: %+v", row)
			}
		}
	}
	if !found {
		t.Fatal("no capacity row for node 0/base")
	}
	// Fulfill over HTTP.
	fr := postHTTP(t, h, service.Request{ID: "5", Op: "fulfill_quote", Fulfill: &placement.FulfillRequest{QuoteID: "q", ProcessID: "p", MappingID: "m"}})
	if !fr.OK {
		t.Fatal(fr.Error)
	}
	var fulfill placement.FulfillReceipt
	decodeResult(t, fr, &fulfill)
	if fulfill.State != ledger.QuoteFulfilled || len(fulfill.Pages) != 2 {
		t.Fatalf("fulfill=%+v", fulfill)
	}
	// After fulfillment the bytes move from reserved to used.
	ar2 := postHTTP(t, h, service.Request{ID: "6", Op: "audit"})
	decodeResult(t, ar2, &audit)
	for _, row := range audit.Capacity {
		if row.Node == 0 && row.Kind == topology.Base {
			if row.Used != 8192 || row.Reserved != 0 {
				t.Fatalf("post-fulfill row=%+v", row)
			}
		}
	}
}

func TestHTTPRejectsUnknownField(t *testing.T) {
	router := service.NewRouter()
	h := service.NewHTTPServer(router).Handler()
	body := []byte(`{"id":"1","op":"audit","bogus":1}`)
	req := httptest.NewRequest(http.MethodPost, "/v1/operations", bytes.NewReader(body))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
}

func decodeResult(t *testing.T, r service.Response, v any) {
	t.Helper()
	raw, err := json.Marshal(r.Result)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, v); err != nil {
		t.Fatal(err)
	}
}
