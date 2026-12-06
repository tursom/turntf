package api

import (
	"bytes"
	"encoding/json"
	"net/http"
	"reflect"
	"strings"
	"testing"

	"github.com/tursom/turntf/internal/dns"
	"github.com/tursom/turntf/internal/store"
)

type fakeDNSStatsProvider struct {
	stats dns.Stats
	calls int
}

func (p *fakeDNSStatsProvider) Stats() dns.Stats {
	p.calls++
	return p.stats
}

func TestDNSOperationsHTTPStatusAndMetrics(t *testing.T) {
	t.Parallel()
	provider := &fakeDNSStatsProvider{stats: dns.Stats{
		Enabled: true, ListenAddr: "127.0.0.1:5353", Zone: "turntf.", ReverseZone: "0.250.10.in-addr.arpa.",
		ZoneSerial:    map[string]uint32{"turntf.": 4294967295, "0.250.10.in-addr.arpa.": 42},
		StaticRecords: 12, DynamicRecords: 3,
		QueriesTotal: 9007199254740993, AXFRTotal: 8, NotifyTotal: 9,
		Queries: []dns.QueryCounter{
			{QType: "A", RCode: "NOERROR", Proto: "udp", Total: 9007199254740993},
			{QType: "AAAA", RCode: "NXDOMAIN", Proto: "tcp", Total: 0},
		},
		AXFR:   map[string]uint64{"success": 8, "refused": 0},
		Notify: map[string]uint64{"success": 9, "error": 18446744073709551615},
	}}
	testAPI := newAuthenticatedTestAPI(t)
	testAPI.http.service.SetDNSProvider(provider)
	token := loginToken(t, testAPI.handler, store.UserKey{NodeID: testNodeID(1), UserID: store.BootstrapAdminUserID}, "root-password")
	headers := map[string]string{"Authorization": "Bearer " + token}
	data := doJSONWithHeaders(t, testAPI.handler, http.MethodGet, "/ops/status", nil, headers, http.StatusOK)
	var response struct {
		DNS json.RawMessage `json:"dns"`
	}
	mustJSON(t, data, &response)
	want, err := json.Marshal(provider.stats)
	if err != nil {
		t.Fatal(err)
	}
	var gotFields, wantFields map[string]json.RawMessage
	mustJSON(t, response.DNS, &gotFields)
	mustJSON(t, want, &wantFields)
	if !reflect.DeepEqual(gotFields, wantFields) {
		t.Fatalf("DNS status = %s, want %s", response.DNS, want)
	}
	if provider.calls != 1 {
		t.Fatalf("status took %d DNS snapshots, want 1", provider.calls)
	}

	metrics := doPlain(t, testAPI.handler, http.MethodGet, "/metrics", headers, http.StatusOK)
	assertDNSMetricMetadata(t, metrics)
	for _, want := range []string{
		`turntf_dns_queries_total{node_id="4096",proto="udp",qtype="A",rcode="NOERROR"} 9007199254740993`,
		`turntf_dns_queries_total{node_id="4096",proto="tcp",qtype="AAAA",rcode="NXDOMAIN"} 0`,
		`turntf_dns_axfr_total{node_id="4096",result="success"} 8`,
		`turntf_dns_axfr_total{node_id="4096",result="refused"} 0`,
		`turntf_dns_notify_total{node_id="4096",result="success"} 9`,
		`turntf_dns_notify_total{node_id="4096",result="error"} 18446744073709551615`,
		`turntf_dns_zone_records{node_id="4096",source="static"} 12`,
		`turntf_dns_zone_records{node_id="4096",source="dynamic"} 3`,
		`turntf_dns_zone_serial{node_id="4096",zone="turntf."} 4294967295`,
		`turntf_dns_zone_serial{node_id="4096",zone="0.250.10.in-addr.arpa."} 42`,
	} {
		if !strings.Contains(metrics, want+"\n") {
			t.Fatalf("missing metric %q in:\n%s", want, metrics)
		}
	}
	if provider.calls != 2 {
		t.Fatalf("metrics did not reuse its status snapshot: calls = %d", provider.calls)
	}
	// Operations fetches live snapshots rather than caching the initial provider
	// value. Changing the provider's detached fixture models later DNS activity.
	provider.stats.ZoneSerial["turntf."] = 100
	provider.stats.Queries[0].Total = 15
	metrics = doPlain(t, testAPI.handler, http.MethodGet, "/metrics", headers, http.StatusOK)
	if !strings.Contains(metrics, `turntf_dns_zone_serial{node_id="4096",zone="turntf."} 100`+"\n") ||
		!strings.Contains(metrics, `turntf_dns_queries_total{node_id="4096",proto="udp",qtype="A",rcode="NOERROR"} 15`+"\n") {
		t.Fatal("metrics retained the previous DNS snapshot")
	}
}

func TestDNSOperationsDisabled(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"unset", "disabled", "cleared"} {
		t.Run(mode, func(t *testing.T) {
			testAPI := newAuthenticatedTestAPI(t)
			provider := &fakeDNSStatsProvider{}
			if mode != "unset" {
				testAPI.http.service.SetDNSProvider(provider)
			}
			if mode == "cleared" {
				testAPI.http.service.SetDNSProvider(nil)
			}
			token := loginToken(t, testAPI.handler, store.UserKey{NodeID: testNodeID(1), UserID: store.BootstrapAdminUserID}, "root-password")
			headers := map[string]string{"Authorization": "Bearer " + token}
			data := doJSONWithHeaders(t, testAPI.handler, http.MethodGet, "/ops/status", nil, headers, http.StatusOK)
			var response struct {
				DNS map[string]json.RawMessage `json:"dns"`
			}
			mustJSON(t, data, &response)
			for _, field := range []string{"enabled", "listen_addr", "zone", "reverse_zone", "zone_serial", "static_records", "dynamic_records", "queries_total", "axfr_total", "notify_total"} {
				if _, ok := response.DNS[field]; !ok {
					t.Fatalf("missing disabled DNS status field %q: %s", field, data)
				}
			}
			if string(response.DNS["enabled"]) != "false" {
				t.Fatalf("disabled DNS reported enabled: %s", data)
			}
			metrics := doPlain(t, testAPI.handler, http.MethodGet, "/metrics", headers, http.StatusOK)
			assertDNSMetricMetadata(t, metrics)
			for _, name := range []string{"turntf_dns_queries_total", "turntf_dns_axfr_total", "turntf_dns_notify_total", "turntf_dns_zone_serial"} {
				if strings.Contains(metrics, "\n"+name+"{") {
					t.Fatalf("disabled DNS produced a sample for %s", name)
				}
			}
			for _, source := range []string{"static", "dynamic"} {
				if !strings.Contains(metrics, `turntf_dns_zone_records{node_id="4096",source="`+source+`"} 0`+"\n") {
					t.Fatalf("disabled DNS did not expose zero %s records", source)
				}
			}
			if mode != "disabled" && provider.calls != 0 {
				t.Fatal("cleared provider was called")
			}
		})
	}
}

func assertDNSMetricMetadata(t *testing.T, metrics string) {
	t.Helper()
	for name, kind := range map[string]string{
		"turntf_dns_queries_total": "counter",
		"turntf_dns_axfr_total":    "counter",
		"turntf_dns_notify_total":  "counter",
		"turntf_dns_zone_records":  "gauge",
		"turntf_dns_zone_serial":   "gauge",
	} {
		if strings.Count(metrics, "# HELP "+name+" ") != 1 || strings.Count(metrics, "# TYPE "+name+" "+kind+"\n") != 1 {
			t.Fatalf("missing or duplicate metadata for %s", name)
		}
	}
}

func TestDNSMetricsEscapeLabelsAndKeepProviderMaps(t *testing.T) {
	stats := dns.Stats{
		ZoneSerial: map[string]uint32{"z.turntf.": 2, "a.turntf.": 1},
		Notify:     map[string]uint64{"z": 2, "a\"\n\\": 1},
	}
	want, err := json.Marshal(stats.ZoneSerial)
	if err != nil {
		t.Fatal(err)
	}
	var first, second bytes.Buffer
	writeDNSMetrics(&first, stats, "4096")
	writeDNSMetrics(&second, stats, "4096")
	if first.String() != second.String() {
		t.Fatal("map iteration changed metric output order")
	}
	if !strings.Contains(first.String(), `turntf_dns_notify_total{node_id="4096",result="a\"\n\\"} 1`+"\n") {
		t.Fatalf("label escaping failed:\n%s", first.String())
	}
	got, err := json.Marshal(stats.ZoneSerial)
	if err != nil || !bytes.Equal(got, want) || len(stats.Notify) != 2 {
		t.Fatal("metrics changed provider maps")
	}
}
