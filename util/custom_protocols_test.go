package util

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"

	"github.com/alireza0/s-ui/database/model"
)

func TestFillOutJsonMieru(t *testing.T) {
	inbound := &model.Inbound{
		Type:    "mieru",
		Tag:     "mieru-in",
		Options: json.RawMessage(`{"listen_port": 0, "listen_ports": ["20000-20010", "20020-20030"], "transport": "UDP", "mtu": 1400, "traffic_pattern": "abc"}`),
		OutJson: json.RawMessage(`{"multiplexing": "MULTIPLEXING_HIGH"}`),
	}
	if err := FillOutJson(inbound, "example.com"); err != nil {
		t.Fatal(err)
	}
	var out map[string]interface{}
	if err := json.Unmarshal(inbound.OutJson, &out); err != nil {
		t.Fatal(err)
	}
	if _, hasPort := out["server_port"]; hasPort {
		t.Errorf("server_port should be omitted when listen_port is 0, got %v", out["server_port"])
	}
	if out["transport"] != "UDP" {
		t.Errorf("transport = %v, want UDP", out["transport"])
	}
	if out["mtu"] != float64(1400) {
		t.Errorf("mtu = %v, want 1400", out["mtu"])
	}
	if out["traffic_pattern"] != "abc" {
		t.Errorf("traffic_pattern = %v, want abc", out["traffic_pattern"])
	}
	if out["multiplexing"] != "MULTIPLEXING_HIGH" {
		t.Errorf("client-only multiplexing should be preserved, got %v", out["multiplexing"])
	}
	ports, ok := out["server_ports"].([]interface{})
	if !ok || len(ports) != 2 || ports[0] != "20000-20010" || ports[1] != "20020-20030" {
		t.Errorf("server_ports = %v, want [20000-20010 20020-20030]", out["server_ports"])
	}

	// Clearing listen_ports, mtu, and traffic_pattern removes stale entries.
	inbound.Options = json.RawMessage(`{"listen_port": 8443, "transport": "TCP"}`)
	if err := FillOutJson(inbound, "example.com"); err != nil {
		t.Fatal(err)
	}
	out = nil
	if err := json.Unmarshal(inbound.OutJson, &out); err != nil {
		t.Fatal(err)
	}
	if out["server_port"] != float64(8443) {
		t.Errorf("server_port = %v, want 8443", out["server_port"])
	}
	for _, stale := range []string{"server_ports", "mtu", "traffic_pattern"} {
		if _, exists := out[stale]; exists {
			t.Errorf("%s should be cleared, got %v", stale, out[stale])
		}
	}
}

func TestFillOutJsonTsubasa(t *testing.T) {
	inbound := &model.Inbound{
		Type: "tsubasa",
		Tag:  "tsubasa-in",
		Options: json.RawMessage(`{
			"listen_port": 9443,
			"password": "shared-secret",
			"transport": "auto",
			"obfs": true,
			"obfs_prefix": "quic",
			"mtu": 1350,
			"window": "0-60",
			"policy": "fast",
			"fec": {"enabled": false},
			"cc": true,
			"no_tail_repair": true,
			"reorder": true,
			"reorder_hold": "20ms",
			"reorder_depth": 16
		}`),
		// Stale camouflage fields must be removed when obfs is enabled.
		OutJson: json.RawMessage(`{"look": "tls", "look_name": "example.org", "two_keys": true, "paths": 2}`),
	}
	if err := FillOutJson(inbound, "example.com"); err != nil {
		t.Fatal(err)
	}
	var out map[string]interface{}
	if err := json.Unmarshal(inbound.OutJson, &out); err != nil {
		t.Fatal(err)
	}
	if out["password"] != "shared-secret" {
		t.Errorf("password = %v, want shared-secret", out["password"])
	}
	if out["transport"] != "auto" || out["obfs"] != true || out["obfs_prefix"] != "quic" {
		t.Errorf("obfs/transport mismatch: %v", out)
	}
	for _, cleared := range []string{"look", "look_name", "two_keys"} {
		if _, exists := out[cleared]; exists {
			t.Errorf("%s should be removed when obfs is enabled, got %v", cleared, out[cleared])
		}
	}
	if out["paths"] != float64(2) {
		t.Errorf("client-only paths should be preserved, got %v", out["paths"])
	}
	if out["cc"] != true || out["no_tail_repair"] != true || out["reorder"] != true {
		t.Errorf("boolean flags not synced: %v", out)
	}
	if out["reorder_hold"] != "20ms" || out["reorder_depth"] != float64(16) {
		t.Errorf("reorder options not synced: %v", out)
	}
}

func TestMieruLinkRoundTrip(t *testing.T) {
	inbound := &model.Inbound{
		Type:    "mieru",
		Tag:     "mieru-node",
		Options: json.RawMessage(`{"listen_port": 8443, "listen_ports": ["20000-20010"], "transport": "UDP", "mtu": 1400, "traffic_pattern": "pat1"}`),
		OutJson: json.RawMessage(`{"multiplexing": "MULTIPLEXING_HIGH", "handshake_mode": "HANDSHAKE_NO_WAIT"}`),
		Addrs:   json.RawMessage(`[]`),
	}
	for _, pass := range nastyPasswords {
		t.Run(pass, func(t *testing.T) {
			links := LinkGenerator(clientConfigFor(t, "mieru", map[string]interface{}{
				"name":     "user name",
				"password": pass,
			}), inbound, "example.test", "alice")
			if len(links) != 1 {
				t.Fatalf("expected 1 link, got %d: %v", len(links), links)
			}
			out, tag, err := GetOutbound(links[0], 0)
			if err != nil {
				t.Fatalf("GetOutbound(%q) failed: %v", links[0], err)
			}
			m := *out
			if m["type"] != "mieru" || m["server"] != "example.test" {
				t.Errorf("unexpected type/server: %v", m)
			}
			if m["username"] != "user name" || m["password"] != pass {
				t.Errorf("credentials mismatch: got user=%q pass=%q, want user=%q pass=%q", m["username"], m["password"], "user name", pass)
			}
			if m["server_port"] != 8443 {
				t.Errorf("server_port = %v, want 8443", m["server_port"])
			}
			if !reflect.DeepEqual(m["server_ports"], []string{"20000-20010"}) {
				t.Errorf("server_ports = %v, want [20000-20010]", m["server_ports"])
			}
			if m["transport"] != "UDP" || m["multiplexing"] != "MULTIPLEXING_HIGH" || m["handshake_mode"] != "HANDSHAKE_NO_WAIT" {
				t.Errorf("options mismatch: %v", m)
			}
			if m["mtu"] != 1400 || m["traffic_pattern"] != "pat1" {
				t.Errorf("mtu/traffic_pattern mismatch: %v", m)
			}
			if tag != "alice-mieru-node" {
				t.Errorf("tag = %q, want alice-mieru-node", tag)
			}
		})
	}
}

func TestTsubasaLinkRoundTrip(t *testing.T) {
	inbound := &model.Inbound{
		Type: "tsubasa",
		Tag:  "tsubasa-node",
		Options: json.RawMessage(`{
			"listen_port": 9000,
			"listen_port_end": 9002,
			"transport": "faketcp",
			"obfs": true,
			"obfs_prefix": "dtls",
			"mtu": 1350,
			"window": "0-60",
			"policy": "fast",
			"fec": {"enabled": false},
			"cc": true
		}`),
		OutJson: json.RawMessage(`{"paths": 3, "keepalive": "25s", "hop": "2m"}`),
		Addrs:   json.RawMessage(`[]`),
	}
	links := LinkGenerator(clientConfigFor(t, "tsubasa", map[string]interface{}{
		"name":     "alice",
		"password": "p@ss#word",
	}), inbound, "example.test", "alice")
	if len(links) != 1 {
		t.Fatalf("expected 1 link, got %d", len(links))
	}
	out, tag, err := GetOutbound(links[0], 0)
	if err != nil {
		t.Fatalf("GetOutbound(%q) failed: %v", links[0], err)
	}
	m := *out
	if m["type"] != "tsubasa" || m["server"] != "example.test" || m["server_port"] != 9000 {
		t.Errorf("basic fields mismatch: %v", m)
	}
	if m["password"] != "p@ss#word" {
		t.Errorf("password = %q, want p@ss#word", m["password"])
	}
	if m["transport"] != "faketcp" || m["obfs"] != true || m["obfs_prefix"] != "dtls" {
		t.Errorf("transport/obfs mismatch: %v", m)
	}
	if m["mtu"] != 1350 || m["window"] != "0-60" || m["policy"] != "fast" || m["cc"] != true {
		t.Errorf("tuning params mismatch: %v", m)
	}
	if m["paths"] != 3 || m["keepalive"] != "25s" || m["hop"] != "2m" {
		t.Errorf("client params mismatch: %v", m)
	}
	if !reflect.DeepEqual(m["servers"], []string{"example.test:9001", "example.test:9002"}) {
		t.Errorf("servers = %v, want [example.test:9001 example.test:9002]", m["servers"])
	}
	if tag != "alice-tsubasa-node" {
		t.Errorf("tag = %q, want alice-tsubasa-node", tag)
	}

	// Query-param password + look camouflage form.
	queryLink := "tsubasa://example.test:443?password=qpass&look=tls&look_name=cdn.example.com&two_keys=1#camo"
	out2, tag2, err := GetOutbound(queryLink, 0)
	if err != nil {
		t.Fatalf("GetOutbound(%q) failed: %v", queryLink, err)
	}
	m2 := *out2
	if m2["password"] != "qpass" || m2["look"] != "tls" || m2["look_name"] != "cdn.example.com" || m2["two_keys"] != true || tag2 != "camo" {
		t.Errorf("query-param link mismatch: %v (tag=%q)", m2, tag2)
	}
}

func TestExternalSubKeepsCustomProtocols(t *testing.T) {
	payload := `{"outbounds":[
		{"type":"baidu","tag":"bd","server":"192.0.2.1","server_port":443,"secret":"sec"},
		{"type":"mieru","tag":"mr","server":"192.0.2.2","server_port":8443,"transport":"TCP","username":"u","password":"p"},
		{"type":"tsubasa","tag":"ts","server":"192.0.2.3","server_port":9000,"password":"p"}
	]}`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(payload))
	}))
	defer srv.Close()

	got, err := GetExternalSub(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 3 {
		t.Fatalf("expected 3 custom outbounds, got %d: %v", len(got), got)
	}
	types := []interface{}{got[0]["type"], got[1]["type"], got[2]["type"]}
	want := []interface{}{"baidu", "mieru", "tsubasa"}
	if !reflect.DeepEqual(types, want) {
		t.Errorf("types = %v, want %v", types, want)
	}
}

func TestParseMieruLinkRejectsInvalidPortRanges(t *testing.T) {
	badLinks := []string{
		"mierus://u:p@example.com?port=-1&protocol=TCP",
		"mierus://u:p@example.com?port=abc-def&protocol=TCP",
		"mierus://u:p@example.com?port=60000-100&protocol=TCP",
		"mierus://u:p@example.com?port=1-99999&protocol=TCP",
		"mierus://u:p@example.com?port=0-100&protocol=TCP",
		"mierus://u:p@example.com?port=100-200-300&protocol=TCP",
	}
	for _, link := range badLinks {
		if _, _, err := GetOutbound(link, 0); err == nil {
			t.Errorf("expected invalid mierus port range %q to be rejected", link)
		}
	}

	// Valid range still works.
	out, _, err := GetOutbound("mierus://u:p@example.com?port=20000-20010&protocol=UDP#ok", 0)
	if err != nil {
		t.Fatalf("valid mierus range rejected: %v", err)
	}
	if ports, _ := (*out)["server_ports"].([]string); !reflect.DeepEqual(ports, []string{"20000-20010"}) {
		t.Fatalf("server_ports = %#v, want [20000-20010]", (*out)["server_ports"])
	}
}

func TestMieruStringListenPorts(t *testing.T) {
	inbound := &model.Inbound{
		Type:    "mieru",
		Tag:     "mieru-str",
		Options: json.RawMessage(`{"listen_port": 0, "listen_ports": "20000-20010", "transport": "TCP"}`),
		OutJson: json.RawMessage(`{}`),
		Addrs:   json.RawMessage(`[{"server": "example.com", "server_port": 0, "remark": "str"}]`),
	}
	if err := FillOutJson(inbound, "example.com"); err != nil {
		t.Fatalf("FillOutJson: %v", err)
	}
	var out map[string]interface{}
	if err := json.Unmarshal(inbound.OutJson, &out); err != nil {
		t.Fatal(err)
	}
	ports, ok := out["server_ports"].([]interface{})
	if !ok || len(ports) != 1 || ports[0] != "20000-20010" {
		t.Fatalf("mieruOut server_ports = %#v, want [20000-20010]", out["server_ports"])
	}

	clientCfg := json.RawMessage(`{"mieru":{"name":"alice","password":"pw"}}`)
	links := LinkGenerator(clientCfg, inbound, "example.com", "alice")
	if len(links) != 1 {
		t.Fatalf("expected 1 mierus link for string listen_ports, got %v", links)
	}
	if parsed, _, err := GetOutbound(links[0], 0); err != nil {
		t.Fatalf("generated link %q failed to parse: %v", links[0], err)
	} else if gotPorts, _ := (*parsed)["server_ports"].([]string); !reflect.DeepEqual(gotPorts, []string{"20000-20010"}) {
		t.Fatalf("round-trip server_ports = %#v, want [20000-20010]", (*parsed)["server_ports"])
	}
}
