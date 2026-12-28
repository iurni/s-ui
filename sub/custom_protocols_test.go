package sub

import (
	"encoding/json"
	"net/url"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/alireza0/s-ui/database"
	"github.com/alireza0/s-ui/database/model"

	"gopkg.in/yaml.v3"
)

func TestJsonServiceMieruAndTsubasa(t *testing.T) {
	clientConfig := json.RawMessage(`{
		"mieru": {"name": "alice", "password": "m-secret"},
		"tsubasa": {"name": "alice", "password": ""}
	}`)
	inbounds := []*model.Inbound{
		{
			Type:    "mieru",
			Tag:     "mieru-range",
			Options: json.RawMessage(`{"listen_port": 0, "listen_ports": ["20000-20010"], "transport": "TCP"}`),
			OutJson: json.RawMessage(`{"type": "mieru", "tag": "mieru-range", "server": "edge.example.com", "server_ports": ["20000-20010"], "transport": "TCP"}`),
			Addrs:   json.RawMessage(`[{"server": "alt.example.com", "server_port": 0, "remark": "alt"}]`),
		},
		{
			Type:    "tsubasa",
			Tag:     "tsubasa-multi",
			Options: json.RawMessage(`{"listen_port": 9000, "listen_port_end": 9002, "password": "shared-pw"}`),
			OutJson: json.RawMessage(`{"type": "tsubasa", "tag": "tsubasa-multi", "server": "edge.example.com", "server_port": 9000, "password": "shared-pw"}`),
			Addrs:   json.RawMessage(`[]`),
		},
	}

	outbounds, tags, err := (&JsonService{}).getOutbounds(clientConfig, inbounds, "alice")
	if err != nil {
		t.Fatal(err)
	}
	if len(*outbounds) != 2 || len(*tags) != 2 {
		t.Fatalf("expected 2 outbounds, got %d (%v)", len(*outbounds), *tags)
	}

	mieruOut := (*outbounds)[0]
	if mieruOut["username"] != "alice" || mieruOut["password"] != "m-secret" {
		t.Errorf("mieru credentials mismatch: %v", mieruOut)
	}
	if _, hasPort := mieruOut["server_port"]; hasPort {
		t.Errorf("mieru range-only addr should omit server_port, got %v", mieruOut["server_port"])
	}
	if mieruOut["server"] != "alt.example.com" {
		t.Errorf("mieru server = %v, want alt.example.com", mieruOut["server"])
	}

	tsubasaOut := (*outbounds)[1]
	if tsubasaOut["password"] != "shared-pw" {
		t.Errorf("empty client tsubasa password must not overwrite shared password, got %v", tsubasaOut["password"])
	}
	if !reflect.DeepEqual(tsubasaOut["servers"], []string{"edge.example.com:9001", "edge.example.com:9002"}) {
		t.Errorf("tsubasa expanded servers = %v, want [edge.example.com:9001 edge.example.com:9002]", tsubasaOut["servers"])
	}
}

func TestClashServiceMieruExportAndCustomSkips(t *testing.T) {
	if err := database.InitDB(filepath.Join(t.TempDir(), "test.db")); err != nil {
		t.Fatal(err)
	}
	if err := database.GetDB().Create(&model.Setting{Key: "subClashUdp", Value: "true"}).Error; err != nil {
		t.Fatal(err)
	}

	outbounds := []map[string]interface{}{
		{
			"type":            "mieru",
			"tag":             "mieru-single",
			"server":          "a.example.com",
			"server_port":     8443,
			"transport":       "TCP",
			"username":        "alice",
			"password":        "pass1",
			"multiplexing":    "MULTIPLEXING_HIGH",
			"handshake_mode":  "HANDSHAKE_NO_WAIT",
			"traffic_pattern": "tp1",
			"mtu":             1400,
		},
		{
			"type":         "mieru",
			"tag":          "mieru-range",
			"server":       "b.example.com",
			"server_ports": []interface{}{"20000-20010"},
			"transport":    "UDP",
			"username":     "bob",
			"password":     "pass2",
			"network":      "tcp",
		},
		{
			"type":         "mieru",
			"tag":          "mieru-str-range",
			"server":       "c.example.com",
			"server_ports": "30000:30010",
			"transport":    "TCP",
			"username":     "carol",
			"password":     "pass3",
		},
		// Mihomo does not support baidu or tsubasa; both must be skipped cleanly.
		{"type": "baidu", "tag": "bd", "server": "d.example.com", "server_port": 443, "secret": "s"},
		{"type": "tsubasa", "tag": "ts", "server": "e.example.com", "server_port": 9000, "password": "p"},
	}

	out, err := (&ClashService{}).ConvertToClashMeta(&outbounds, basicClashConfig)
	if err != nil {
		t.Fatal(err)
	}

	var cfg struct {
		Proxies []map[string]interface{} `yaml:"proxies"`
	}
	if err := yaml.Unmarshal([]byte(out), &cfg); err != nil {
		t.Fatal(err)
	}
	if len(cfg.Proxies) != 3 {
		t.Fatalf("expected 3 mieru proxies (baidu/tsubasa skipped), got %d: %v", len(cfg.Proxies), cfg.Proxies)
	}

	p0 := cfg.Proxies[0]
	if p0["type"] != "mieru" || p0["port"] != 8443 || p0["transport"] != "TCP" || p0["udp"] != true {
		t.Errorf("mieru-single mismatch: %v", p0)
	}
	if p0["multiplexing"] != "MULTIPLEXING_HIGH" || p0["handshake-mode"] != "HANDSHAKE_NO_WAIT" || p0["traffic-pattern"] != "tp1" || p0["mtu"] != 1400 {
		t.Errorf("mieru-single extra options mismatch: %v", p0)
	}

	p1 := cfg.Proxies[1]
	if _, hasPort := p1["port"]; hasPort {
		t.Errorf("mieru-range should omit port, got %v", p1["port"])
	}
	if p1["port-range"] != "20000-20010" || p1["transport"] != "UDP" {
		t.Errorf("mieru-range mismatch: %v", p1)
	}
	if _, hasUDP := p1["udp"]; hasUDP {
		t.Errorf("mieru-range with network=tcp must not enable udp, got %v", p1["udp"])
	}

	p2 := cfg.Proxies[2]
	if p2["port-range"] != "30000-30010" {
		t.Errorf("mieru-str-range port-range = %v, want 30000-30010", p2["port-range"])
	}
}

func TestLinkServiceAddClientInfoMierus(t *testing.T) {
	ls := &LinkService{}
	raw := "mierus://alice:pass@example.com?profile=node1&port=8443&protocol=TCP"
	got := ls.addClientInfo(raw, " [10GB]")
	u, err := url.Parse(got)
	if err != nil {
		t.Fatalf("parse result %q: %v", got, err)
	}
	if u.Query().Get("profile") != "node1 [10GB]" {
		t.Errorf("profile = %q, want %q (full=%q)", u.Query().Get("profile"), "node1 [10GB]", got)
	}
	if u.Query().Get("protocol") != "TCP" || u.Fragment != "" {
		t.Errorf("protocol/fragment corrupted: protocol=%q fragment=%q (full=%q)", u.Query().Get("protocol"), u.Fragment, got)
	}
}
