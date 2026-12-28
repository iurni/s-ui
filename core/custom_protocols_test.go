package core

import (
	"fmt"
	"net"
	"strings"
	"testing"
)

func freeUDPPort(t *testing.T) int {
	t.Helper()
	pc, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := pc.LocalAddr().(*net.UDPAddr).Port
	_ = pc.Close()
	return port
}

func TestCustomProtocolsStartAndTrackUsers(t *testing.T) {
	mieruPort := freePort(t)
	tsubasaPort := freeUDPPort(t)

	cfg := fmt.Sprintf(`{
		"log": {"level": "error"},
		"inbounds": [
			{
				"type": "mieru",
				"tag": "mieru-in",
				"listen": "127.0.0.1",
				"listen_port": %d,
				"transport": "TCP",
				"users": [
					{"name": "alice", "password": "secret-a"},
					{"name": "bob", "password": "secret-b"}
				]
			},
			{
				"type": "tsubasa",
				"tag": "tsubasa-in",
				"listen": "127.0.0.1",
				"listen_port": %d,
				"transport": "udp",
				"obfs": true,
				"users": [
					{"name": "carol", "password": "secret-c"}
				]
			}
		],
		"outbounds": [
			{"type": "direct", "tag": "direct"},
			{
				"type": "mieru",
				"tag": "mieru-out",
				"server": "127.0.0.1",
				"server_port": %d,
				"transport": "TCP",
				"username": "alice",
				"password": "secret-a"
			},
			{
				"type": "tsubasa",
				"tag": "tsubasa-out",
				"server": "127.0.0.1",
				"server_port": %d,
				"transport": "udp",
				"obfs": true,
				"password": "secret-c"
			},
			{
				"type": "baidu",
				"tag": "baidu-out",
				"server": "127.0.0.1",
				"server_port": 443,
				"secret": "test-secret",
				"host": "example.com",
				"fallback": "direct"
			}
		]
	}`, mieruPort, tsubasaPort, mieruPort, tsubasaPort)

	c := NewCore()
	t.Cleanup(func() { _ = c.Stop() })

	if err := c.CheckConfig([]byte(cfg)); err != nil {
		t.Fatalf("CheckConfig rejected valid custom protocol config: %v", err)
	}
	if err := c.Start([]byte(cfg)); err != nil {
		t.Fatalf("Start failed with custom protocols: %v", err)
	}

	tracker := c.GetInstance().SessionTracker()
	tracker.access.Lock()
	mieruUsers := tracker.inboundUsers["mieru-in"]
	tsubasaUsers := tracker.inboundUsers["tsubasa-in"]
	tracker.access.Unlock()

	if len(mieruUsers) != 2 {
		t.Fatalf("expected 2 mieru users in session tracker, got %v", mieruUsers)
	}
	if _, ok := mieruUsers["alice"]; !ok {
		t.Errorf("expected alice in mieru-in tracked users, got %v", mieruUsers)
	}
	if _, ok := mieruUsers["bob"]; !ok {
		t.Errorf("expected bob in mieru-in tracked users, got %v", mieruUsers)
	}
	if len(tsubasaUsers) != 1 {
		t.Fatalf("expected 1 tsubasa user in session tracker, got %v", tsubasaUsers)
	}
	if _, ok := tsubasaUsers["carol"]; !ok {
		t.Errorf("expected carol in tsubasa-in tracked users, got %v", tsubasaUsers)
	}
}

func TestBaiduFallbackReferenceValidation(t *testing.T) {
	cases := []struct {
		name    string
		config  string
		wantErr string
	}{
		{
			name: "missing fallback outbound",
			config: `{
				"outbounds": [
					{"type": "direct", "tag": "direct"},
					{"type": "baidu", "tag": "bd", "server": "127.0.0.1", "server_port": 443, "secret": "s", "fallback": "missing"}
				]
			}`,
			wantErr: "fallback outbound not found: missing",
		},
		{
			name: "chained baidu fallback",
			config: `{
				"outbounds": [
					{"type": "direct", "tag": "direct"},
					{"type": "baidu", "tag": "bd-a", "server": "127.0.0.1", "server_port": 443, "secret": "s"},
					{"type": "baidu", "tag": "bd-b", "server": "127.0.0.1", "server_port": 443, "secret": "s", "fallback": "bd-a"}
				]
			}`,
			wantErr: "fallback cannot use another baidu outbound: bd-a",
		},
		{
			name: "valid fallback outbound",
			config: `{
				"outbounds": [
					{"type": "direct", "tag": "direct"},
					{"type": "baidu", "tag": "bd", "server": "127.0.0.1", "server_port": 443, "secret": "s", "fallback": "direct"}
				]
			}`,
		},
	}

	c := NewCore()
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := c.CheckConfig([]byte(tc.config))
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("expected valid config, got %v", err)
				}
				return
			}
			if err == nil {
				t.Fatalf("expected error containing %q, got nil", tc.wantErr)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("expected error containing %q, got %v", tc.wantErr, err)
			}
		})
	}
}
