package core

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"strings"
	"testing"
	"time"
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
	tracker.sessionsMu.Lock()
	mieruUsers := tracker.inboundUsers["mieru-in"]
	tsubasaUsers := tracker.inboundUsers["tsubasa-in"]
	tracker.sessionsMu.Unlock()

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

func startTCPEchoServer(t *testing.T) *net.TCPAddr {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				_, _ = io.Copy(c, c)
			}(conn)
		}
	}()
	return ln.Addr().(*net.TCPAddr)
}

func dialSocks5Echo(t *testing.T, socksPort int, target *net.TCPAddr) (net.Conn, error) {
	t.Helper()
	conn, err := net.DialTimeout("tcp", fmt.Sprintf("127.0.0.1:%d", socksPort), 3*time.Second)
	if err != nil {
		return nil, err
	}
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	if _, err := conn.Write([]byte{5, 1, 0}); err != nil {
		conn.Close()
		return nil, err
	}
	var methodResp [2]byte
	if _, err := io.ReadFull(conn, methodResp[:]); err != nil {
		conn.Close()
		return nil, err
	}
	ip4 := target.IP.To4()
	req := []byte{5, 1, 0, 1, ip4[0], ip4[1], ip4[2], ip4[3], byte(target.Port >> 8), byte(target.Port)}
	if _, err := conn.Write(req); err != nil {
		conn.Close()
		return nil, err
	}
	var reply [10]byte
	if _, err := io.ReadFull(conn, reply[:]); err != nil {
		conn.Close()
		return nil, err
	}
	if reply[1] != 0 {
		conn.Close()
		return nil, fmt.Errorf("socks5 connect failed: reply=%d", reply[1])
	}
	return conn, nil
}

func assertEcho(t *testing.T, conn net.Conn, payload string) {
	t.Helper()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	if _, err := conn.Write([]byte(payload)); err != nil {
		t.Fatalf("write %q: %v", payload, err)
	}
	buf := make([]byte, len(payload))
	if _, err := io.ReadFull(conn, buf); err != nil {
		t.Fatalf("read %q: %v", payload, err)
	}
	if !bytes.Equal(buf, []byte(payload)) {
		t.Fatalf("echo mismatch: got %q, want %q", string(buf), payload)
	}
}

func assertConnClosed(t *testing.T, conn net.Conn) {
	t.Helper()
	_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
	// Write a probe so peer RST / close propagates reliably across tunnels.
	_, _ = conn.Write([]byte("probe"))
	buf := make([]byte, 16)
	for {
		n, err := conn.Read(buf)
		if err != nil {
			return
		}
		if n > 0 {
			// A closed connection must not keep echoing probes.
			t.Fatalf("expected closed connection, but received echoed bytes: %q", string(buf[:n]))
		}
	}
}

func TestTsubasaAndMieruInPlaceUserUpdatePreservesOtherSessions(t *testing.T) {
	echoAddr := startTCPEchoServer(t)

	t.Run("tsubasa", func(t *testing.T) {
		inPort := freeUDPPort(t)
		aliceSocks := freePort(t)
		bobSocks := freePort(t)

		inCfg := func(users string) string {
			return fmt.Sprintf(`{
				"type": "tsubasa",
				"tag": "tsubasa-in",
				"listen": "127.0.0.1",
				"listen_port": %d,
				"transport": "udp",
				"obfs": true,
				"users": [%s]
			}`, inPort, users)
		}
		aliceUser := `{"name": "alice", "password": "tsubasa-alice-password"}`
		bobUser := `{"name": "bob", "password": "tsubasa-bob-password"}`

		cfg := fmt.Sprintf(`{
			"log": {"level": "error"},
			"inbounds": [
				%s,
				{"type": "socks", "tag": "s-alice", "listen": "127.0.0.1", "listen_port": %d},
				{"type": "socks", "tag": "s-bob", "listen": "127.0.0.1", "listen_port": %d}
			],
			"outbounds": [
				{"type": "direct", "tag": "direct"},
				{"type": "tsubasa", "tag": "out-alice", "server": "127.0.0.1", "server_port": %d, "transport": "udp", "obfs": true, "password": "tsubasa-alice-password"},
				{"type": "tsubasa", "tag": "out-bob", "server": "127.0.0.1", "server_port": %d, "transport": "udp", "obfs": true, "password": "tsubasa-bob-password"}
			],
			"route": {
				"rules": [
					{"inbound": ["tsubasa-in"], "outbound": "direct"},
					{"inbound": ["s-alice"], "outbound": "out-alice"},
					{"inbound": ["s-bob"], "outbound": "out-bob"}
				],
				"final": "direct"
			}
		}`, inCfg(aliceUser+","+bobUser), aliceSocks, bobSocks, inPort, inPort)

		c := NewCore()
		t.Cleanup(func() { _ = c.Stop() })
		if err := c.Start([]byte(cfg)); err != nil {
			t.Fatalf("start tsubasa core: %v", err)
		}

		aliceConn, err := dialSocks5Echo(t, aliceSocks, echoAddr)
		if err != nil {
			t.Fatalf("dial alice: %v", err)
		}
		defer aliceConn.Close()
		bobConn, err := dialSocks5Echo(t, bobSocks, echoAddr)
		if err != nil {
			t.Fatalf("dial bob: %v", err)
		}
		defer bobConn.Close()

		assertEcho(t, aliceConn, "alice-before")
		assertEcho(t, bobConn, "bob-before")

		// Remove alice in-place: must succeed without dropping bob's live connection.
		handled, err := c.UpdateInboundUsers([]byte(inCfg(bobUser)))
		if !handled || err != nil {
			t.Fatalf("UpdateInboundUsers(tsubasa) = (%v, %v), want (true, nil)", handled, err)
		}
		keep := map[string]struct{}{"bob": {}}
		c.CloseInboundUserSessions("tsubasa-in", keep)
		c.GetInstance().SessionTracker().CloseByInboundUsers("tsubasa-in", keep)

		// Bob's existing stream must stay alive!
		assertEcho(t, bobConn, "bob-still-alive")
		// Alice's existing stream must be cut!
		assertConnClosed(t, aliceConn)

		// KickUserSessions must cut bob's live connection without locking bob out.
		c.KickUserSessions("bob")
		c.GetInstance().SessionTracker().CloseByUser("bob")
		assertConnClosed(t, bobConn)

		// Empty user list without shared password must return handled=false.
		handled, err = c.UpdateInboundUsers([]byte(inCfg("")))
		if handled || err != nil {
			t.Fatalf("UpdateInboundUsers(tsubasa empty) = (%v, %v), want (false, nil)", handled, err)
		}
	})

	t.Run("mieru", func(t *testing.T) {
		inPort := freePort(t)
		aliceSocks := freePort(t)
		bobSocks := freePort(t)

		inCfg := func(users string) string {
			return fmt.Sprintf(`{
				"type": "mieru",
				"tag": "mieru-in",
				"listen": "127.0.0.1",
				"listen_port": %d,
				"transport": "TCP",
				"users": [%s]
			}`, inPort, users)
		}
		aliceUser := `{"name": "alice", "password": "mieru-alice-password"}`
		bobUser := `{"name": "bob", "password": "mieru-bob-password"}`

		cfg := fmt.Sprintf(`{
			"log": {"level": "error"},
			"inbounds": [
				%s,
				{"type": "socks", "tag": "s-alice", "listen": "127.0.0.1", "listen_port": %d},
				{"type": "socks", "tag": "s-bob", "listen": "127.0.0.1", "listen_port": %d}
			],
			"outbounds": [
				{"type": "direct", "tag": "direct"},
				{"type": "mieru", "tag": "out-alice", "server": "127.0.0.1", "server_port": %d, "transport": "TCP", "username": "alice", "password": "mieru-alice-password"},
				{"type": "mieru", "tag": "out-bob", "server": "127.0.0.1", "server_port": %d, "transport": "TCP", "username": "bob", "password": "mieru-bob-password"}
			],
			"route": {
				"rules": [
					{"inbound": ["mieru-in"], "outbound": "direct"},
					{"inbound": ["s-alice"], "outbound": "out-alice"},
					{"inbound": ["s-bob"], "outbound": "out-bob"}
				],
				"final": "direct"
			}
		}`, inCfg(aliceUser+","+bobUser), aliceSocks, bobSocks, inPort, inPort)

		c := NewCore()
		t.Cleanup(func() { _ = c.Stop() })
		if err := c.Start([]byte(cfg)); err != nil {
			t.Fatalf("start mieru core: %v", err)
		}

		aliceConn, err := dialSocks5Echo(t, aliceSocks, echoAddr)
		if err != nil {
			t.Fatalf("dial alice: %v", err)
		}
		defer aliceConn.Close()
		bobConn, err := dialSocks5Echo(t, bobSocks, echoAddr)
		if err != nil {
			t.Fatalf("dial bob: %v", err)
		}
		defer bobConn.Close()

		assertEcho(t, aliceConn, "alice-before")
		assertEcho(t, bobConn, "bob-before")

		// Remove alice in-place: bob's live connection must survive, alice must be cut.
		handled, err := c.UpdateInboundUsers([]byte(inCfg(bobUser)))
		if !handled || err != nil {
			t.Fatalf("UpdateInboundUsers(mieru) = (%v, %v), want (true, nil)", handled, err)
		}
		keep := map[string]struct{}{"bob": {}}
		cut := c.CloseInboundUserSessions("mieru-in", keep)
		c.GetInstance().SessionTracker().CloseByInboundUsers("mieru-in", keep)
		if cut == 0 {
			t.Fatal("expected CloseInboundUserSessions(mieru-in) to cut alice's sessions/underlay")
		}

		assertEcho(t, bobConn, "bob-still-alive")
		assertConnClosed(t, aliceConn)

		// Alice must not be able to open a new stream on the old underlay or a new one.
		if retryConn, dErr := dialSocks5Echo(t, aliceSocks, echoAddr); dErr == nil {
			defer retryConn.Close()
			assertConnClosed(t, retryConn)
		}

		// KickUserSessions must cut bob's session and allow bob to reconnect.
		kicked := c.KickUserSessions("bob")
		c.GetInstance().SessionTracker().CloseByUser("bob")
		if kicked == 0 {
			t.Fatal("expected KickUserSessions(bob) to cut bob's sessions/underlay")
		}
		assertConnClosed(t, bobConn)

		// Empty user list must return handled=false.
		handled, err = c.UpdateInboundUsers([]byte(inCfg("")))
		if handled || err != nil {
			t.Fatalf("UpdateInboundUsers(mieru empty) = (%v, %v), want (false, nil)", handled, err)
		}
	})
}

func BenchmarkTsubasaUpdateInboundUsers(b *testing.B) {
	pc, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		b.Fatal(err)
	}
	port := pc.LocalAddr().(*net.UDPAddr).Port
	_ = pc.Close()

	type tsubasaUser struct {
		Name     string `json:"name"`
		Password string `json:"password"`
	}
	makeUsers := func(n int) []tsubasaUser {
		users := make([]tsubasaUser, n)
		for i := range users {
			users[i] = tsubasaUser{
				Name:     fmt.Sprintf("user-%02d", i),
				Password: fmt.Sprintf("tsubasa-bench-secret-password-%02d", i),
			}
		}
		return users
	}
	marshalInbound := func(users []tsubasaUser) []byte {
		raw, err := json.Marshal(map[string]any{
			"type":        "tsubasa",
			"tag":         "tsubasa-in",
			"listen":      "127.0.0.1",
			"listen_port": port,
			"transport":   "udp",
			"obfs":        true,
			"users":       users,
		})
		if err != nil {
			b.Fatal(err)
		}
		return raw
	}

	users30 := makeUsers(30)
	raw30 := marshalInbound(users30)

	fullCfg := fmt.Sprintf(`{"log":{"level":"error"},"inbounds":[%s]}`, string(raw30))
	c := NewCore()
	defer func() { _ = c.Stop() }()
	if err := c.Start([]byte(fullCfg)); err != nil {
		b.Fatalf("start: %v", err)
	}

	b.Run("cached_30", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			handled, err := c.UpdateInboundUsers(raw30)
			if !handled || err != nil {
				b.Fatalf("UpdateInboundUsers(30): handled=%v err=%v", handled, err)
			}
		}
	})

	b.Run("rotate_1_of_30", func(b *testing.B) {
		rotated := make([]tsubasaUser, len(users30))
		copy(rotated, users30)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			rotated[29].Password = fmt.Sprintf("tsubasa-rotated-password-%d", i)
			raw := marshalInbound(rotated)
			handled, err := c.UpdateInboundUsers(raw)
			if !handled || err != nil {
				b.Fatalf("UpdateInboundUsers(rotate 1/30): handled=%v err=%v", handled, err)
			}
		}
	})
}
