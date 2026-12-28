package core

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"testing"
	"time"

	"github.com/sagernet/sing-box/adapter"
)

func collectSamples(t *testing.T, tracker *SessionTracker, want map[string]int64) map[string]int64 {
	t.Helper()
	got := map[string]int64{}
	drain := func() bool {
		drained := tracker.GetStatsWithSamples()
		for _, sample := range drained.UserSamples {
			base := sample.User + "/" + sample.Inbound + "/" + sample.Outbound
			if sample.Up > 0 {
				got[base+"/up"] += sample.Up
			}
			if sample.Down > 0 {
				got[base+"/down"] += sample.Down
			}
		}
		for key, traffic := range want {
			if got[key] < traffic {
				return false
			}
		}
		return true
	}
	deadline := time.Now().Add(5 * time.Second)
	for !drain() && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	time.Sleep(50 * time.Millisecond)
	drain()
	return got
}

func TestGetStatsWithSamplesRoutedAndHijackedDNS(t *testing.T) {
	tracker, port := startTrackedSocks(t)

	echo, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer echo.Close()
	go func() {
		if peer, err := echo.Accept(); err == nil {
			defer peer.Close()
			_, _ = io.Copy(peer, peer)
		}
	}()

	// 1. Routed TCP traffic -> outbound "direct".
	routedConn, _ := socksRequest(t, port, 1, echo.Addr().(*net.TCPAddr))
	payload := make([]byte, 2048)
	if _, err := routedConn.Write(payload); err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadFull(routedConn, payload); err != nil {
		t.Fatal(err)
	}

	// 2. Unrouted hijack-dns TCP traffic -> outbound "".
	dnsConn, _ := socksRequest(t, port, 1, hijackedAddress)
	query := append(binary.BigEndian.AppendUint16(nil, uint16(len(trackedQuery))), trackedQuery...)
	if _, err := dnsConn.Write(query); err != nil {
		t.Fatal(err)
	}
	answerLen := make([]byte, 2)
	if _, err := io.ReadFull(dnsConn, answerLen); err != nil {
		t.Fatalf("no answer from hijack-dns: %v", err)
	}
	answer := make([]byte, binary.BigEndian.Uint16(answerLen))
	if _, err := io.ReadFull(dnsConn, answer); err != nil {
		t.Fatalf("short answer from hijack-dns: %v", err)
	}

	want := map[string]int64{
		"alice/in/direct/up":   2048,
		"alice/in/direct/down": 2048,
		"alice/in//up":         int64(len(query)),
		"alice/in//down":       int64(2 + len(answer)),
	}
	got := collectSamples(t, tracker, want)
	for key, expected := range want {
		if got[key] != expected {
			t.Errorf("sample %s = %d, want %d (all: %v)", key, got[key], expected, got)
		}
	}
}

func TestGetStatsWithSamplesSelectorResolvesLeafOutbound(t *testing.T) {
	echo, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer echo.Close()
	go func() {
		if peer, err := echo.Accept(); err == nil {
			defer peer.Close()
			_, _ = io.Copy(peer, peer)
		}
	}()

	port := freePort(t)
	cfg := fmt.Sprintf(`{
		"log": {"level": "error"},
		"inbounds": [
			{"type":"socks","tag":"in-sel","listen":"127.0.0.1","listen_port":%d,
			 "users":[{"username":"alice","password":"secret"}]}
		],
		"outbounds": [
			{"type":"selector","tag":"auto-grp","outbounds":["leaf-direct"],"default":"leaf-direct"},
			{"type":"direct","tag":"leaf-direct"}
		],
		"route": {"final": "auto-grp"}
	}`, port)

	c := NewCore()
	t.Cleanup(func() { _ = c.Stop() })
	if err := c.Start([]byte(cfg)); err != nil {
		t.Fatalf("start: %v", err)
	}

	conn, _ := socksRequest(t, port, 1, echo.Addr().(*net.TCPAddr))
	payload := make([]byte, 3000)
	if _, err := conn.Write(payload); err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadFull(conn, payload); err != nil {
		t.Fatal(err)
	}

	tracker := c.GetInstance().SessionTracker()
	want := map[string]int64{
		"alice/in-sel/leaf-direct/up":   3000,
		"alice/in-sel/leaf-direct/down": 3000,
	}
	got := collectSamples(t, tracker, want)
	for key, expected := range want {
		if got[key] != expected {
			t.Errorf("sample %s = %d, want %d (all: %v)", key, got[key], expected, got)
		}
	}
}

func TestGetStatsWithSamplesDetourSameUserNoDoubleCount(t *testing.T) {
	echo, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer echo.Close()
	go func() {
		if peer, err := echo.Accept(); err == nil {
			defer peer.Close()
			_, _ = io.Copy(peer, peer)
		}
	}()

	outerPort := freePort(t)
	c := NewCore()
	t.Cleanup(func() { _ = c.Stop() })
	cfg := fmt.Sprintf(`{
		"log":{"level":"error"},
		"inbounds":[
			{"type":"vless","tag":"inner","listen":"127.0.0.1","listen_port":%d,
				"users":[{"name":"bob","uuid":"22222222-2222-2222-2222-222222222222"}]},
			{"type":"vless","tag":"outer","listen":"127.0.0.1","listen_port":%d,"detour":"inner",
				"users":[{"name":"bob","uuid":"11111111-1111-1111-1111-111111111111"}]}
		],
		"outbounds":[{"type":"direct","tag":"leaf-out"}],
		"route":{"final":"leaf-out"}
	}`, freePort(t), outerPort)
	if err := c.Start([]byte(cfg)); err != nil {
		t.Fatalf("start: %v", err)
	}

	conn, err := net.Dial("tcp", fmt.Sprint("127.0.0.1:", outerPort))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))

	var request []byte
	for _, uuidByte := range []byte{0x11, 0x22} {
		request = append(append(request, 0), bytes.Repeat([]byte{uuidByte}, 16)...)
		request = binary.BigEndian.AppendUint16(append(request, 0, 1), uint16(echo.Addr().(*net.TCPAddr).Port))
		request = append(request, 1, 127, 0, 0, 1)
	}
	if _, err := conn.Write(append(request, make([]byte, 5000)...)); err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadFull(conn, make([]byte, 2+2+5000)); err != nil {
		t.Fatalf("no echo: %v", err)
	}
	time.Sleep(80 * time.Millisecond)

	tracker := c.GetInstance().SessionTracker()
	drained := tracker.GetStatsWithSamples()
	var routedTotal, allTotal int64
	for _, s := range drained.UserSamples {
		if s.User != "bob" {
			continue
		}
		if s.Inbound != "outer" {
			t.Errorf("detoured same-user sample attributed to inbound %q, want outer", s.Inbound)
		}
		allTotal += s.Up + s.Down
		if s.Outbound == "leaf-out" {
			routedTotal += s.Up + s.Down
		}
	}
	if routedTotal != 10000 {
		t.Errorf("routed leaf-out total = %d, want 10000", routedTotal)
	}
	if allTotal < 10000 || allTotal > 10100 {
		t.Errorf("total bob samples = %d, want ~10000 without double-counting", allTotal)
	}
}

func TestGetStatsWithSamplesBoundsSkewAcrossCycles(t *testing.T) {
	tracker := NewSessionTracker()
	c1, s1 := net.Pipe()
	defer c1.Close()
	defer s1.Close()

	// Simulate sniff reading 517 bytes on enterConnection before RoutedConnection runs.
	ctx, entered, ok := tracker.enterConnection(t.Context(), s1, adapter.InboundContext{
		Inbound: "in",
		User:    "alice",
	})
	if !ok {
		t.Fatal("enterConnection refused")
	}
	go func() {
		_, _ = c1.Write(make([]byte, 517))
	}()
	if _, err := io.ReadFull(entered, make([]byte, 517)); err != nil {
		t.Fatal(err)
	}

	// Cycle 1 drains right after sniff (before routeSession).
	cycle1 := tracker.GetStatsWithSamples()
	var totalUp int64
	for _, s := range cycle1.UserSamples {
		totalUp += s.Up
	}
	if totalUp != 517 {
		t.Fatalf("cycle 1 up = %d, want 517", totalUp)
	}

	// Now RoutedConnection wraps a replay buffer containing the 517 bytes + 1000 fresh bytes.
	c2, s2 := net.Pipe()
	defer c2.Close()
	defer s2.Close()
	routed := tracker.RoutedConnection(ctx, s2, adapter.InboundContext{
		Inbound:       "in",
		User:          "alice",
		RouteOutbound: "out",
	}, nil, nil)
	go func() {
		// 517 replayed bytes only hit routed, then 1000 fresh bytes hit both entered and routed.
		_, _ = c2.Write(make([]byte, 517+1000))
		_, _ = c1.Write(make([]byte, 1000))
	}()
	if _, err := io.ReadFull(routed, make([]byte, 517+1000)); err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadFull(entered, make([]byte, 1000)); err != nil {
		t.Fatal(err)
	}

	cycle2 := tracker.GetStatsWithSamples()
	var cycle2Up int64
	for _, s := range cycle2.UserSamples {
		cycle2Up += s.Up
	}
	if cycle2Up != 1000 {
		t.Fatalf("cycle 2 up = %d, want 1000 (trimmed duplicate 517)", cycle2Up)
	}
	if totalUp+cycle2Up != 1517 {
		t.Fatalf("total across cycles = %d, want 1517", totalUp+cycle2Up)
	}
}
