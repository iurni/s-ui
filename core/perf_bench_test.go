package core

import (
	"fmt"
	"io"
	"net"
	"net/netip"
	"testing"
	"time"

	"github.com/alireza0/s-ui/core/usersession"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/route"
)

type benchFakeConn struct {
	local, remote net.Addr
}

func (c *benchFakeConn) Read(b []byte) (int, error)         { return 0, io.EOF }
func (c *benchFakeConn) Write(b []byte) (int, error)        { return len(b), nil }
func (c *benchFakeConn) Close() error                       { return nil }
func (c *benchFakeConn) LocalAddr() net.Addr                { return c.local }
func (c *benchFakeConn) RemoteAddr() net.Addr               { return c.remote }
func (c *benchFakeConn) SetDeadline(t time.Time) error      { return nil }
func (c *benchFakeConn) SetReadDeadline(t time.Time) error  { return nil }
func (c *benchFakeConn) SetWriteDeadline(t time.Time) error { return nil }

func BenchmarkSessionTrackerRoutedConn(b *testing.B) {
	tracker := NewSessionTracker()
	users := make([]string, 200)
	for i := range users {
		users[i] = fmt.Sprintf("user-%03d", i)
	}
	payload := make([]byte, 512)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		u := users[i%len(users)]
		c := &benchFakeConn{}
		meta := adapter.InboundContext{
			Inbound:       "in-1",
			User:          u,
			RouteOutbound: "out-direct",
		}
		ctx, entered, ok := tracker.enterConnection(b.Context(), c, meta)
		if !ok {
			b.Fatal("enterConnection failed")
		}
		routed := tracker.RoutedConnection(ctx, entered, meta, nil, nil)
		_, _ = routed.Write(payload)
		_ = routed.Close()
	}
}

func BenchmarkSessionTrackerGetStatsWithSamples(b *testing.B) {
	tracker := NewSessionTracker()
	// Populate 200 users x 4 inbounds x 3 outbounds = 2,400 route entries.
	conns := make([]net.Conn, 0, 200*4*3)
	for u := 0; u < 200; u++ {
		user := fmt.Sprintf("user-%03d", u)
		for inIdx := 0; inIdx < 4; inIdx++ {
			inTag := fmt.Sprintf("in-%d", inIdx)
			for outIdx := 0; outIdx < 3; outIdx++ {
				meta := adapter.InboundContext{
					Inbound:       inTag,
					User:          user,
					RouteOutbound: fmt.Sprintf("out-%d", outIdx),
				}
				c := tracker.RoutedConnection(b.Context(), &benchFakeConn{}, meta, nil, nil)
				conns = append(conns, c)
			}
		}
	}
	defer func() {
		for _, c := range conns {
			_ = c.Close()
		}
	}()
	payload := make([]byte, 64)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for j := 0; j < len(conns); j += 12 {
			_, _ = conns[j].Write(payload)
		}
		_ = tracker.GetStatsWithSamples()
	}
}

func BenchmarkDialedLookup1000OpenConns(b *testing.B) {
	rec := &dialRecorder{
		ConnectionManager: route.NewConnectionManager(b.Context(), log.NewNOPFactory().Logger()),
	}
	conns := make([]net.Conn, 0, 1000)
	for i := 0; i < 1000; i++ {
		fc := &benchFakeConn{
			local:  net.TCPAddrFromAddrPort(netip.AddrPortFrom(netip.AddrFrom4([4]byte{10, 0, byte(i >> 8), byte(i)}), uint16(20000+i))),
			remote: net.TCPAddrFromAddrPort(netip.AddrPortFrom(netip.AddrFrom4([4]byte{93, 184, 216, 34}), 443)),
		}
		conns = append(conns, rec.TrackConn(fc))
	}
	defer func() {
		for _, c := range conns {
			_ = c.Close()
		}
	}()
	targetPeer := "10.0.1.244:20500"
	targetLocal := "93.184.216.34:443"
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if !Dialed(targetPeer, targetLocal) {
			b.Fatal("expected Dialed == true")
		}
	}
}

type noopCloser struct{}

func (noopCloser) Close() error { return nil }

func BenchmarkCloseAll200Conns(b *testing.B) {
	closers := make([]io.Closer, 200)
	for i := range closers {
		closers[i] = noopCloser{}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		usersession.CloseAll(closers, nil)
	}
}
