package tsubasa

import (
	"errors"
	"io"
	"net"
	"sync"
	"time"

	"github.com/sagernet/sing-box/third_party/tsubasa/relay"
	"github.com/sagernet/sing/common/buf"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

// streamConn wraps a tsubasa TCP stream so LocalAddr/RemoteAddr return valid
// network addresses and Close triggers session untracking once.
type streamConn struct {
	net.Conn
	remoteAddr net.Addr
	closeOnce  sync.Once
	onClose    func()
}

var _ N.WriteCloser = (*streamConn)(nil)

func newStreamConn(conn net.Conn, remote M.Socksaddr, onClose func()) *streamConn {
	var remoteAddr net.Addr = &net.TCPAddr{IP: net.IPv4zero}
	if remote.IsValid() {
		if remote.IsDomain() {
			remoteAddr = remote
		} else {
			remoteAddr = remote.TCPAddr()
		}
	}
	return &streamConn{
		Conn:       conn,
		remoteAddr: remoteAddr,
		onClose:    onClose,
	}
}

func (c *streamConn) LocalAddr() net.Addr {
	return &net.TCPAddr{IP: net.IPv4zero}
}

func (c *streamConn) RemoteAddr() net.Addr {
	return c.remoteAddr
}

func (c *streamConn) Close() error {
	err := c.Conn.Close()
	if c.onClose != nil {
		c.closeOnce.Do(c.onClose)
	}
	return err
}

func (c *streamConn) CloseWrite() error {
	if cw, ok := c.Conn.(N.WriteCloser); ok {
		return cw.CloseWrite()
	}
	return nil
}

// inboundPacketConn adapts a server-side relay.DatagramFlow targeting one
// fixed destination to N.PacketConn for router.RoutePacketConnectionEx.
type inboundPacketConn struct {
	flow        relay.DatagramFlow
	destination M.Socksaddr
	closeOnce   sync.Once
	onClose     func()
}

var _ N.PacketConn = (*inboundPacketConn)(nil)

func newInboundPacketConn(flow relay.DatagramFlow, destination M.Socksaddr, onClose func()) *inboundPacketConn {
	return &inboundPacketConn{
		flow:        flow,
		destination: destination.Unwrap(),
		onClose:     onClose,
	}
}

func (c *inboundPacketConn) ReadPacket(buffer *buf.Buffer) (M.Socksaddr, error) {
	pkt, err := c.flow.ReadDatagram()
	if err != nil {
		return M.Socksaddr{}, err
	}
	if len(pkt) > buffer.FreeLen() {
		return M.Socksaddr{}, io.ErrShortBuffer
	}
	if _, err = buffer.Write(pkt); err != nil {
		return M.Socksaddr{}, err
	}
	return c.destination, nil
}

func (c *inboundPacketConn) WritePacket(buffer *buf.Buffer, _ M.Socksaddr) error {
	defer buffer.Release()
	err := c.flow.SendDatagram(buffer.Bytes())
	if errors.Is(err, relay.ErrDatagramTooLarge) {
		return nil
	}
	return err
}

func (c *inboundPacketConn) Close() error {
	err := c.flow.Close()
	if c.onClose != nil {
		c.closeOnce.Do(c.onClose)
	}
	return err
}

func (c *inboundPacketConn) LocalAddr() net.Addr {
	return &net.UDPAddr{IP: net.IPv4zero}
}

func (c *inboundPacketConn) SetDeadline(t time.Time) error {
	return c.flow.SetReadDeadline(t)
}

func (c *inboundPacketConn) SetReadDeadline(t time.Time) error {
	return c.flow.SetReadDeadline(t)
}

func (c *inboundPacketConn) SetWriteDeadline(time.Time) error {
	return nil
}
