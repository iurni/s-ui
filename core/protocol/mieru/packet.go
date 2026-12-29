package mieru

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sagernet/sing/common"
	"github.com/sagernet/sing/common/buf"
	"github.com/sagernet/sing/common/bufio/deadline"
	E "github.com/sagernet/sing/common/exceptions"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"

	mieruconstant "github.com/enfein/mieru/v3/apis/constant"
)

const (
	mieruStreamReadBufferSize = 64 * 1024
	mieruPacketReadBufferSize = 32 * 1024

	mieruPacketPrefix    = 0x00
	mieruPacketSuffix    = 0xff
	mieruFrameHeaderLen  = 3 // 0x00 + uint16 big-endian frame length
	mieruFrameTrailerLen = 1 // 0xff
	mieruSocks5HeaderLen = 3 // RSV (2 bytes) + FRAG (1 byte)
	mieruMaxFrameLen     = 65535
)

func isUnsupportedDeadlineErr(err error) bool {
	return errors.Is(err, os.ErrInvalid) || errors.Is(err, errors.ErrUnsupported)
}

func deadlineToUnixNano(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	ns := t.UnixNano()
	if ns == 0 {
		return 1
	}
	return ns
}

type readerFunc func(p []byte) (int, error)

func (f readerFunc) Read(p []byte) (int, error) {
	return f(p)
}

// mieruBufferedConn wraps a TCP underlay net.Conn with a 64 KiB read buffer
// and lazy read-deadline propagation.
type mieruBufferedConn struct {
	net.Conn
	readConn     net.Conn
	needDeadline bool
	reader       *bufio.Reader

	dead             atomic.Bool
	deadlineUnixNano atomic.Int64
	deadlineMu       sync.Mutex
	reading          bool
	pendingDeadline  time.Time
	appliedDeadline  time.Time
	hasApplied       bool
}

func newMieruBufferedConn(conn net.Conn) net.Conn {
	needDeadline := deadline.NeedAdditionalReadDeadline(conn)
	readConn := conn
	if needDeadline {
		readConn = deadline.NewConn(conn)
	}
	c := &mieruBufferedConn{
		Conn:         conn,
		readConn:     readConn,
		needDeadline: needDeadline,
	}
	c.reader = bufio.NewReaderSize(readerFunc(c.rawRead), mieruStreamReadBufferSize)
	return c
}

func (c *mieruBufferedConn) Read(p []byte) (int, error) {
	if c.dead.Load() {
		return 0, net.ErrClosed
	}
	if dl := c.deadlineUnixNano.Load(); dl != 0 && time.Now().UnixNano() >= dl {
		return 0, os.ErrDeadlineExceeded
	}
	return c.reader.Read(p)
}

func (c *mieruBufferedConn) rawRead(p []byte) (int, error) {
	c.deadlineMu.Lock()
	if c.dead.Load() {
		c.deadlineMu.Unlock()
		return 0, net.ErrClosed
	}
	if dl := c.deadlineUnixNano.Load(); dl != 0 && time.Now().UnixNano() >= dl {
		c.deadlineMu.Unlock()
		return 0, os.ErrDeadlineExceeded
	}
	if !c.hasApplied || !c.pendingDeadline.Equal(c.appliedDeadline) {
		dl := c.pendingDeadline
		if err := c.readConn.SetReadDeadline(dl); err != nil {
			if !isUnsupportedDeadlineErr(err) {
				c.deadlineMu.Unlock()
				return 0, err
			}
			if c.readConn == c.Conn {
				c.readConn = deadline.NewConn(c.Conn)
				c.needDeadline = true
				_ = c.readConn.SetReadDeadline(dl)
				c.appliedDeadline = dl
				c.hasApplied = true
			}
		} else {
			c.appliedDeadline = dl
			c.hasApplied = true
		}
	}
	readConn := c.readConn
	c.reading = true
	c.deadlineMu.Unlock()

	n, err := readConn.Read(p)

	c.deadlineMu.Lock()
	c.reading = false
	c.deadlineMu.Unlock()
	if err != nil && E.IsTimeout(err) {
		return n, os.ErrDeadlineExceeded
	}
	return n, err
}

func (c *mieruBufferedConn) SetReadDeadline(t time.Time) error {
	expired := !t.IsZero() && !t.After(time.Now())
	c.deadlineMu.Lock()
	if c.dead.Load() {
		c.deadlineMu.Unlock()
		return nil
	}
	c.deadlineUnixNano.Store(deadlineToUnixNano(t))
	c.pendingDeadline = t
	if c.reading || expired {
		err := c.readConn.SetReadDeadline(t)
		if err == nil {
			c.appliedDeadline = t
			c.hasApplied = true
		} else if isUnsupportedDeadlineErr(err) {
			err = nil
		}
		c.deadlineMu.Unlock()
		return err
	}
	c.deadlineMu.Unlock()
	return nil
}

func (c *mieruBufferedConn) SetDeadline(t time.Time) error {
	expired := !t.IsZero() && !t.After(time.Now())
	c.deadlineMu.Lock()
	if expired {
		c.dead.Store(true)
	}
	c.deadlineUnixNano.Store(deadlineToUnixNano(t))
	c.pendingDeadline = t
	var err error
	unsupported := false
	if c.readConn != c.Conn {
		_ = c.readConn.SetReadDeadline(t)
		err = c.Conn.SetWriteDeadline(t)
		if isUnsupportedDeadlineErr(err) {
			unsupported = true
			err = nil
		}
		if err == nil {
			c.appliedDeadline = t
			c.hasApplied = true
		}
	} else {
		err = c.Conn.SetDeadline(t)
		if err == nil {
			c.appliedDeadline = t
			c.hasApplied = true
		} else if isUnsupportedDeadlineErr(err) {
			unsupported = true
			err = nil
		}
	}
	needClose := expired && (unsupported || c.needDeadline || deadline.NeedAdditionalReadDeadline(c.Conn))
	c.deadlineMu.Unlock()
	if needClose {
		_ = c.Conn.Close()
	}
	return err
}

func (c *mieruBufferedConn) Close() error {
	c.dead.Store(true)
	err := c.Conn.Close()
	c.deadlineMu.Lock()
	readConn := c.readConn
	c.deadlineMu.Unlock()
	if readConn != c.Conn {
		_ = readConn.SetReadDeadline(time.Time{})
	}
	return err
}

func (c *mieruBufferedConn) Upstream() any {
	return c.Conn
}

// mieruPacketConn implements N.NetPacketConn directly over a mieru UDP-over-stream
// session using the PacketOverStreamTunnel + SOCKS5 UDP associate wire format.
type mieruPacketConn struct {
	net.Conn
	reader *bufio.Reader

	partialHeader    [mieruFrameHeaderLen]byte
	partialHeaderLen int
	partialBody      []byte
}

var (
	_ N.NetPacketConn  = (*mieruPacketConn)(nil)
	_ N.FrontHeadroom  = (*mieruPacketConn)(nil)
	_ N.RearHeadroom   = (*mieruPacketConn)(nil)
	_ N.ReaderOverhead = (*mieruPacketConn)(nil)
)

func newMieruPacketConn(conn net.Conn) *mieruPacketConn {
	return &mieruPacketConn{
		Conn:   conn,
		reader: bufio.NewReaderSize(conn, mieruPacketReadBufferSize),
	}
}

func (c *mieruPacketConn) FrontHeadroom() int {
	return mieruFrameHeaderLen + mieruSocks5HeaderLen + M.MaxSocksaddrLength
}

func (c *mieruPacketConn) RearHeadroom() int {
	return mieruFrameTrailerLen
}

func (c *mieruPacketConn) ReaderOverhead() int {
	return mieruSocks5HeaderLen + M.MaxSocksaddrLength + mieruFrameTrailerLen
}

func (c *mieruPacketConn) ReadPacket(buffer *buf.Buffer) (destination M.Socksaddr, err error) {
	for c.partialHeaderLen < mieruFrameHeaderLen {
		var n int
		n, err = c.reader.Read(c.partialHeader[c.partialHeaderLen:])
		c.partialHeaderLen += n
		if c.partialHeaderLen == mieruFrameHeaderLen {
			break
		}
		if err != nil {
			if errors.Is(err, io.EOF) && c.partialHeaderLen > 0 {
				return M.Socksaddr{}, io.ErrUnexpectedEOF
			}
			return M.Socksaddr{}, err
		}
	}
	if c.partialHeader[0] != mieruPacketPrefix {
		return M.Socksaddr{}, fmt.Errorf("packet prefix 0x%x is not 0x00", c.partialHeader[0])
	}
	frameLen := int(binary.BigEndian.Uint16(c.partialHeader[1:]))
	totalLen := frameLen + mieruFrameTrailerLen

	if c.partialBody != nil {
		for len(c.partialBody) < totalLen {
			var n int
			n, err = c.reader.Read(c.partialBody[len(c.partialBody):totalLen])
			c.partialBody = c.partialBody[:len(c.partialBody)+n]
			if len(c.partialBody) == totalLen {
				break
			}
			if err != nil {
				if errors.Is(err, io.EOF) {
					return M.Socksaddr{}, io.ErrUnexpectedEOF
				}
				return M.Socksaddr{}, err
			}
		}
		raw := c.partialBody
		c.partialBody = nil
		c.partialHeaderLen = 0
		if raw[frameLen] != mieruPacketSuffix {
			return M.Socksaddr{}, fmt.Errorf("packet suffix 0x%x is not 0xff", raw[frameLen])
		}
		return copyParsedMieruUDPPayload(buffer, buf.As(raw[:frameLen]))
	}

	if totalLen <= buffer.FreeLen() {
		raw := buffer.FreeBytes()[:totalLen]
		read := 0
		for read < totalLen {
			var n int
			n, err = c.reader.Read(raw[read:])
			read += n
			if read == totalLen {
				break
			}
			if err != nil {
				if errors.Is(err, io.EOF) {
					return M.Socksaddr{}, io.ErrUnexpectedEOF
				}
				if E.IsTimeout(err) && read > 0 {
					c.partialBody = make([]byte, read, totalLen)
					copy(c.partialBody, raw[:read])
				}
				return M.Socksaddr{}, err
			}
		}
		c.partialHeaderLen = 0
		if raw[frameLen] != mieruPacketSuffix {
			return M.Socksaddr{}, fmt.Errorf("packet suffix 0x%x is not 0xff", raw[frameLen])
		}
		buffer.Truncate(frameLen)
		return parseMieruSocks5UDPHeader(buffer)
	}

	tmp := buf.NewSize(totalLen)
	defer tmp.Release()
	raw := tmp.Extend(totalLen)
	read := 0
	for read < totalLen {
		var n int
		n, err = c.reader.Read(raw[read:])
		read += n
		if read == totalLen {
			break
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				return M.Socksaddr{}, io.ErrUnexpectedEOF
			}
			if E.IsTimeout(err) && read > 0 {
				c.partialBody = make([]byte, read, totalLen)
				copy(c.partialBody, raw[:read])
			}
			return M.Socksaddr{}, err
		}
	}
	c.partialHeaderLen = 0
	if raw[frameLen] != mieruPacketSuffix {
		return M.Socksaddr{}, fmt.Errorf("packet suffix 0x%x is not 0xff", raw[frameLen])
	}
	tmp.Truncate(frameLen)
	return copyParsedMieruUDPPayload(buffer, tmp)
}

func copyParsedMieruUDPPayload(dst, src *buf.Buffer) (M.Socksaddr, error) {
	destination, err := parseMieruSocks5UDPHeader(src)
	if err != nil {
		return M.Socksaddr{}, err
	}
	if src.Len() > dst.FreeLen() {
		return M.Socksaddr{}, io.ErrShortBuffer
	}
	if _, err = dst.Write(src.Bytes()); err != nil {
		return M.Socksaddr{}, err
	}
	return destination, nil
}

func parseMieruSocks5UDPHeader(buffer *buf.Buffer) (M.Socksaddr, error) {
	b := buffer.Bytes()
	if len(b) < mieruSocks5HeaderLen+1 {
		return M.Socksaddr{}, fmt.Errorf("packet size %d is too short to hold UDP associate header", len(b))
	}
	if b[0] != 0x00 || b[1] != 0x00 {
		return M.Socksaddr{}, E.New("invalid UDP header")
	}
	if b[2] != 0x00 {
		return M.Socksaddr{}, E.New("UDP fragment is not supported")
	}
	switch b[3] {
	case mieruconstant.Socks5IPv4Address:
		const headerLen = mieruSocks5HeaderLen + 1 + 4 + 2
		if len(b) < headerLen {
			return M.Socksaddr{}, io.ErrUnexpectedEOF
		}
		dest := M.Socksaddr{
			Addr: netip.AddrFrom4([4]byte(b[4:8])),
			Port: binary.BigEndian.Uint16(b[8:10]),
		}
		buffer.Advance(headerLen)
		return dest, nil
	case mieruconstant.Socks5IPv6Address:
		const headerLen = mieruSocks5HeaderLen + 1 + 16 + 2
		if len(b) < headerLen {
			return M.Socksaddr{}, io.ErrUnexpectedEOF
		}
		dest := M.Socksaddr{
			Addr: netip.AddrFrom16([16]byte(b[4:20])).Unmap(),
			Port: binary.BigEndian.Uint16(b[20:22]),
		}
		buffer.Advance(headerLen)
		return dest, nil
	case mieruconstant.Socks5FQDNAddress:
		if len(b) < mieruSocks5HeaderLen+2 {
			return M.Socksaddr{}, io.ErrUnexpectedEOF
		}
		fqdnLen := int(b[4])
		headerLen := mieruSocks5HeaderLen + 2 + fqdnLen + 2
		if len(b) < headerLen {
			return M.Socksaddr{}, io.ErrUnexpectedEOF
		}
		if fqdnLen == 0 {
			return M.Socksaddr{}, E.New("empty socks5 UDP domain name")
		}
		port := binary.BigEndian.Uint16(b[5+fqdnLen : headerLen])
		dest := M.ParseSocksaddrHostPort(string(b[5:5+fqdnLen]), port).Unwrap()
		if !dest.IsValid() {
			return M.Socksaddr{}, E.New("invalid socks5 UDP destination")
		}
		buffer.Advance(headerLen)
		return dest, nil
	default:
		return M.Socksaddr{}, fmt.Errorf("unsupported socks5 UDP address type: %d", b[3])
	}
}

func (c *mieruPacketConn) WritePacket(buffer *buf.Buffer, destination M.Socksaddr) error {
	destination = destination.Unwrap()
	if !destination.IsValid() {
		buffer.Release()
		return E.New("invalid destination")
	}
	if destination.IsDomain() && len(destination.Fqdn) > 255 {
		buffer.Release()
		return fmt.Errorf("destination domain name exceeds 255 bytes")
	}
	socksHeaderLen := mieruSocks5HeaderLen + socks5AddrPortLen(destination)
	frameLen := socksHeaderLen + buffer.Len()
	if frameLen > mieruMaxFrameLen {
		buffer.Release()
		return fmt.Errorf("packet length %d is larger than maximum length %d", frameLen, mieruMaxFrameLen)
	}
	frameFrontLen := mieruFrameHeaderLen + socksHeaderLen

	buffer = N.ReadWaitOptions{FrontHeadroom: frameFrontLen, RearHeadroom: mieruFrameTrailerLen}.Copy(buffer)
	defer buffer.Release()

	writeSocks5UDPFrameHeader(buffer.ExtendHeader(frameFrontLen), frameLen, destination)
	common.Must(buffer.WriteByte(mieruPacketSuffix))
	_, err := c.Conn.Write(buffer.Bytes())
	return err
}

func (c *mieruPacketConn) ReadFrom(p []byte) (n int, addr net.Addr, err error) {
	buffer := buf.With(p)
	destination, err := c.ReadPacket(buffer)
	if err != nil {
		return 0, nil, err
	}
	n = buffer.Len()
	if buffer.Start() > 0 {
		copy(p, buffer.Bytes())
	}
	if destination.IsDomain() {
		addr = destination
	} else {
		addr = destination.UDPAddr()
	}
	return n, addr, nil
}

func (c *mieruPacketConn) WriteTo(p []byte, addr net.Addr) (n int, err error) {
	destination := M.SocksaddrFromNet(addr).Unwrap()
	if !destination.IsValid() {
		return 0, E.New("invalid destination")
	}
	if destination.IsDomain() && len(destination.Fqdn) > 255 {
		return 0, fmt.Errorf("destination domain name exceeds 255 bytes")
	}
	socksHeaderLen := mieruSocks5HeaderLen + socks5AddrPortLen(destination)
	frameLen := socksHeaderLen + len(p)
	if frameLen > mieruMaxFrameLen {
		return 0, fmt.Errorf("packet length %d is larger than maximum length %d", frameLen, mieruMaxFrameLen)
	}
	frontLen := mieruFrameHeaderLen + socksHeaderLen
	buffer := buf.NewSize(frontLen + len(p) + mieruFrameTrailerLen)
	buffer.Resize(frontLen, 0)
	common.Must1(buffer.Write(p))
	if err = c.WritePacket(buffer, destination); err != nil {
		return 0, err
	}
	return len(p), nil
}

func (c *mieruPacketConn) NeedAdditionalReadDeadline() bool {
	return true
}
