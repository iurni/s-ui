package mieru

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"os"
	"sync"
	"time"

	"github.com/sagernet/sing/common/buf"
	"github.com/sagernet/sing/common/bufio/deadline"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"

	mierucommon "github.com/enfein/mieru/v3/apis/common"
	mieruconstant "github.com/enfein/mieru/v3/apis/constant"
	mierulog "github.com/enfein/mieru/v3/pkg/log"
	mierustderror "github.com/enfein/mieru/v3/pkg/stderror"
)

const defaultHandshakeTimeout = 10 * time.Second

var disableMieruLogOnce sync.Once

// disableMieruLogging suppresses mieru's global package logger, matching what
// github.com/enfein/mieru/v3/apis/{client,server} do in their constructors.
func disableMieruLogging() {
	disableMieruLogOnce.Do(func() {
		mierulog.SetFormatter(&mierulog.NilFormatter{})
	})
}

func translateMieruError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, mierustderror.ErrTimeout) {
		return os.ErrDeadlineExceeded
	}
	return err
}

// mieruSessionConn adapts a mieru *protocol.Session (net.Conn) to sing-box's
// native net.Conn / N.ExtendedConn contract:
//   - preserves persistent SetReadDeadline / SetWriteDeadline across calls
//     (mieru Session clears its internal deadline on every Read/Write)
//   - translates mieru's stderror.ErrTimeout into os.ErrDeadlineExceeded so
//     sing-box sniffing, kickWriteHandshake, and E.IsTimeout work reliably
//   - notifies an onClose hook once for session untracking
type mieruSessionConn struct {
	net.Conn
	readDeadlineMu  sync.Mutex
	readDeadline    time.Time
	writeDeadlineMu sync.Mutex
	writeDeadline   time.Time
	closeOnce       sync.Once
	onClose         func()
}

var (
	_ N.ExtendedConn               = (*mieruSessionConn)(nil)
	_ deadline.WithoutReadDeadline = (*mieruSessionConn)(nil)
	_ mierucommon.UserContext      = (*mieruSessionConn)(nil)
)

func newMieruSessionConn(conn net.Conn, onClose func()) *mieruSessionConn {
	return &mieruSessionConn{
		Conn:    conn,
		onClose: onClose,
	}
}

func (c *mieruSessionConn) Read(p []byte) (int, error) {
	c.readDeadlineMu.Lock()
	dl := c.readDeadline
	if !dl.IsZero() && !time.Now().Before(dl) {
		c.readDeadlineMu.Unlock()
		return 0, os.ErrDeadlineExceeded
	}
	_ = c.Conn.SetReadDeadline(dl)
	c.readDeadlineMu.Unlock()

	n, err := c.Conn.Read(p)
	return n, translateMieruError(err)
}

func (c *mieruSessionConn) Write(p []byte) (int, error) {
	c.writeDeadlineMu.Lock()
	dl := c.writeDeadline
	if !dl.IsZero() && !time.Now().Before(dl) {
		c.writeDeadlineMu.Unlock()
		return 0, os.ErrDeadlineExceeded
	}
	_ = c.Conn.SetWriteDeadline(dl)
	c.writeDeadlineMu.Unlock()

	n, err := c.Conn.Write(p)
	return n, translateMieruError(err)
}

func (c *mieruSessionConn) ReadBuffer(buffer *buf.Buffer) error {
	n, err := c.Read(buffer.FreeBytes())
	buffer.Truncate(n)
	if n > 0 && errors.Is(err, io.EOF) {
		return nil
	}
	return err
}

func (c *mieruSessionConn) WriteBuffer(buffer *buf.Buffer) error {
	defer buffer.Release()
	_, err := c.Write(buffer.Bytes())
	return err
}

func (c *mieruSessionConn) SetDeadline(t time.Time) error {
	errRead := c.SetReadDeadline(t)
	errWrite := c.SetWriteDeadline(t)
	if errRead != nil {
		return errRead
	}
	return errWrite
}

func (c *mieruSessionConn) SetReadDeadline(t time.Time) error {
	c.readDeadlineMu.Lock()
	c.readDeadline = t
	err := c.Conn.SetReadDeadline(t)
	c.readDeadlineMu.Unlock()
	return err
}

func (c *mieruSessionConn) SetWriteDeadline(t time.Time) error {
	c.writeDeadlineMu.Lock()
	c.writeDeadline = t
	err := c.Conn.SetWriteDeadline(t)
	c.writeDeadlineMu.Unlock()
	return err
}

func (c *mieruSessionConn) Close() error {
	err := c.Conn.Close()
	c.closeOnce.Do(func() {
		if c.onClose != nil {
			c.onClose()
		}
	})
	return err
}

func (c *mieruSessionConn) UserName() string {
	if userCtx, ok := c.Conn.(mierucommon.UserContext); ok {
		return userCtx.UserName()
	}
	return ""
}

func (c *mieruSessionConn) Upstream() any {
	return c.Conn
}

func (c *mieruSessionConn) ReaderReplaceable() bool {
	return false
}

func (c *mieruSessionConn) WriterReplaceable() bool {
	return false
}

// NeedAdditionalReadDeadline reports true because upstream mieru's Session.Read
// snapshots readDeadline once at call entry and cannot be woken by a concurrent
// SetReadDeadline/SetDeadline from another goroutine.
func (c *mieruSessionConn) NeedAdditionalReadDeadline() bool {
	return true
}

// writeSocks5SuccessResponse writes a minimal SOCKS5 success reply (0.0.0.0:0)
// to an inbound mieru session in a single Write call.
func writeSocks5SuccessResponse(w io.Writer) error {
	var resp [10]byte
	resp[0] = mieruconstant.Socks5Version
	resp[1] = mieruconstant.Socks5ReplySuccess
	resp[2] = 0x00
	resp[3] = mieruconstant.Socks5IPv4Address
	_, err := w.Write(resp[:])
	return err
}

// readSocks5AddrPort strictly parses a SOCKS5 address+port from r, always
// consuming the 2-byte port on FQDN addresses and rejecting empty domains.
func readSocks5AddrPort(r io.Reader) (M.Socksaddr, error) {
	var atyp [1]byte
	if _, err := io.ReadFull(r, atyp[:]); err != nil {
		return M.Socksaddr{}, err
	}
	switch atyp[0] {
	case mieruconstant.Socks5IPv4Address:
		var b [6]byte
		if _, err := io.ReadFull(r, b[:]); err != nil {
			return M.Socksaddr{}, err
		}
		return M.Socksaddr{
			Addr: netip.AddrFrom4([4]byte(b[:4])),
			Port: binary.BigEndian.Uint16(b[4:6]),
		}, nil
	case mieruconstant.Socks5IPv6Address:
		var b [18]byte
		if _, err := io.ReadFull(r, b[:]); err != nil {
			return M.Socksaddr{}, err
		}
		return M.Socksaddr{
			Addr: netip.AddrFrom16([16]byte(b[:16])).Unmap(),
			Port: binary.BigEndian.Uint16(b[16:18]),
		}, nil
	case mieruconstant.Socks5FQDNAddress:
		var lenBuf [1]byte
		if _, err := io.ReadFull(r, lenBuf[:]); err != nil {
			return M.Socksaddr{}, err
		}
		fqdnLen := int(lenBuf[0])
		var b [257]byte
		if _, err := io.ReadFull(r, b[:fqdnLen+2]); err != nil {
			return M.Socksaddr{}, err
		}
		if fqdnLen == 0 {
			return M.Socksaddr{}, errors.New("empty socks5 domain name")
		}
		port := binary.BigEndian.Uint16(b[fqdnLen : fqdnLen+2])
		dest := M.ParseSocksaddrHostPort(string(b[:fqdnLen]), port).Unwrap()
		if !dest.IsValid() {
			return M.Socksaddr{}, errors.New("invalid socks5 destination")
		}
		return dest, nil
	default:
		return M.Socksaddr{}, fmt.Errorf("unsupported socks5 address type: %d", atyp[0])
	}
}

// readSocks5Request reads a SOCKS5 CONNECT or UDP ASSOCIATE request from an
// inbound mieru session and returns the command and unwrapped destination.
func readSocks5Request(r io.Reader) (command byte, destination M.Socksaddr, err error) {
	var header [3]byte
	if _, err = io.ReadFull(r, header[:]); err != nil {
		return 0, M.Socksaddr{}, err
	}
	if header[0] != mieruconstant.Socks5Version {
		return 0, M.Socksaddr{}, fmt.Errorf("invalid socks5 version: %d", header[0])
	}
	command = header[1]
	destination, err = readSocks5AddrPort(r)
	if err != nil {
		return 0, M.Socksaddr{}, err
	}
	return command, destination, nil
}

func socks5AddrPortLen(destination M.Socksaddr) int {
	if destination.IsIPv4() {
		return 1 + 4 + 2
	}
	if destination.IsIPv6() {
		return 1 + 16 + 2
	}
	return 1 + 1 + len(destination.Fqdn) + 2
}

// writeSocks5UDPFrameHeader encodes the 3-byte mieru UDP frame header, 3-byte
// SOCKS5 UDP header, and destination address+port directly into dst without
// heap allocations.
func writeSocks5UDPFrameHeader(dst []byte, frameLen int, destination M.Socksaddr) {
	dst[0] = mieruPacketPrefix
	binary.BigEndian.PutUint16(dst[1:3], uint16(frameLen))
	dst[3] = 0x00
	dst[4] = 0x00
	dst[5] = 0x00
	if destination.IsIPv4() {
		dst[6] = mieruconstant.Socks5IPv4Address
		a4 := destination.Addr.As4()
		copy(dst[7:11], a4[:])
		binary.BigEndian.PutUint16(dst[11:13], destination.Port)
		return
	}
	if destination.IsIPv6() {
		dst[6] = mieruconstant.Socks5IPv6Address
		a16 := destination.Addr.As16()
		copy(dst[7:23], a16[:])
		binary.BigEndian.PutUint16(dst[23:25], destination.Port)
		return
	}
	dst[6] = mieruconstant.Socks5FQDNAddress
	dst[7] = byte(len(destination.Fqdn))
	copy(dst[8:8+len(destination.Fqdn)], destination.Fqdn)
	binary.BigEndian.PutUint16(dst[8+len(destination.Fqdn):10+len(destination.Fqdn)], destination.Port)
}
