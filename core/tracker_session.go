package core

import (
	"cmp"
	"context"
	"io"
	"net"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/alireza0/s-ui/core/usersession"
	"github.com/alireza0/s-ui/database/model"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-tun"
	"github.com/sagernet/sing/common/bufio"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

type Counter struct {
	read      atomic.Int64
	write     atomic.Int64
	readFunc  N.CountFunc
	writeFunc N.CountFunc
	refs      atomic.Int32
	// idle is owned exclusively by drainMu for 2-cycle zero-loss pruning.
	idle bool
}

func newCounter() *Counter {
	c := &Counter{}
	c.readFunc = c.addRead
	c.writeFunc = c.addWrite
	return c
}

func (c *Counter) addRead(n int64)  { c.read.Add(n) }
func (c *Counter) addWrite(n int64) { c.write.Add(n) }

type userInboundKey struct {
	user    string
	inbound string
}

type userRouteKey struct {
	user     string
	inbound  string
	outbound string
}

// UserTrafficSample records raw payload bytes observed for one user on one
// (inbound, outbound) path. Outbound is empty for traffic handled without an
// outbound (such as hijack-dns).
type UserTrafficSample struct {
	User     string
	Inbound  string
	Outbound string
	Up       int64
	Down     int64
}

// DrainedStats bundles the raw aggregate stats rows together with per-route
// user samples so the billing layer can apply per-inbound/per-outbound rates
// without losing exact accounting.
type DrainedStats struct {
	Stats       []model.Stats
	UserSamples []UserTrafficSample
}

// Session is one routed connection. The same counters it exposes are also
// wired into the aggregate maps below, so draining stats never has to walk the
// session list and traffic of a session that closed mid-cycle is not lost.
type Session struct {
	ID          uint64
	Inbound     string
	User        string
	Outbound    string
	Network     string
	Source      M.Socksaddr
	Destination M.Socksaddr
	// Domain is the name the connection is really for: what the client asked
	// for, or what sniffing found when the client only sent an address.
	Domain    string
	Rule      string
	CreatedAt time.Time
	Upload    atomic.Int64
	Download  atomic.Int64

	closer        io.Closer
	left          bool
	attached      [4]*Counter
	attachedLen   int
	attachedExtra []*Counter
}

func (s *Session) addUpload(n int64)   { s.Upload.Add(n) }
func (s *Session) addDownload(n int64) { s.Download.Add(n) }

func (s *Session) attachCounter(c *Counter) {
	if s.attachedLen < len(s.attached) {
		s.attached[s.attachedLen] = c
		s.attachedLen++
		return
	}
	s.attachedExtra = append(s.attachedExtra, c)
}

func (s *Session) releaseCounters() {
	for i := 0; i < s.attachedLen; i++ {
		s.attached[i].refs.Add(-1)
		s.attached[i] = nil
	}
	s.attachedLen = 0
	for i, c := range s.attachedExtra {
		c.refs.Add(-1)
		s.attachedExtra[i] = nil
	}
	s.attachedExtra = nil
}

// SessionInfo is the snapshot handed to the API; the live atomics stay inside.
type SessionInfo struct {
	ID          string `json:"id"`
	Inbound     string `json:"inbound,omitempty"`
	User        string `json:"user,omitempty"`
	Outbound    string `json:"outbound,omitempty"`
	Network     string `json:"network,omitempty"`
	Source      string `json:"source,omitempty"`
	Destination string `json:"destination,omitempty"`
	Domain      string `json:"domain,omitempty"`
	Rule        string `json:"rule,omitempty"`
	CreatedAt   int64  `json:"createdAt"`
	Upload      int64  `json:"up"`
	Download    int64  `json:"down"`
}

var _ adapter.ConnectionTracker = (*SessionTracker)(nil)

// SessionTracker replaces the former StatsTracker/ConnTracker pair: one wrap
// per connection that both counts traffic and keeps the session closable, so a
// user who was just removed from an inbound can actually be cut off.
//
// Locking: sessionsMu, countersMu, and drainMu are never nested against each
// other except drainMu -> countersMu in GetStatsWithSamples.
type SessionTracker struct {
	sessionsMu sync.Mutex
	sessions   map[uint64]*Session
	// nextID only has to be unique among live sessions, so it is a counter
	// rather than a UUID: this runs on every connection.
	nextID uint64
	// retired holds, by tag, what inbounds taken out for a replacement still
	// serve. The replacement may differ in nothing a client logged in with,
	// and then those connections are left alone; CloseByInbound ends them
	// together with the sessions.
	retired map[string][]*usersession.Accepted
	// inboundUsers holds, by tag, the users each inbound lets in now. An
	// inbound that was removed keeps an empty entry, so what it still holds
	// is turned away until a replacement brings its own users.
	inboundUsers     map[string]map[string]struct{}
	inboundUsersSnap atomic.Pointer[map[string]map[string]struct{}]

	countersMu   sync.RWMutex
	inbounds     map[string]*Counter
	outbounds    map[string]*Counter
	userInbounds map[userInboundKey]*Counter
	userRoutes   map[userRouteKey]*Counter

	drainMu sync.Mutex
	scratch drainScratch
}

type drainScratch struct {
	inDrained         []drainedTag
	outDrained        []drainedTag
	routeDrained      []drainedUserRoute
	uiDrained         []drainedUserInbound
	pruneInbounds     []string
	pruneOutbounds    []string
	pruneUserRoutes   []userRouteKey
	pruneUserInbounds []userInboundKey
}

func NewSessionTracker() *SessionTracker {
	return &SessionTracker{
		inbounds:     make(map[string]*Counter),
		outbounds:    make(map[string]*Counter),
		userInbounds: make(map[userInboundKey]*Counter),
		userRoutes:   make(map[userRouteKey]*Counter),
		sessions:     make(map[uint64]*Session),
		retired:      make(map[string][]*usersession.Accepted),
		inboundUsers: make(map[string]map[string]struct{}),
	}
}

// retire files the connections of an inbound that was just removed under its
// tag. Lists already emptied are dropped on the way.
func (t *SessionTracker) retire(tag string, accepted *usersession.Accepted) {
	t.sessionsMu.Lock()
	defer t.sessionsMu.Unlock()
	kept := []*usersession.Accepted{accepted}
	for _, old := range t.retired[tag] {
		if !old.Empty() {
			kept = append(kept, old)
		}
	}
	t.retired[tag] = kept
}

// takeRetired removes and returns the retired connection lists of a tag, or
// of every tag for an empty one.
func (t *SessionTracker) takeRetired(tag string) []*usersession.Accepted {
	t.sessionsMu.Lock()
	defer t.sessionsMu.Unlock()
	if tag != "" {
		taken := t.retired[tag]
		delete(t.retired, tag)
		return taken
	}
	var taken []*usersession.Accepted
	for _, lists := range t.retired {
		taken = append(taken, lists...)
	}
	clear(t.retired)
	return taken
}

// closeRetired ends what every removed inbound still serves, for a core that
// is stopping.
func (t *SessionTracker) closeRetired() {
	for _, accepted := range t.takeRetired("") {
		accepted.CloseAll()
	}
}

func loadOrCreateTagCounter(obj map[string]*Counter, name string) *Counter {
	counter, loaded := obj[name]
	if loaded {
		return counter
	}
	counter = newCounter()
	obj[name] = counter
	return counter
}

func (t *SessionTracker) loadOrCreateUserInboundLocked(user, inbound string) *Counter {
	k := userInboundKey{user: user, inbound: inbound}
	counter, loaded := t.userInbounds[k]
	if loaded {
		return counter
	}
	counter = newCounter()
	t.userInbounds[k] = counter
	return counter
}

func (t *SessionTracker) loadOrCreateUserRouteLocked(user, inbound, outbound string) *Counter {
	k := userRouteKey{user: user, inbound: inbound, outbound: outbound}
	counter, loaded := t.userRoutes[k]
	if loaded {
		return counter
	}
	counter = newCounter()
	t.userRoutes[k] = counter
	return counter
}

func resolveBillingOutbound(metadata adapter.InboundContext, outbound string) string {
	if len(metadata.OutboundChain) > 0 {
		if leaf := metadata.OutboundChain[len(metadata.OutboundChain)-1].Tag(); leaf != "" {
			return leaf
		}
	}
	return outbound
}

// newSession builds the session, leaving it to enter to register it, and
// returns the counter func slices to hand to the counting conn: index 0 is the
// session's own counter, the rest are pre-bound aggregate Counter methods.
func (t *SessionTracker) newSession(metadata adapter.InboundContext, matchedRule adapter.Rule, matchOutbound adapter.Outbound, network string, skipUser bool) (*Session, []N.CountFunc, []N.CountFunc) {
	// The router fills RouteRule and RouteOutbound in just before it calls the
	// trackers, so both are reused rather than formatted a second time: a rule's
	// String() is not free and this runs per connection.
	outbound := metadata.RouteOutbound
	if outbound == "" && matchOutbound != nil {
		outbound = matchOutbound.Tag()
	}
	session := &Session{
		Inbound:     metadata.Inbound,
		User:        metadata.User,
		Outbound:    outbound,
		Network:     network,
		Source:      metadata.Source,
		Destination: metadata.Destination,
		CreatedAt:   time.Now(),
	}
	// Same precedence as the clash API: what sniffing found wins, because the
	// destination is only a name when the client sent one.
	if metadata.Domain != "" {
		session.Domain = metadata.Domain
	} else {
		session.Domain = metadata.Destination.Fqdn
	}
	session.Rule = metadata.RouteRule
	if session.Rule == "" && matchedRule != nil {
		session.Rule = matchedRule.String()
	}

	readCounter := make([]N.CountFunc, 1, 5)
	writeCounter := make([]N.CountFunc, 1, 5)
	readCounter[0] = session.addUpload
	writeCounter[0] = session.addDownload

	needIn := session.Inbound != ""
	needOut := session.Outbound != ""
	needUser := session.User != "" && !skipUser
	var billingOut string
	if needUser {
		billingOut = resolveBillingOutbound(metadata, session.Outbound)
	}
	needRoute := needUser && billingOut != ""

	var inC, outC, uiC, urC *Counter
	miss := false
	t.countersMu.RLock()
	if needIn {
		inC = t.inbounds[session.Inbound]
		if inC == nil {
			miss = true
		}
	}
	if needOut && !miss {
		outC = t.outbounds[session.Outbound]
		if outC == nil {
			miss = true
		}
	}
	if needUser && !miss {
		uiC = t.userInbounds[userInboundKey{user: session.User, inbound: session.Inbound}]
		if uiC == nil {
			miss = true
		}
	}
	if needRoute && !miss {
		urC = t.userRoutes[userRouteKey{user: session.User, inbound: session.Inbound, outbound: billingOut}]
		if urC == nil {
			miss = true
		}
	}
	if !miss {
		if inC != nil {
			inC.refs.Add(1)
		}
		if outC != nil {
			outC.refs.Add(1)
		}
		if uiC != nil {
			uiC.refs.Add(1)
		}
		if urC != nil {
			urC.refs.Add(1)
		}
		t.countersMu.RUnlock()
	} else {
		t.countersMu.RUnlock()
		t.countersMu.Lock()
		if needIn {
			inC = loadOrCreateTagCounter(t.inbounds, session.Inbound)
			inC.refs.Add(1)
		}
		if needOut {
			outC = loadOrCreateTagCounter(t.outbounds, session.Outbound)
			outC.refs.Add(1)
		}
		if needUser {
			uiC = t.loadOrCreateUserInboundLocked(session.User, session.Inbound)
			uiC.refs.Add(1)
		}
		if needRoute {
			urC = t.loadOrCreateUserRouteLocked(session.User, session.Inbound, billingOut)
			urC.refs.Add(1)
		}
		t.countersMu.Unlock()
	}

	if inC != nil {
		session.attachCounter(inC)
		readCounter = append(readCounter, inC.readFunc)
		writeCounter = append(writeCounter, inC.writeFunc)
	}
	if outC != nil {
		session.attachCounter(outC)
		readCounter = append(readCounter, outC.readFunc)
		writeCounter = append(writeCounter, outC.writeFunc)
	}
	if uiC != nil {
		session.attachCounter(uiC)
		readCounter = append(readCounter, uiC.readFunc)
		writeCounter = append(writeCounter, uiC.writeFunc)
	}
	if urC != nil {
		session.attachCounter(urC)
		readCounter = append(readCounter, urC.readFunc)
		writeCounter = append(writeCounter, urC.writeFunc)
	}
	return session, readCounter, writeCounter
}

// enter makes a session visible and closable in one locked step. Were it in
// the map before its closer is set, takeSessions could remove it without
// closing it, and nothing that closes sessions later would find it again. It
// returns false, entering nothing and releasing attached counter refs, for a
// user the inbound no longer lets in; the same lock orders that answer against
// the sweep of a user removal.
func (t *SessionTracker) enter(session *Session, closer io.Closer) bool {
	t.sessionsMu.Lock()
	if !t.letInLocked(session) {
		t.sessionsMu.Unlock()
		session.releaseCounters()
		return false
	}
	t.nextID++
	session.ID = t.nextID
	session.closer = closer
	t.sessions[session.ID] = session
	t.sessionsMu.Unlock()
	return true
}

func (t *SessionTracker) leave(session *Session) {
	if session.ID == 0 {
		return
	}
	t.sessionsMu.Lock()
	if session.left {
		t.sessionsMu.Unlock()
		return
	}
	session.left = true
	delete(t.sessions, session.ID)
	attached := session.attached
	n := session.attachedLen
	session.attachedLen = 0
	extra := session.attachedExtra
	session.attachedExtra = nil
	t.sessionsMu.Unlock()

	for i := 0; i < n; i++ {
		attached[i].refs.Add(-1)
	}
	for _, c := range extra {
		c.refs.Add(-1)
	}
}

// routeSession fills in what only routing knows about a session that was
// entered ahead of it. Only the chosen outbound's and per-route billing
// counters are returned: the connection has carried the session's, the
// inbound's and the user's since it was entered.
func (t *SessionTracker) routeSession(session *Session, metadata adapter.InboundContext, matchedRule adapter.Rule, matchOutbound adapter.Outbound, billingInbound string) ([]N.CountFunc, []N.CountFunc) {
	outbound := metadata.RouteOutbound
	if outbound == "" && matchOutbound != nil {
		outbound = matchOutbound.Tag()
	}
	rule := metadata.RouteRule
	if rule == "" && matchedRule != nil {
		rule = matchedRule.String()
	}
	domain := metadata.Domain
	if domain == "" {
		domain = metadata.Destination.Fqdn
	}

	needOut := outbound != ""
	var billingOut, inTag string
	if session.User != "" {
		billingOut = resolveBillingOutbound(metadata, outbound)
		inTag = billingInbound
		if inTag == "" {
			inTag = session.Inbound
		}
	}
	needRoute := session.User != "" && billingOut != ""

	var outC, urC *Counter
	if needOut || needRoute {
		miss := false
		t.countersMu.RLock()
		if needOut {
			outC = t.outbounds[outbound]
			if outC == nil {
				miss = true
			}
		}
		if needRoute && !miss {
			urC = t.userRoutes[userRouteKey{user: session.User, inbound: inTag, outbound: billingOut}]
			if urC == nil {
				miss = true
			}
		}
		if !miss {
			if outC != nil {
				outC.refs.Add(1)
			}
			if urC != nil {
				urC.refs.Add(1)
			}
			t.countersMu.RUnlock()
		} else {
			t.countersMu.RUnlock()
			t.countersMu.Lock()
			if needOut {
				outC = loadOrCreateTagCounter(t.outbounds, outbound)
				outC.refs.Add(1)
			}
			if needRoute {
				urC = t.loadOrCreateUserRouteLocked(session.User, inTag, billingOut)
				urC.refs.Add(1)
			}
			t.countersMu.Unlock()
		}
	}

	t.sessionsMu.Lock()
	session.Outbound = outbound
	session.Rule = rule
	// The session was entered before sniffing, which may since have learnt the
	// name or rewritten the destination.
	session.Destination = metadata.Destination
	session.Domain = domain
	alreadyLeft := session.left
	if !alreadyLeft {
		if outC != nil {
			session.attachCounter(outC)
		}
		if urC != nil {
			session.attachCounter(urC)
		}
	}
	t.sessionsMu.Unlock()

	if alreadyLeft {
		if outC != nil {
			outC.refs.Add(-1)
		}
		if urC != nil {
			urC.refs.Add(-1)
		}
		return nil, nil
	}

	if outC == nil && urC == nil {
		return nil, nil
	}
	readCounter := make([]N.CountFunc, 0, 2)
	writeCounter := make([]N.CountFunc, 0, 2)
	if outC != nil {
		readCounter = append(readCounter, outC.readFunc)
		writeCounter = append(writeCounter, outC.writeFunc)
	}
	if urC != nil {
		readCounter = append(readCounter, urC.readFunc)
		writeCounter = append(writeCounter, urC.writeFunc)
	}
	return readCounter, writeCounter
}

func (t *SessionTracker) RoutedConnection(ctx context.Context, conn net.Conn, metadata adapter.InboundContext, matchedRule adapter.Rule, matchOutbound adapter.Outbound) net.Conn {
	// A session entered by another inbound, the one that detoured here, is
	// not this connection's: it gets its own below.
	if entered, loaded := ctx.Value(enteredSessionKey{}).(*sessionConn); loaded && entered.session.Inbound == metadata.Inbound {
		readCounter, writeCounter := t.routeSession(entered.session, metadata, matchedRule, matchOutbound, entered.billingInbound)
		if len(readCounter) == 0 && len(writeCounter) == 0 {
			return conn
		}
		return bufio.NewCounterConn(conn, readCounter, writeCounter)
	}
	if !t.letInFast(metadata.Inbound, metadata.User) {
		_ = conn.Close()
		return conn
	}
	session, readCounter, writeCounter := t.newSession(metadata, matchedRule, matchOutbound, N.NetworkTCP, false)
	tracked := &sessionConn{
		ExtendedConn: bufio.NewCounterConn(conn, readCounter, writeCounter),
		tracker:      t,
		session:      session,
	}
	if !t.enter(session, tracked) {
		// A tracker cannot refuse a connection, only end it.
		tracked.Close()
	}
	return tracked
}

func (t *SessionTracker) RoutedPacketConnection(ctx context.Context, conn N.PacketConn, metadata adapter.InboundContext, matchedRule adapter.Rule, matchOutbound adapter.Outbound) N.PacketConn {
	if entered, loaded := ctx.Value(enteredSessionKey{}).(*sessionPacketConn); loaded && entered.session.Inbound == metadata.Inbound {
		readCounter, writeCounter := t.routeSession(entered.session, metadata, matchedRule, matchOutbound, entered.billingInbound)
		entered.unrouted.Store(false)
		if len(readCounter) == 0 && len(writeCounter) == 0 {
			return conn
		}
		return bufio.NewCounterPacketConn(conn, readCounter, writeCounter)
	}
	if !t.letInFast(metadata.Inbound, metadata.User) {
		_ = conn.Close()
		return conn
	}
	session, readCounter, writeCounter := t.newSession(metadata, matchedRule, matchOutbound, N.NetworkUDP, false)
	tracked := &sessionPacketConn{
		PacketConn: bufio.NewCounterPacketConn(conn, readCounter, writeCounter),
		tracker:    t,
		session:    session,
	}
	if !t.enter(session, tracked) {
		tracked.Close()
	}
	return tracked
}

func (t *SessionTracker) RoutedFlow(ctx context.Context, metadata adapter.InboundContext, matchedRule adapter.Rule, matchOutbound adapter.Outbound) tun.FlowTracker {
	return nil
}

// GetStats drains the aggregate counters. Destructive: every counter is reset,
// so the caller owns the returned traffic.
func (t *SessionTracker) GetStats() *[]model.Stats {
	drained := t.GetStatsWithSamples()
	return &drained.Stats
}

type drainedTag struct {
	tag  string
	up   int64
	down int64
}

type drainedUserInbound struct {
	key  userInboundKey
	up   int64
	down int64
}

type drainedUserRoute struct {
	key  userRouteKey
	up   int64
	down int64
}

func resetScratchSlice[T any](s []T) []T {
	const maxRetainCap = 4096
	if cap(s) > maxRetainCap && len(s) < cap(s)/4 {
		return nil
	}
	clear(s)
	return s[:0]
}

// GetStatsWithSamples drains aggregate counters together with per-route user
// traffic samples so the billing layer can apply inbound/outbound multipliers
// accurately without double-counting routed vs unrouted traffic.
func (t *SessionTracker) GetStatsWithSamples() DrainedStats {
	t.drainMu.Lock()
	defer t.drainMu.Unlock()

	dt := time.Now().Unix()

	inDrained := t.scratch.inDrained[:0]
	outDrained := t.scratch.outDrained[:0]
	routeDrained := t.scratch.routeDrained[:0]
	uiDrained := t.scratch.uiDrained[:0]
	pruneInbounds := t.scratch.pruneInbounds[:0]
	pruneOutbounds := t.scratch.pruneOutbounds[:0]
	pruneUserRoutes := t.scratch.pruneUserRoutes[:0]
	pruneUserInbounds := t.scratch.pruneUserInbounds[:0]

	defer func() {
		t.scratch.inDrained = resetScratchSlice(inDrained)
		t.scratch.outDrained = resetScratchSlice(outDrained)
		t.scratch.routeDrained = resetScratchSlice(routeDrained)
		t.scratch.uiDrained = resetScratchSlice(uiDrained)
		t.scratch.pruneInbounds = resetScratchSlice(pruneInbounds)
		t.scratch.pruneOutbounds = resetScratchSlice(pruneOutbounds)
		t.scratch.pruneUserRoutes = resetScratchSlice(pruneUserRoutes)
		t.scratch.pruneUserInbounds = resetScratchSlice(pruneUserInbounds)
	}()

	// Drain under shared countersMu.RLock so concurrent connection setup and
	// routing never stall behind stats sorting and assembly.
	t.countersMu.RLock()
	for tag, counter := range t.inbounds {
		up := counter.read.Swap(0)
		down := counter.write.Swap(0)
		if up > 0 || down > 0 {
			counter.idle = false
			inDrained = append(inDrained, drainedTag{tag: tag, up: up, down: down})
		} else if counter.refs.Load() == 0 {
			if counter.idle {
				pruneInbounds = append(pruneInbounds, tag)
			} else {
				counter.idle = true
			}
		} else {
			counter.idle = false
		}
	}

	for tag, counter := range t.outbounds {
		up := counter.read.Swap(0)
		down := counter.write.Swap(0)
		if up > 0 || down > 0 {
			counter.idle = false
			outDrained = append(outDrained, drainedTag{tag: tag, up: up, down: down})
		} else if counter.refs.Load() == 0 {
			if counter.idle {
				pruneOutbounds = append(pruneOutbounds, tag)
			} else {
				counter.idle = true
			}
		} else {
			counter.idle = false
		}
	}

	// Drain userRoutes before userInbounds. Every read/write increments
	// userInbounds before userRoutes, so draining routes first guarantees
	// routed bytes cannot exceed rawIn except for bytes already drained in
	// rawIn during an earlier cycle (e.g. mid-sniff). Bounding each (user,
	// inbound) bucket by rawIn guarantees sum(UserSamples) == rawIn in every
	// cycle with zero double-counting and zero lost bytes.
	for rk, counter := range t.userRoutes {
		up := counter.read.Swap(0)
		down := counter.write.Swap(0)
		if up > 0 || down > 0 {
			counter.idle = false
			routeDrained = append(routeDrained, drainedUserRoute{key: rk, up: up, down: down})
		} else if counter.refs.Load() == 0 {
			if counter.idle {
				pruneUserRoutes = append(pruneUserRoutes, rk)
			} else {
				counter.idle = true
			}
		} else {
			counter.idle = false
		}
	}

	for uk, counter := range t.userInbounds {
		up := counter.read.Swap(0)
		down := counter.write.Swap(0)
		if up > 0 || down > 0 {
			counter.idle = false
			uiDrained = append(uiDrained, drainedUserInbound{key: uk, up: up, down: down})
		} else if counter.refs.Load() == 0 {
			if counter.idle {
				pruneUserInbounds = append(pruneUserInbounds, uk)
			} else {
				counter.idle = true
			}
		} else {
			counter.idle = false
		}
	}
	t.countersMu.RUnlock()

	// Prune counters that have stayed unreferenced and zero-byte across two
	// consecutive drains, re-verifying under exclusive countersMu.Lock.
	if len(pruneInbounds) > 0 || len(pruneOutbounds) > 0 || len(pruneUserRoutes) > 0 || len(pruneUserInbounds) > 0 {
		t.countersMu.Lock()
		for _, tag := range pruneInbounds {
			if c, ok := t.inbounds[tag]; ok {
				if c.refs.Load() == 0 && c.read.Load() == 0 && c.write.Load() == 0 {
					delete(t.inbounds, tag)
				} else {
					c.idle = false
				}
			}
		}
		for _, tag := range pruneOutbounds {
			if c, ok := t.outbounds[tag]; ok {
				if c.refs.Load() == 0 && c.read.Load() == 0 && c.write.Load() == 0 {
					delete(t.outbounds, tag)
				} else {
					c.idle = false
				}
			}
		}
		for _, rk := range pruneUserRoutes {
			if c, ok := t.userRoutes[rk]; ok {
				if c.refs.Load() == 0 && c.read.Load() == 0 && c.write.Load() == 0 {
					delete(t.userRoutes, rk)
				} else {
					c.idle = false
				}
			}
		}
		for _, uk := range pruneUserInbounds {
			if c, ok := t.userInbounds[uk]; ok {
				if c.refs.Load() == 0 && c.read.Load() == 0 && c.write.Load() == 0 {
					delete(t.userInbounds, uk)
				} else {
					c.idle = false
				}
			}
		}
		t.countersMu.Unlock()
	}

	if len(inDrained) == 0 && len(outDrained) == 0 && len(uiDrained) == 0 {
		return DrainedStats{Stats: []model.Stats{}}
	}

	if len(routeDrained) > 1 {
		slices.SortFunc(routeDrained, func(a, b drainedUserRoute) int {
			if c := cmp.Compare(a.key.user, b.key.user); c != 0 {
				return c
			}
			if c := cmp.Compare(a.key.inbound, b.key.inbound); c != 0 {
				return c
			}
			return cmp.Compare(a.key.outbound, b.key.outbound)
		})
	}
	if len(uiDrained) > 1 {
		slices.SortFunc(uiDrained, func(a, b drainedUserInbound) int {
			if c := cmp.Compare(a.key.user, b.key.user); c != 0 {
				return c
			}
			return cmp.Compare(a.key.inbound, b.key.inbound)
		})
	}

	// Emit only directions that actually moved traffic; a zero-traffic row would
	// just bloat the stats table without changing any chart bucket.
	// Resource: "user" rows are derived from sorted userInbounds via a single
	// linear pass so Stats[user] and UserSamples always match with zero maps.
	s := make([]model.Stats, 0, 2*(len(inDrained)+len(outDrained)+len(uiDrained)))
	appendStat := func(resource, tag string, down, up int64) {
		if down > 0 {
			s = append(s, model.Stats{DateTime: dt, Resource: resource, Tag: tag, Direction: false, Traffic: down})
		}
		if up > 0 {
			s = append(s, model.Stats{DateTime: dt, Resource: resource, Tag: tag, Direction: true, Traffic: up})
		}
	}
	for _, item := range inDrained {
		appendStat("inbound", item.tag, item.down, item.up)
	}
	for _, item := range outDrained {
		appendStat("outbound", item.tag, item.down, item.up)
	}

	var samples []UserTrafficSample
	if len(uiDrained) > 0 {
		samples = make([]UserTrafficSample, 0, max(len(routeDrained), len(uiDrained)))
		ri := 0
		var curUser string
		var curUp, curDown int64
		for _, ud := range uiDrained {
			if ud.key.user != curUser {
				if curUser != "" {
					appendStat("user", curUser, curDown, curUp)
				}
				curUser = ud.key.user
				curUp = 0
				curDown = 0
			}
			curUp += ud.up
			curDown += ud.down

			for ri < len(routeDrained) {
				rk := routeDrained[ri].key
				if rk.user < ud.key.user || (rk.user == ud.key.user && rk.inbound < ud.key.inbound) {
					ri++
					continue
				}
				break
			}

			remUp := ud.up
			remDown := ud.down
			for ri < len(routeDrained) && routeDrained[ri].key.user == ud.key.user && routeDrained[ri].key.inbound == ud.key.inbound {
				rs := routeDrained[ri]
				ri++
				emitUp := min(rs.up, remUp)
				emitDown := min(rs.down, remDown)
				remUp -= emitUp
				remDown -= emitDown
				if emitUp > 0 || emitDown > 0 {
					samples = append(samples, UserTrafficSample{
						User:     ud.key.user,
						Inbound:  ud.key.inbound,
						Outbound: rs.key.outbound,
						Up:       emitUp,
						Down:     emitDown,
					})
				}
			}
			if remUp > 0 || remDown > 0 {
				samples = append(samples, UserTrafficSample{
					User:     ud.key.user,
					Inbound:  ud.key.inbound,
					Outbound: "",
					Up:       remUp,
					Down:     remDown,
				})
			}
		}
		if curUser != "" {
			appendStat("user", curUser, curDown, curUp)
		}
	}

	return DrainedStats{
		Stats:       s,
		UserSamples: samples,
	}
}

type sessionSnapshot struct {
	id          uint64
	inbound     string
	user        string
	outbound    string
	network     string
	source      M.Socksaddr
	destination M.Socksaddr
	domain      string
	rule        string
	createdAt   time.Time
	upload      int64
	download    int64
}

// Sessions returns a snapshot of the live sessions, newest counters included.
func (t *SessionTracker) Sessions() []SessionInfo {
	// Only the list is taken under the lock. Formatting every address of a
	// busy server takes milliseconds, and holding the tracker that long would
	// stall every connection being opened or closed meanwhile. Values are
	// copied into sessionSnapshot: routeSession writes to a session that is
	// already in the list, and Upload/Download are embedded atomics.
	t.sessionsMu.Lock()
	live := make([]sessionSnapshot, 0, len(t.sessions))
	for _, session := range t.sessions {
		live = append(live, sessionSnapshot{
			id:          session.ID,
			inbound:     session.Inbound,
			user:        session.User,
			outbound:    session.Outbound,
			network:     session.Network,
			source:      session.Source,
			destination: session.Destination,
			domain:      session.Domain,
			rule:        session.Rule,
			createdAt:   session.CreatedAt,
			upload:      session.Upload.Load(),
			download:    session.Download.Load(),
		})
	}
	t.sessionsMu.Unlock()

	sessions := make([]SessionInfo, 0, len(live))
	for _, session := range live {
		sessions = append(sessions, SessionInfo{
			ID:          strconv.FormatUint(session.id, 10),
			Inbound:     session.inbound,
			User:        session.user,
			Outbound:    session.outbound,
			Network:     session.network,
			Source:      session.source.String(),
			Destination: session.destination.String(),
			Domain:      session.domain,
			Rule:        session.rule,
			CreatedAt:   session.createdAt.Unix(),
			Upload:      session.upload,
			Download:    session.download,
		})
	}
	return sessions
}

// takeSessions removes every session matching the predicate and returns their
// closers. Closing happens outside the lock: a closer runs leave(), which takes
// the same lock. A closer that is stuck on its peer is not waited for, so a
// session may still be closing when this returns.
func (t *SessionTracker) takeSessions(match func(*Session) bool) []io.Closer {
	t.sessionsMu.Lock()
	var closers []io.Closer
	for id, session := range t.sessions {
		if !match(session) {
			continue
		}
		delete(t.sessions, id)
		closers = append(closers, session.closer)
	}
	t.sessionsMu.Unlock()

	usersession.CloseAll(closers, nil)
	return closers
}

// CloseByInbound closes every session of an inbound, for a restart or a config
// change that invalidates all of them. The connections that instances of it
// removed before still hold are closed as well: a keep-alive proxy connection
// or a multiplex carrier is no session, and the removed instance goes on
// serving it against the users it was built with.
func (t *SessionTracker) CloseByInbound(inbound string) int {
	if inbound != "" {
		for _, accepted := range t.takeRetired(inbound) {
			accepted.CloseAll()
		}
	}
	return len(t.takeSessions(func(session *Session) bool {
		return session.Inbound == inbound
	}))
}

// CloseByInboundUsers closes the sessions of an inbound whose user is no longer
// in keepUsers, i.e. users just disabled or removed.
func (t *SessionTracker) CloseByInboundUsers(inbound string, keepUsers map[string]struct{}) int {
	return len(t.takeSessions(func(session *Session) bool {
		if session.Inbound != inbound {
			return false
		}
		_, keep := keepUsers[session.User]
		return !keep
	}))
}

// CloseByInboundUser closes what a single user has open on an inbound. It is
// for a replaced credential: the user remains enabled, but the connections
// made with the old credential must not survive it.
func (t *SessionTracker) CloseByInboundUser(inbound string, user string) int {
	if user == "" {
		return 0
	}
	return len(t.takeSessions(func(session *Session) bool {
		return session.Inbound == inbound && session.User == user
	}))
}

// CloseByUser closes every routed connection of a user across all inbounds.
func (t *SessionTracker) CloseByUser(user string) int {
	if user == "" {
		return 0
	}
	return len(t.takeSessions(func(session *Session) bool {
		return session.User == user
	}))
}

type sessionConn struct {
	N.ExtendedConn
	tracker        *SessionTracker
	session        *Session
	billingInbound string
	closeOnce      sync.Once
}

func (c *sessionConn) Close() error {
	c.closeOnce.Do(func() {
		c.tracker.leave(c.session)
	})
	return c.ExtendedConn.Close()
}

func (c *sessionConn) Upstream() any {
	return c.ExtendedConn
}

func (c *sessionConn) ReaderReplaceable() bool {
	return true
}

func (c *sessionConn) WriterReplaceable() bool {
	return true
}

type sessionPacketConn struct {
	N.PacketConn
	tracker        *SessionTracker
	session        *Session
	billingInbound string
	closeOnce      sync.Once
	// unrouted holds from entry until an outbound has been chosen. Meanwhile
	// the reader must not be unwrapped: hijack-dns receives the packets that
	// sniffing read beside the connection and adds them to every counter it
	// finds by unwrapping, and ours counted them when they were read.
	unrouted atomic.Bool
}

func (c *sessionPacketConn) Close() error {
	c.closeOnce.Do(func() {
		c.tracker.leave(c.session)
	})
	return c.PacketConn.Close()
}

func (c *sessionPacketConn) Upstream() any {
	return c.PacketConn
}

func (c *sessionPacketConn) ReaderReplaceable() bool {
	return !c.unrouted.Load()
}

func (c *sessionPacketConn) WriterReplaceable() bool {
	return true
}
