package tsubasa

import (
	"bytes"
	"runtime"
	"slices"
	"sync"

	"github.com/alireza0/s-ui/core/usersession"

	"github.com/sagernet/sing-box/option"
	"github.com/sagernet/sing-box/third_party/tsubasa/relay"
	E "github.com/sagernet/sing/common/exceptions"
)

func tsubasaLogins(users []option.TsubasaUser) []usersession.Login {
	logins := make([]usersession.Login, 0, len(users))
	for _, u := range users {
		logins = append(logins, usersession.Login{User: u.Name, Credential: u.Password})
	}
	return logins
}

// derivePeersWithCache builds the shared PSK and per-user relay.Peer list while
// reusing cached Argon2id PSKs for unchanged passwords. The returned cache is
// pruned to only the active shared password and user passwords so removed
// credentials do not linger in memory.
func derivePeersWithCache(sharedPassword string, users []option.TsubasaUser, prevCache map[string][]byte) (sharedPSK []byte, peers []relay.Peer, nextCache map[string][]byte, err error) {
	for i, u := range users {
		if u.Name == "" {
			return nil, nil, nil, E.New("tsubasa inbound user[", i, "] name is empty")
		}
		if u.Password == "" {
			return nil, nil, nil, E.Cause(E.New("password is empty"), "tsubasa inbound user ", u.Name)
		}
	}

	nextCache = make(map[string][]byte, len(users)+1)
	missingOrder := make([]string, 0)
	missingSeen := make(map[string]struct{})
	needPassword := func(pw string) {
		if pw == "" {
			return
		}
		if psk, ok := prevCache[pw]; ok {
			nextCache[pw] = psk
			return
		}
		if _, queued := missingSeen[pw]; !queued {
			missingSeen[pw] = struct{}{}
			missingOrder = append(missingOrder, pw)
		}
	}

	needPassword(sharedPassword)
	for _, u := range users {
		needPassword(u.Password)
	}

	if len(missingOrder) == 1 {
		psk, dErr := derivePSK(missingOrder[0])
		if dErr != nil {
			return nil, nil, nil, dErr
		}
		nextCache[missingOrder[0]] = psk
	} else if len(missingOrder) > 1 {
		derived := make([][]byte, len(missingOrder))
		workers := min(len(missingOrder), max(runtime.GOMAXPROCS(0), 1))
		ch := make(chan int, len(missingOrder))
		for i := range missingOrder {
			ch <- i
		}
		close(ch)
		var wg sync.WaitGroup
		wg.Add(workers)
		for range workers {
			go func() {
				defer wg.Done()
				for idx := range ch {
					psk, _ := derivePSK(missingOrder[idx])
					derived[idx] = psk
				}
			}()
		}
		wg.Wait()
		for i, pw := range missingOrder {
			nextCache[pw] = derived[i]
		}
	}

	if sharedPassword != "" {
		sharedPSK = nextCache[sharedPassword]
	}
	if len(users) > 0 {
		peers = make([]relay.Peer, len(users))
		for i, u := range users {
			peers[i] = relay.Peer{
				Name:        u.Name,
				PSK:         nextCache[u.Password],
				StreamsOnly: true,
			}
		}
	}
	return sharedPSK, peers, nextCache, nil
}

// UpdateUsers atomically updates the running tsubasa server's client keys via
// relay.Users.Reload while preserving unchanged users' active sessions and
// skipping Argon2id derivation for unchanged passwords. It returns the names of
// users whose credentials were replaced so routed connections can be cut too.
func (h *Inbound) UpdateUsers(users []option.TsubasaUser) ([]string, error) {
	if len(users) == 0 && h.sharedPassword == "" {
		return nil, E.New("tsubasa inbound requires password or users")
	}

	h.usersMu.Lock()
	defer h.usersMu.Unlock()

	_, peers, nextCache, err := derivePeersWithCache(h.sharedPassword, users, h.pskCache)
	if err != nil {
		return nil, err
	}

	cfgCopy := h.cfg
	cfgCopy.Peers = peers
	if err := cfgCopy.Validate(); err != nil {
		return nil, E.Cause(err, "invalid tsubasa inbound users")
	}

	h.mu.Lock()
	running := h.server != nil
	h.mu.Unlock()

	var replaced []string
	if running {
		res, err := h.users.Reload(peers)
		if err != nil {
			return nil, err
		}
		replaced = res.Changed
	} else {
		replaced = diffReplacedPeers(h.peers, peers)
	}

	h.cfg.Peers = peers
	h.peers = peers
	h.pskCache = nextCache

	// Also cut any tracked stream handles for replaced credentials.
	if fromReg := h.sessions.SetLogins(tsubasaLogins(users)); len(fromReg) > 0 {
		for _, u := range fromReg {
			if !slices.Contains(replaced, u) {
				replaced = append(replaced, u)
			}
		}
	}
	return replaced, nil
}

func diffReplacedPeers(oldPeers, newPeers []relay.Peer) []string {
	oldByName := make(map[string][][]byte, len(oldPeers))
	for _, p := range oldPeers {
		oldByName[p.Name] = append(oldByName[p.Name], p.PSK)
	}
	newByName := make(map[string][][]byte, len(newPeers))
	for _, p := range newPeers {
		newByName[p.Name] = append(newByName[p.Name], p.PSK)
	}
	var replaced []string
	for name, oldPSKs := range oldByName {
		newPSKs, stillPresent := newByName[name]
		if !stillPresent {
			continue
		}
		for _, oldPSK := range oldPSKs {
			found := false
			for _, newPSK := range newPSKs {
				if bytes.Equal(oldPSK, newPSK) {
					found = true
					break
				}
			}
			if !found {
				replaced = append(replaced, name)
				break
			}
		}
	}
	return replaced
}

// CloseUserSessions cuts any remaining stream sessions (and, if not already
// removed by UpdateUsers, relay tunnel sessions) of users not in keep.
func (h *Inbound) CloseUserSessions(keep map[string]struct{}) int {
	h.usersMu.Lock()
	defer h.usersMu.Unlock()

	cut := h.sessions.CloseUsers(keep)

	h.mu.Lock()
	running := h.server != nil
	h.mu.Unlock()
	if !running || len(h.peers) == 0 {
		return cut
	}

	needsReload := false
	keptPeers := make([]relay.Peer, 0, len(h.peers))
	for _, p := range h.peers {
		if _, ok := keep[p.Name]; ok {
			keptPeers = append(keptPeers, p)
		} else {
			needsReload = true
		}
	}
	if !needsReload {
		return cut
	}

	if len(keptPeers) > 0 || h.sharedPassword != "" {
		if res, err := h.users.Reload(keptPeers); err == nil {
			h.peers = keptPeers
			h.cfg.Peers = keptPeers
			cut += res.SessionsClosed
		}
		return cut
	}

	// No shared password and every user was removed: mark all peers refused so
	// relay.Users.Reload closes their active sessions without hitting the
	// empty-peer-list validation error.
	refused := slices.Clone(h.peers)
	for i := range refused {
		refused[i].Refuse = "removed"
	}
	if res, err := h.users.Reload(refused); err == nil {
		h.peers = refused
		h.cfg.Peers = refused
		cut += res.SessionsClosed
	}
	return cut
}

// KickUserSessions disconnects a single enabled user's active tsubasa tunnel
// sessions and streams on demand without locking them out.
func (h *Inbound) KickUserSessions(user string) int {
	if user == "" {
		return 0
	}
	h.usersMu.Lock()
	defer h.usersMu.Unlock()

	kicked := h.sessions.KickUserSessions(user)

	h.mu.Lock()
	running := h.server != nil
	h.mu.Unlock()
	if !running {
		return kicked
	}

	matched := false
	kickedPeers := slices.Clone(h.peers)
	for i := range kickedPeers {
		if kickedPeers[i].Name == user && kickedPeers[i].Refuse == "" {
			kickedPeers[i].Refuse = "kicked"
			matched = true
		}
	}
	if !matched {
		return kicked
	}
	if res, err := h.users.Reload(kickedPeers); err == nil {
		kicked += res.SessionsClosed
	}
	// Restore the user immediately so they can reconnect without lockout.
	_, _ = h.users.Reload(h.peers)
	return kicked
}
