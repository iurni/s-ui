package mieru

import (
	"github.com/alireza0/s-ui/core/usersession"

	"github.com/sagernet/sing-box/option"

	"github.com/enfein/mieru/v3/pkg/appctl/appctlcommon"
)

func mieruLogins(users []option.MieruUser) []usersession.Login {
	logins := make([]usersession.Login, 0, len(users))
	for _, u := range users {
		logins = append(logins, usersession.Login{User: u.Name, Credential: u.Password})
	}
	return logins
}

// UpdateUsers atomically updates the server's accepted users via
// mux.SetServerUsers without interrupting unchanged users' active sessions.
// Users whose password changed have their existing sessions cut immediately and
// their names returned so routed connections can be closed as well.
func (h *Inbound) UpdateUsers(users []option.MieruUser) ([]string, error) {
	pbUsers, err := buildMieruUsers(users)
	if err != nil {
		return nil, err
	}

	h.usersMu.Lock()
	defer h.usersMu.Unlock()

	h.serverConfig.Users = pbUsers
	h.setAllowedUsers(users)

	h.mu.Lock()
	mux := h.mux
	h.mu.Unlock()
	if mux != nil {
		mux.SetServerUsers(appctlcommon.UserListToMap(pbUsers))
	}

	// Cut sessions opened with a replaced password and return those users so
	// core/inbound_users.go closes their routed connections too.
	return h.sessions.SetLogins(mieruLogins(users)), nil
}

// CloseUserSessions cuts both TCP underlay carriers and active sessions of
// users that are no longer in keep.
func (h *Inbound) CloseUserSessions(keep map[string]struct{}) int {
	return h.sessions.CloseUsers(keep)
}

// KickUserSessions disconnects all active sessions and TCP underlay carriers of
// a single enabled user without locking them out.
func (h *Inbound) KickUserSessions(user string) int {
	return h.sessions.KickUserSessions(user)
}
