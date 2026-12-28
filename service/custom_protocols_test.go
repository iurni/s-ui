package service

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/alireza0/s-ui/core"
)

func TestCustomProtocolInboundHasUserAndMissingUsers(t *testing.T) {
	s := &InboundService{}

	if !s.hasUser("mieru") {
		t.Error("expected hasUser(mieru) to be true")
	}
	if !s.hasUser("tsubasa") {
		t.Error("expected hasUser(tsubasa) to be true")
	}

	if !s.missingUsers("mieru", json.RawMessage(`{"type":"mieru","listen_port":8443}`)) {
		t.Error("mieru without users must be treated as missing users")
	}
	if s.missingUsers("mieru", json.RawMessage(`{"type":"mieru","listen_port":8443,"users":[{"name":"a","password":"p"}]}`)) {
		t.Error("mieru with users must not be treated as missing users")
	}

	if !s.missingUsers("tsubasa", json.RawMessage(`{"type":"tsubasa","listen_port":9000}`)) {
		t.Error("tsubasa without password or users must be treated as missing users")
	}
	if s.missingUsers("tsubasa", json.RawMessage(`{"type":"tsubasa","listen_port":9000,"password":"shared"}`)) {
		t.Error("tsubasa with shared password must not be treated as missing users")
	}
	if s.missingUsers("tsubasa", json.RawMessage(`{"type":"tsubasa","listen_port":9000,"users":[{"name":"a","password":"p"}]}`)) {
		t.Error("tsubasa with users must not be treated as missing users")
	}
}

func TestOutboundSaveBoundsMieruDashServerPorts(t *testing.T) {
	db := clientTestDB(t)
	prev := corePtr
	corePtr = core.NewCore()
	t.Cleanup(func() { corePtr = prev })

	outbounds := OutboundService{}
	valid := json.RawMessage(`{"type":"mieru","tag":"mieru-ok","server":"192.0.2.1","transport":"TCP","username":"u","password":"p","server_ports":["20000-20010","30000-30005"]}`)
	if err := outbounds.Save(db, "new", valid); err != nil {
		t.Fatalf("valid mieru dash server_ports refused: %v", err)
	}

	oversized := json.RawMessage(`{"type":"mieru","tag":"mieru-too-wide","server":"192.0.2.1","transport":"TCP","username":"u","password":"p","server_ports":["1-65535","1-10"]}`)
	err := outbounds.Save(db, "new", oversized)
	if err == nil || !strings.Contains(err.Error(), "server_ports") {
		t.Fatalf("oversized mieru dash server_ports should be rejected, got err=%v", err)
	}
}
