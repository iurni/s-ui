package service

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	"github.com/alireza0/s-ui/database/model"
	gnet "github.com/shirou/gopsutil/v4/net"
)

// The figures api/status reports are named in its query string. A name that
// occurs again must cost nothing more: a 1 MB query repeating a single name
// used to occupy a CPU for half a minute, long after the client had left.
func TestGetStatusCollectsEachFigureOnce(t *testing.T) {
	s := &ServerService{}
	status := *s.GetStatus("sys,mem,sys,,nope,mem")
	if len(status) != 2 || status["sys"] == nil || status["mem"] == nil {
		t.Fatalf("GetStatus returned %v, want exactly sys and mem", status)
	}

	once := testing.AllocsPerRun(5, func() { s.GetStatus("sys") })
	repeated := testing.AllocsPerRun(5, func() { s.GetStatus(strings.Repeat("sys,", 200) + strings.Repeat(",", 200)) })
	if repeated > 10*once {
		t.Fatalf("200 x sys made %.0f allocations, one sys makes %.0f: the figure is collected per repetition", repeated, once)
	}
}

func TestServerServiceNoPanicOnEmptySlicesOrShortAddr(t *testing.T) {
	s := &ServerService{}

	// GetSingboxInfo must not panic when corePtr is nil and must report non-zero Alloc via runtime/metrics.
	prevCore := corePtr
	corePtr = nil
	t.Cleanup(func() { corePtr = prevCore })

	sbInfo := s.GetSingboxInfo()
	if sbInfo["running"] != false {
		t.Fatalf("running = %v, want false when corePtr == nil", sbInfo["running"])
	}
	stats := sbInfo["stats"].(map[string]interface{})
	if alloc, _ := stats["Alloc"].(uint64); alloc == 0 {
		t.Fatalf("expected non-zero Alloc from runtime/metrics, got %v", stats["Alloc"])
	}

	sysInfo := s.GetSystemInfo()
	if appMem, _ := sysInfo["appMem"].(uint64); appMem == 0 {
		t.Fatalf("expected non-zero appMem from runtime/metrics, got %v", sysInfo["appMem"])
	}

	// Short non-IPv4 addresses ("::", "::1", "") and uppercase "FE80::1" must not panic.
	ifaces := []gnet.InterfaceStat{
		{
			Name:  "eth0",
			Flags: []string{"up", "broadcast", "multicast"},
			Addrs: []gnet.InterfaceAddr{
				{Addr: "192.0.2.10/24"},
				{Addr: "::"},
				{Addr: "::1"},
				{Addr: ""},
				{Addr: "fe80::1/64"},
				{Addr: "FE80::2/64"},
				{Addr: "2001:db8::1/64"},
			},
		},
	}
	ipv4, ipv6 := classifyInterfaceAddrs(ifaces)
	if !reflect.DeepEqual(ipv4, []string{"192.0.2.10/24"}) {
		t.Fatalf("ipv4 = %v, want [192.0.2.10/24]", ipv4)
	}
	if !reflect.DeepEqual(ipv6, []string{"::", "::1", "2001:db8::1/64"}) {
		t.Fatalf("ipv6 = %v, want [:: ::1 2001:db8::1/64]", ipv6)
	}

	// GetDatabaseInfo parity on empty clients table and populated tables.
	db := clientTestDB(t)
	emptyInfo := s.GetDatabaseInfo()
	if emptyInfo["clients"] != 0 || emptyInfo["clientUp"] != 0 || emptyInfo["clientDown"] != 0 || emptyInfo["outbounds"] != 1 {
		t.Fatalf("unexpected empty DB info: %+v", emptyInfo)
	}

	createClient(t, db, &model.Client{Name: "u1", Enable: true, Up: 100, TotalUp: 50, Down: 200, TotalDown: 75})
	createClient(t, db, &model.Client{Name: "u2", Enable: true, Up: 10, TotalUp: 5, Down: 20, TotalDown: 15})
	if err := db.Create(&model.Inbound{Type: "mixed", Tag: "in-1", Enable: true, Options: json.RawMessage(`{}`)}).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Create(&model.Service{Type: "derp", Tag: "svc-1", Options: json.RawMessage(`{}`)}).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Create(&model.Endpoint{Type: "wireguard", Tag: "ep-1", Options: json.RawMessage(`{}`)}).Error; err != nil {
		t.Fatal(err)
	}

	popInfo := s.GetDatabaseInfo()
	want := map[string]int64{
		"clients":    2,
		"inbounds":   1,
		"outbounds":  1,
		"services":   1,
		"endpoints":  1,
		"clientUp":   165,
		"clientDown": 310,
	}
	if !reflect.DeepEqual(popInfo, want) {
		t.Fatalf("GetDatabaseInfo = %+v, want %+v", popInfo, want)
	}
}
