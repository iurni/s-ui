package sub

import (
	"encoding/base64"
	"encoding/json"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/alireza0/s-ui/database"
	"github.com/alireza0/s-ui/database/model"
	"github.com/alireza0/s-ui/service"

	"gopkg.in/yaml.v3"
)

func TestParseCustomHeaders(t *testing.T) {
	testCases := []struct {
		name string
		in   string
		want []customHeader
	}{
		{"empty string", "", nil},
		{"whitespace only", "   \n\t  \r\n   ", nil},
		{"comment", "# 424242", nil},
		{
			"extra spaces",
			"\n\tannounce :  42! \n\tannounce-url: t.me/4242\n\t",
			[]customHeader{{"announce", "42!"}, {"announce-url", "t.me/4242"}},
		},
		{
			"values keep their colons",
			"Profile-Web-Page-Url: https://sub.example.com:8443/login?redirect=https://a.com",
			[]customHeader{{"Profile-Web-Page-Url", "https://sub.example.com:8443/login?redirect=https://a.com"}},
		},
		{
			"crlf line endings and comments",
			"# header 1\r\nX-Custom: value1\r\n// comment 2\r\nX-Other: value2\r\n",
			[]customHeader{{"X-Custom", "value1"}, {"X-Other", "value2"}},
		},
		{
			"malformed lines are skipped",
			"random text without colon\n: missing key\nempty value: \n:\nvalid-key: ok\n",
			[]customHeader{{"valid-key", "ok"}},
		},
		{
			// A name an HTTP header cannot carry would go out malformed.
			"invalid names are skipped",
			"Bad Name: x\nBad(Name): x\nGood-Name: x\n",
			[]customHeader{{"Good-Name", "x"}},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			if got := parseCustomHeaders(tc.in); !reflect.DeepEqual(got, tc.want) {
				t.Errorf("got %+v, want %+v", got, tc.want)
			}
		})
	}
}

func TestSubCacheZeroStalenessOnMarkUpdated(t *testing.T) {
	if err := database.InitDB(filepath.Join(t.TempDir(), "sub-cache.db")); err != nil {
		t.Fatal(err)
	}
	db := database.GetDB()

	in1 := model.Inbound{
		Type:    "vless",
		Tag:     "in-one",
		Enable:  true,
		Addrs:   json.RawMessage(`[{"server":"a.example.com","server_port":443}]`),
		OutJson: json.RawMessage(`{"type":"vless","tag":"in-one","server":"a.example.com","server_port":443}`),
		Options: json.RawMessage(`{"listen_port":443}`),
	}
	in2 := model.Inbound{
		Type:    "vless",
		Tag:     "in-two",
		Enable:  true,
		Addrs:   json.RawMessage(`[{"server":"b.example.com","server_port":443}]`),
		OutJson: json.RawMessage(`{"type":"vless","tag":"in-two","server":"b.example.com","server_port":443}`),
		Options: json.RawMessage(`{"listen_port":444}`),
	}
	if err := db.Create(&in1).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Create(&in2).Error; err != nil {
		t.Fatal(err)
	}
	client := model.Client{
		Enable:   true,
		Name:     "alice",
		Remark:   "VIP",
		Config:   json.RawMessage(`{"vless":{"uuid":"11111111-1111-1111-1111-111111111111"}}`),
		Inbounds: json.RawMessage(`[1,2]`),
		Links: json.RawMessage(`[
			{"type":"local","remark":"in-one","uri":"vless://11111111-1111-1111-1111-111111111111@a.example.com:443#in-one"},
			{"type":"local","remark":"in-two","uri":"vless://11111111-1111-1111-1111-111111111111@b.example.com:443#in-two"}
		]`),
	}
	if err := db.Create(&client).Error; err != nil {
		t.Fatal(err)
	}

	subSvc := &SubService{}
	jsonSvc := &JsonService{}
	clashSvc := &ClashService{}

	// Warm caches & verify initial output.
	res, _, err := subSvc.GetSubs("alice")
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := base64.StdEncoding.DecodeString(*res)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(decoded), "in-two") {
		t.Fatalf("expected in-two initially, got %q", decoded)
	}

	// Mutate settings and disable in-two, then call service.MarkUpdated().
	if err := db.Create(&model.Setting{Key: "subEncode", Value: "false"}).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Create(&model.Setting{Key: "subClashUdp", Value: "true"}).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Create(&model.Setting{Key: "subJsonExt", Value: `{"log":{"level":"warn"}}`}).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Model(&model.Inbound{}).Where("tag = ?", "in-two").Update("enable", false).Error; err != nil {
		t.Fatal(err)
	}
	service.MarkUpdated()

	// All 3 formats must observe the mutations immediately without staleness.
	res2, _, err := subSvc.GetSubs("alice")
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(*res2, "in-two") || !strings.Contains(*res2, "vless://") {
		t.Fatalf("GetSubs did not observe subEncode=false + disabled in-two: %q", *res2)
	}

	jsonRes, _, err := jsonSvc.GetJson("alice", "")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(*jsonRes, `"warn"`) || strings.Contains(*jsonRes, "in-two") {
		t.Fatalf("GetJson did not observe subJsonExt + disabled in-two: %s", *jsonRes)
	}

	clashRes, _, err := clashSvc.GetClash("alice")
	if err != nil {
		t.Fatal(err)
	}
	var parsed struct {
		Proxies []map[string]interface{} `yaml:"proxies"`
	}
	if err := yaml.Unmarshal([]byte(*clashRes), &parsed); err != nil {
		t.Fatal(err)
	}
	if len(parsed.Proxies) != 1 || parsed.Proxies[0]["udp"] != true {
		t.Fatalf("GetClash did not observe subClashUdp=true + disabled in-two: %+v", parsed.Proxies)
	}

	// Race-free concurrent access across all three endpoints.
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 10; j++ {
				if _, _, err := subSvc.GetSubs("alice"); err != nil {
					t.Errorf("concurrent GetSubs: %v", err)
				}
				if _, _, err := jsonSvc.GetJson("alice", ""); err != nil {
					t.Errorf("concurrent GetJson: %v", err)
				}
				if _, _, err := clashSvc.GetClash("alice"); err != nil {
					t.Errorf("concurrent GetClash: %v", err)
				}
			}
		}()
	}
	wg.Wait()
}

func TestSubServerMaxHeaderBytes(t *testing.T) {
	if err := database.InitDB(filepath.Join(t.TempDir(), "sub-srv.db")); err != nil {
		t.Fatal(err)
	}
	db := database.GetDB()
	if err := db.Create(&model.Setting{Key: "subListen", Value: "127.0.0.1"}).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Create(&model.Setting{Key: "subPort", Value: "0"}).Error; err != nil {
		t.Fatal(err)
	}

	srv := NewServer()
	if err := srv.Start(); err != nil {
		t.Fatalf("sub server Start: %v", err)
	}
	defer srv.Stop()

	if srv.httpServer.MaxHeaderBytes != 64<<10 {
		t.Fatalf("MaxHeaderBytes = %d, want %d", srv.httpServer.MaxHeaderBytes, 64<<10)
	}
}
