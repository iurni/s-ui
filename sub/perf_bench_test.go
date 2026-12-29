package sub

import (
	"encoding/json"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/alireza0/s-ui/database"
	"github.com/alireza0/s-ui/database/model"
)

func seedSubBenchDB(b *testing.B) string {
	b.Helper()
	if err := database.InitDB(filepath.Join(b.TempDir(), "sub-bench.db")); err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() {
		if db := database.GetDB(); db != nil {
			if sqlDB, err := db.DB(); err == nil {
				_ = sqlDB.Close()
			}
		}
	})
	db := database.GetDB()

	inIds := make([]uint, 0, 10)
	links := make([]map[string]string, 0, 10)
	for i := 0; i < 10; i++ {
		tag := fmt.Sprintf("vless-%02d", i)
		enable := i != 9 // 1 disabled inbound
		inb := model.Inbound{
			Type:        "vless",
			Tag:         tag,
			Enable:      enable,
			TrafficRate: 1,
			Options:     json.RawMessage(fmt.Sprintf(`{"listen":"::","listen_port":%d}`, 21000+i)),
			Addrs:       json.RawMessage(fmt.Sprintf(`[{"server":"node%d.example.com","server_port":%d,"remark":"Node %d"}]`, i, 21000+i, i)),
			OutJson:     json.RawMessage(fmt.Sprintf(`{"type":"vless","tag":%q,"server":"node%d.example.com","server_port":%d}`, tag, i, 21000+i)),
		}
		if err := db.Create(&inb).Error; err != nil {
			b.Fatal(err)
		}
		inIds = append(inIds, inb.Id)
		links = append(links, map[string]string{
			"type":   "local",
			"remark": tag,
			"uri":    fmt.Sprintf("vless://11111111-1111-1111-1111-111111111111@node%d.example.com:%d#%s", i, 21000+i, tag),
		})
	}
	inIdsJSON, _ := json.Marshal(inIds)
	linksJSON, _ := json.Marshal(links)
	client := model.Client{
		Enable:   true,
		Name:     "alice",
		Desc:     "VIP",
		Config:   json.RawMessage(`{"vless":{"uuid":"11111111-1111-1111-1111-111111111111"}}`),
		Inbounds: inIdsJSON,
		Links:    linksJSON,
		Volume:   10 << 30,
		Up:       1 << 20,
		Down:     5 << 20,
	}
	if err := db.Create(&client).Error; err != nil {
		b.Fatal(err)
	}
	return client.Name
}

func BenchmarkSubGetSubs(b *testing.B) {
	subId := seedSubBenchDB(b)
	svc := &SubService{}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, _, err := svc.GetSubs(subId); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkSubGetJson(b *testing.B) {
	subId := seedSubBenchDB(b)
	svc := &JsonService{}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, _, err := svc.GetJson(subId, ""); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkSubGetClash(b *testing.B) {
	subId := seedSubBenchDB(b)
	svc := &ClashService{}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, _, err := svc.GetClash(subId); err != nil {
			b.Fatal(err)
		}
	}
}
