package service

import (
	"encoding/json"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/alireza0/s-ui/core"
	"github.com/alireza0/s-ui/database"
	"github.com/alireza0/s-ui/database/model"
)

func initBenchDB(b *testing.B) {
	b.Helper()
	if err := database.InitDB(filepath.Join(b.TempDir(), "bench.db")); err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() {
		if db := database.GetDB(); db != nil {
			if sqlDB, err := db.DB(); err == nil {
				_ = sqlDB.Close()
			}
		}
	})
}

func BenchmarkSaveDrained200Users(b *testing.B) {
	initBenchDB(b)
	db := database.GetDB()
	clients := make([]model.Client, 0, 200)
	for i := 0; i < 200; i++ {
		clients = append(clients, model.Client{
			Enable: true,
			Name:   fmt.Sprintf("user-%03d", i),
			Volume: 1 << 40,
		})
	}
	if err := db.CreateInBatches(clients, 100).Error; err != nil {
		b.Fatal(err)
	}

	svc := &StatsService{}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		now := time.Now().Unix()
		rows := make([]model.Stats, 0, 400)
		for u := 0; u < 200; u++ {
			tag := fmt.Sprintf("user-%03d", u)
			rows = append(rows,
				model.Stats{DateTime: now, Resource: "user", Tag: tag, Direction: true, Traffic: 100},
				model.Stats{DateTime: now, Resource: "user", Tag: tag, Direction: false, Traffic: 500},
			)
		}
		if _, err := svc.saveDrained(rows, true, 60); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkGetStats30Days(b *testing.B) {
	initBenchDB(b)
	db := database.GetDB()
	now := time.Now().Unix()
	const numBuckets = 21600 // 30 days at 120s buckets, 2 rows (up+down) = 43,200 rows
	rows := make([]model.Stats, 0, numBuckets*2)
	for i := 0; i < numBuckets; i++ {
		ts := now - int64(i*120)
		rows = append(rows,
			model.Stats{DateTime: ts, Resource: "user", Tag: "alice", Direction: true, Traffic: 1000},
			model.Stats{DateTime: ts, Resource: "user", Tag: "alice", Direction: false, Traffic: 5000},
		)
	}
	if err := db.CreateInBatches(rows, 500).Error; err != nil {
		b.Fatal(err)
	}

	svc := &StatsService{}
	start := now - 30*86400
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		res, err := svc.GetStats("user", "alice", 24*30, start, now)
		if err != nil {
			b.Fatal(err)
		}
		if res == nil {
			b.Fatal("nil stats")
		}
	}
}

func BenchmarkGetTrafficCalibration(b *testing.B) {
	initBenchDB(b)
	db := database.GetDB()
	for i := 0; i < 20; i++ {
		_ = db.Create(&model.Inbound{Type: "mixed", Tag: fmt.Sprintf("in-%02d", i), Enable: true, TrafficRate: 1}).Error
		_ = db.Create(&model.Outbound{Type: "direct", Tag: fmt.Sprintf("out-%02d", i), TrafficRate: 1}).Error
	}
	prevReader := nicCountersReader
	nicCountersReader = func(filter string) (uint64, uint64, []string, error) {
		return 100000, 200000, []string{"eth0"}, nil
	}
	b.Cleanup(func() {
		nicCountersReader = prevReader
		calibrationMu.Lock()
		calibrationState.loaded = false
		calibrationState.db = nil
		calibrationMu.Unlock()
	})
	recordCalibrationSample(db, 1000, 2000)

	srv := &ServerService{}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = srv.GetTrafficCalibration()
	}
}

func BenchmarkDepleteClientsIdle300(b *testing.B) {
	initBenchDB(b)
	db := database.GetDB()
	clients := make([]model.Client, 0, 300)
	for i := 0; i < 300; i++ {
		clients = append(clients, model.Client{
			Enable: true,
			Name:   fmt.Sprintf("user-%03d", i),
			Volume: 1 << 40,
			Expiry: time.Now().Add(24 * time.Hour).Unix(),
		})
	}
	if err := db.CreateInBatches(clients, 100).Error; err != nil {
		b.Fatal(err)
	}
	svc := &ClientService{}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := svc.DepleteClients(); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkGetDatabaseInfo300Clients(b *testing.B) {
	initBenchDB(b)
	db := database.GetDB()
	clients := make([]model.Client, 0, 300)
	for i := 0; i < 300; i++ {
		clients = append(clients, model.Client{
			Enable: true,
			Name:   fmt.Sprintf("user-%03d", i),
			Up:     1024,
			Down:   4096,
		})
	}
	if err := db.CreateInBatches(clients, 100).Error; err != nil {
		b.Fatal(err)
	}
	srv := &ServerService{}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = srv.GetDatabaseInfo()
	}
}

func BenchmarkInboundGetAll20x300(b *testing.B) {
	initBenchDB(b)
	db := database.GetDB()
	inIds := make([]uint, 0, 20)
	for i := 0; i < 20; i++ {
		inb := model.Inbound{
			Type:        "mixed",
			Tag:         fmt.Sprintf("in-%02d", i),
			Enable:      true,
			TrafficRate: 1,
			Options:     json.RawMessage(fmt.Sprintf(`{"listen":"::","listen_port":%d}`, 20000+i)),
		}
		if err := db.Create(&inb).Error; err != nil {
			b.Fatal(err)
		}
		inIds = append(inIds, inb.Id)
	}
	inbJSON, _ := json.Marshal(inIds)
	clients := make([]model.Client, 0, 300)
	for i := 0; i < 300; i++ {
		clients = append(clients, model.Client{
			Enable:   true,
			Name:     fmt.Sprintf("user-%03d", i),
			Inbounds: inbJSON,
		})
	}
	if err := db.CreateInBatches(clients, 100).Error; err != nil {
		b.Fatal(err)
	}
	svc := &InboundService{}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := svc.GetAll(); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkGetSingboxInfo(b *testing.B) {
	prev := corePtr
	corePtr = core.NewCore()
	if err := corePtr.Start([]byte(`{"log":{"level":"error"}}`)); err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() {
		_ = corePtr.Stop()
		corePtr = prev
	})
	srv := &ServerService{}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = srv.GetSingboxInfo()
	}
}
