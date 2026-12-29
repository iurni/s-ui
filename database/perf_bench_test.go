package database

import (
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/alireza0/s-ui/database/model"
)

func closeBenchDB() {
	if db := GetDB(); db != nil {
		if sqlDB, err := db.DB(); err == nil {
			_ = sqlDB.Close()
		}
	}
}

func BenchmarkInitDBExistingStats10k(b *testing.B) {
	dbPath := filepath.Join(b.TempDir(), "bench.db")
	if err := InitDB(dbPath); err != nil {
		b.Fatal(err)
	}
	db := GetDB()
	now := time.Now().Unix()
	rows := make([]model.Stats, 0, 10000)
	for i := 0; i < 10000; i++ {
		rows = append(rows, model.Stats{
			DateTime:  now - int64(i*60),
			Resource:  "user",
			Tag:       fmt.Sprintf("u-%d", i%50),
			Direction: i%2 == 0,
			Traffic:   1024,
		})
	}
	if err := db.CreateInBatches(rows, 500).Error; err != nil {
		b.Fatal(err)
	}
	closeBenchDB()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := InitDB(dbPath); err != nil {
			b.Fatal(err)
		}
		closeBenchDB()
	}
}

func BenchmarkGetDbBackup2000Stats(b *testing.B) {
	dbPath := filepath.Join(b.TempDir(), "backup.db")
	if err := InitDB(dbPath); err != nil {
		b.Fatal(err)
	}
	defer closeBenchDB()
	db := GetDB()
	now := time.Now().Unix()
	rows := make([]model.Stats, 0, 2000)
	for i := 0; i < 2000; i++ {
		rows = append(rows, model.Stats{
			DateTime:  now - int64(i*60),
			Resource:  "user",
			Tag:       fmt.Sprintf("u-%d", i%20),
			Direction: i%2 == 0,
			Traffic:   2048,
		})
	}
	if err := db.CreateInBatches(rows, 500).Error; err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		data, err := GetDb("")
		if err != nil {
			b.Fatal(err)
		}
		if len(data) == 0 {
			b.Fatal("empty backup")
		}
	}
}
