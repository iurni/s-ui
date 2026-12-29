package database

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/alireza0/s-ui/database/model"

	"gorm.io/driver/sqlite"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"
)

// A row in every table the schema describes, so a dropped table shows up as a
// missing row rather than as an empty database nobody notices until a restore.
func seedEveryTable(t *testing.T) {
	t.Helper()

	rows := []any{
		// The settings table used to be filled in by the per-migration flags
		// the old InitDB wrote; migrations record the version instead, and
		// that is what a live database carries here.
		&model.Setting{Key: "version", Value: "1.6.2"},
		&model.Tls{Name: "cert", Server: json.RawMessage(`{"enabled":true}`), Client: json.RawMessage(`{}`)},
		&model.Inbound{Type: "vless", Tag: "in-1", Options: json.RawMessage(`{}`), OutJson: json.RawMessage(`{}`)},
		&model.Outbound{Type: "direct", Tag: "out-1", Options: json.RawMessage(`{}`)},
		&model.Service{Type: "derp", Tag: "svc-1", Options: json.RawMessage(`{}`)},
		&model.Endpoint{Type: "wireguard", Tag: "ep-1", Options: json.RawMessage(`{}`)},
		&model.RouteRule{Name: "sniff", Rule: json.RawMessage(`{"action":"sniff"}`)},
		&model.DnsServer{Type: "local", Tag: "local", Options: json.RawMessage(`{}`)},
		&model.DnsRule{Name: "ads", Rule: json.RawMessage(`{"domain":["ads.example"],"action":"reject"}`)},
		&model.Tokens{UserId: 1, Token: "a-token", Desc: "for the test", Expiry: 0},
		&model.Stats{DateTime: 1, Resource: "user", Tag: "someone", Direction: true, Traffic: 42},
		&model.Client{Name: "someone", Enable: true, Config: json.RawMessage(`{}`), Inbounds: json.RawMessage(`[]`), Links: json.RawMessage(`[]`)},
		&model.Changes{DateTime: 1, Actor: "admin", Key: "clients", Action: "new", Obj: json.RawMessage(`"someone"`)},
		&model.Session{Token: "a-session", Username: "admin", Expiry: 1},
	}
	for _, row := range rows {
		if err := db.Create(row).Error; err != nil {
			t.Fatalf("seeding %T: %v", row, err)
		}
	}
}

func openBackup(t *testing.T, contents []byte) *gorm.DB {
	t.Helper()
	path := filepath.Join(t.TempDir(), "restored.db")
	if err := os.WriteFile(path, contents, 0o600); err != nil {
		t.Fatal(err)
	}
	restored, err := gorm.Open(sqlite.Open(path), &gorm.Config{Logger: gormlogger.Discard})
	if err != nil {
		t.Fatalf("opening the backup: %v", err)
	}
	t.Cleanup(func() {
		if sqlDB, e := restored.DB(); e == nil {
			_ = sqlDB.Close()
		}
	})
	return restored
}

// The schema drift: InitDB migrated eleven models while GetDb backed up nine,
// so services and API tokens were absent from every backup.
func TestBackupCarriesEveryTable(t *testing.T) {
	if err := InitDB(filepath.Join(t.TempDir(), "test.db")); err != nil {
		t.Fatal(err)
	}
	seedEveryTable(t)

	contents, err := GetDb("")
	if err != nil {
		t.Fatalf("GetDb: %v", err)
	}
	restored := openBackup(t, contents)

	for _, table := range schema() {
		var live, backed int64
		if err := db.Table(table.name).Count(&live).Error; err != nil {
			t.Fatalf("counting live %s: %v", table.name, err)
		}
		if err := restored.Table(table.name).Count(&backed).Error; err != nil {
			t.Errorf("table %q is missing from the backup: %v", table.name, err)
			continue
		}
		if live == 0 {
			t.Errorf("table %q had no rows to back up; the fixture needs one", table.name)
		}
		// A session is a login to this panel. Whoever reads a backup that
		// held one would be handed that login along with it.
		if table.copyRows == nil {
			if backed != 0 {
				t.Errorf("table %q is not part of a backup, yet the backup has %d of its rows", table.name, backed)
			}
			continue
		}
		if backed != live {
			t.Errorf("table %q: backup has %d rows, live database has %d", table.name, backed, live)
		}
	}
}

// The enable column defaults to true and gorm's Create puts a column default
// where a struct holds the zero value, so a disabled inbound was written to the
// backup as enabled and the core started it again after a restore.
func TestBackupKeepsDisabledInboundsDisabled(t *testing.T) {
	if err := InitDB(filepath.Join(t.TempDir(), "test.db")); err != nil {
		t.Fatal(err)
	}
	for _, tag := range []string{"in-on", "in-off"} {
		if err := db.Create(&model.Inbound{Type: "mixed", Tag: tag, Enable: true}).Error; err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Model(&model.Inbound{}).Where("tag = ?", "in-off").Update("enable", false).Error; err != nil {
		t.Fatal(err)
	}

	contents, err := GetDb("")
	if err != nil {
		t.Fatalf("GetDb: %v", err)
	}
	restored := openBackup(t, contents)

	for tag, want := range map[string]bool{"in-on": true, "in-off": false} {
		var inbound model.Inbound
		if err := restored.Where("tag = ?", tag).First(&inbound).Error; err != nil {
			t.Fatalf("reading %s from the backup: %v", tag, err)
		}
		if inbound.Enable != want {
			t.Errorf("inbound %q: enable is %v in the backup, %v in the live database", tag, inbound.Enable, want)
		}
	}
}

// exclude must skip exactly the named tables and nothing else.
func TestBackupExcludesOnlyWhatWasAsked(t *testing.T) {
	if err := InitDB(filepath.Join(t.TempDir(), "test.db")); err != nil {
		t.Fatal(err)
	}
	seedEveryTable(t)

	contents, err := GetDb("stats,changes")
	if err != nil {
		t.Fatalf("GetDb: %v", err)
	}
	restored := openBackup(t, contents)

	for _, name := range []string{"stats", "changes"} {
		var count int64
		if err := restored.Table(name).Count(&count).Error; err != nil {
			t.Errorf("excluded table %q should still exist but be empty: %v", name, err)
			continue
		}
		if count != 0 {
			t.Errorf("excluded table %q still holds %d rows", name, count)
		}
	}

	// Everything not named must survive.
	for _, name := range []string{"clients", "inbounds", "services", "tokens"} {
		var count int64
		if err := restored.Table(name).Count(&count).Error; err != nil {
			t.Errorf("counting %s: %v", name, err)
			continue
		}
		if count == 0 {
			t.Errorf("table %q was dropped even though it was not excluded", name)
		}
	}
}

// The temp path used the layout "20060102-200203", a typo for "150405", so
// every call in a period rendered the same name and two downloads collided.
func TestBackupsDoNotShareATempFile(t *testing.T) {
	if err := InitDB(filepath.Join(t.TempDir(), "test.db")); err != nil {
		t.Fatal(err)
	}
	seedEveryTable(t)

	first, err := GetDb("")
	if err != nil {
		t.Fatalf("first GetDb: %v", err)
	}
	second, err := GetDb("")
	if err != nil {
		t.Fatalf("second GetDb: %v", err)
	}
	if len(first) == 0 || len(second) == 0 {
		t.Fatalf("a backup came back empty: %d and %d bytes", len(first), len(second))
	}

	// A shared temp file leaves one of them truncated or gone.
	for i, contents := range [][]byte{first, second} {
		restored := openBackup(t, contents)
		var count int64
		if err := restored.Table("clients").Count(&count).Error; err != nil {
			t.Errorf("backup %d is not a usable database: %v", i+1, err)
			continue
		}
		if count == 0 {
			t.Errorf("backup %d lost its clients", i+1)
		}
	}
}

// GetDb leaves no scratch files next to the binary.
func TestBackupCleansUpAfterItself(t *testing.T) {
	if err := InitDB(filepath.Join(t.TempDir(), "test.db")); err != nil {
		t.Fatal(err)
	}
	dir, err := filepath.Abs(filepath.Dir(os.Args[0]))
	if err != nil {
		t.Fatal(err)
	}
	before := backupTempFiles(t, dir)

	if _, err := GetDb(""); err != nil {
		t.Fatalf("GetDb: %v", err)
	}

	if after := backupTempFiles(t, dir); len(after) != len(before) {
		t.Errorf("GetDb left scratch files behind: %v", after)
	}
}

func backupTempFiles(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var found []string
	for _, e := range entries {
		if strings.Contains(e.Name(), "-backup-") {
			found = append(found, e.Name())
		}
	}
	return found
}

func TestBackupLargeStatsAndZeroTrafficRate(t *testing.T) {
	if err := InitDB(filepath.Join(t.TempDir(), "test.db")); err != nil {
		t.Fatal(err)
	}
	// Seed 6,000 stats rows (exceeds SQLite 32,766 bind-variable cap if unbatched)
	// plus inbound/outbound with zero traffic_rate and enable=false.
	stats := make([]model.Stats, 0, 6000)
	for i := 0; i < 6000; i++ {
		stats = append(stats, model.Stats{
			DateTime:  int64(1000000 + i*60),
			Resource:  "user",
			Tag:       fmt.Sprintf("u-%d", i%50),
			Direction: i%2 == 0,
			Traffic:   int64(i + 1),
		})
	}
	if err := db.CreateInBatches(&stats, 500).Error; err != nil {
		t.Fatal(err)
	}
	inb := model.Inbound{Type: "mixed", Tag: "in-zero-off", Enable: true, TrafficRate: 1}
	if err := db.Create(&inb).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Model(&model.Inbound{}).Where("id = ?", inb.Id).Updates(map[string]any{"enable": false, "traffic_rate": 0}).Error; err != nil {
		t.Fatal(err)
	}
	out := model.Outbound{Type: "direct", Tag: "out-zero", TrafficRate: 1}
	if err := db.Create(&out).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Model(&model.Outbound{}).Where("id = ?", out.Id).Update("traffic_rate", 0).Error; err != nil {
		t.Fatal(err)
	}

	contents, err := GetDb("")
	if err != nil {
		t.Fatalf("GetDb with 6000 stats rows: %v", err)
	}
	var streamed bytes.Buffer
	if err := WriteDb(&streamed, ""); err != nil {
		t.Fatalf("WriteDb with 6000 stats rows: %v", err)
	}
	if streamed.Len() == 0 {
		t.Fatal("WriteDb produced empty output")
	}

	for name, raw := range map[string][]byte{"GetDb": contents, "WriteDb": streamed.Bytes()} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), name+".db")
			if err := os.WriteFile(path, raw, 0o600); err != nil {
				t.Fatal(err)
			}
			if err := validateImport(path); err != nil {
				t.Fatalf("validateImport(%s): %v", name, err)
			}
			restored := openBackup(t, raw)
			var count int64
			if err := restored.Model(&model.Stats{}).Count(&count).Error; err != nil {
				t.Fatal(err)
			}
			if count != 6000 {
				t.Fatalf("stats count = %d, want 6000", count)
			}
			var gotIn model.Inbound
			if err := restored.Where("tag = ?", "in-zero-off").First(&gotIn).Error; err != nil {
				t.Fatal(err)
			}
			if gotIn.Enable || gotIn.TrafficRate != 0 {
				t.Fatalf("inbound zero values lost: enable=%v traffic_rate=%v", gotIn.Enable, gotIn.TrafficRate)
			}
			var gotOut model.Outbound
			if err := restored.Where("tag = ?", "out-zero").First(&gotOut).Error; err != nil {
				t.Fatal(err)
			}
			if gotOut.TrafficRate != 0 {
				t.Fatalf("outbound zero traffic_rate lost: got %v", gotOut.TrafficRate)
			}
		})
	}
}

func TestInitDBPragmasAndDedupSkip(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "pragmas.db")
	if err := InitDB(dbPath); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if sqlDB, err := db.DB(); err == nil {
			_ = sqlDB.Close()
		}
	})

	var syncMode, cacheSize int
	if err := db.Raw("PRAGMA synchronous").Scan(&syncMode).Error; err != nil {
		t.Fatal(err)
	}
	if syncMode != 1 {
		t.Fatalf("PRAGMA synchronous = %d, want 1 (NORMAL)", syncMode)
	}
	if err := db.Raw("PRAGMA cache_size").Scan(&cacheSize).Error; err != nil {
		t.Fatal(err)
	}
	if cacheSize != -4000 {
		t.Fatalf("PRAGMA cache_size = %d, want -4000", cacheSize)
	}

	// Verify duplicate settings.key is still allowed (index must be non-unique).
	if err := db.Create(&model.Setting{Key: "config", Value: `{"a":1}`}).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Create(&model.Setting{Key: "config", Value: `{"a":2}`}).Error; err != nil {
		t.Fatalf("settings.key must allow duplicates (non-unique index): %v", err)
	}

	// Verify expected indexes exist on hot tables.
	hasIndex := func(table string, wantSubstr string) bool {
		var list []struct {
			Name string `gorm:"column:name"`
		}
		if err := db.Raw("PRAGMA index_list('" + table + "')").Scan(&list).Error; err != nil {
			t.Fatal(err)
		}
		for _, idx := range list {
			if strings.Contains(idx.Name, wantSubstr) {
				return true
			}
		}
		return false
	}
	for _, check := range [][2]string{
		{"settings", "key"},
		{"users", "username"},
		{"sessions", "username"},
		{"sessions", "expiry"},
		{"changes", "date_time"},
		{"changes", "actor"},
		{"changes", "key"},
		{"tokens", "user_id"},
		{"clients", "idx_clients_delay_start"},
		{"clients", "idx_clients_auto_reset"},
	} {
		if !hasIndex(check[0], check[1]) {
			t.Errorf("table %s missing expected index matching %q", check[0], check[1])
		}
	}

	// Validate schema passes validateImport (no semicolons in sqlite_master).
	if err := db.Exec("PRAGMA wal_checkpoint(TRUNCATE)").Error; err != nil {
		t.Fatal(err)
	}
	if err := validateImport(dbPath); err != nil {
		t.Fatalf("validateImport failed with new indexes: %v", err)
	}

	// dedupStats skips immediately when idx_stats_bucket exists, and still deduplicates a legacy DB without it.
	legacyPath := filepath.Join(t.TempDir(), "legacy.db")
	rawLegacy, err := gorm.Open(sqlite.Open(legacyPath), &gorm.Config{Logger: gormlogger.Discard})
	if err != nil {
		t.Fatal(err)
	}
	if err := rawLegacy.Exec(`CREATE TABLE stats (id INTEGER PRIMARY KEY AUTOINCREMENT, date_time INTEGER, resource TEXT, tag TEXT, direction NUMERIC, traffic INTEGER)`).Error; err != nil {
		t.Fatal(err)
	}
	if err := rawLegacy.Exec(`INSERT INTO stats (date_time, resource, tag, direction, traffic) VALUES (100, 'user', 'a', 1, 10), (100, 'user', 'a', 1, 25)`).Error; err != nil {
		t.Fatal(err)
	}
	if sqlDB, e := rawLegacy.DB(); e == nil {
		_ = sqlDB.Close()
	}
	if err := InitDB(legacyPath); err != nil {
		t.Fatalf("InitDB on legacy duplicate stats: %v", err)
	}
	var merged model.Stats
	if err := db.Where("tag = ?", "a").First(&merged).Error; err != nil {
		t.Fatal(err)
	}
	if merged.Traffic != 35 {
		t.Fatalf("legacy duplicate traffic = %d, want 35", merged.Traffic)
	}
}
