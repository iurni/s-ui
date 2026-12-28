package migration

import (
	"encoding/json"
	"testing"

	"github.com/alireza0/s-ui/config"
	"github.com/alireza0/s-ui/database/model"
)

func TestMigrateDbBackfillsMieruAndTsubasaClients(t *testing.T) {
	db := openLegacyDB(t)

	rows := []any{
		&model.Setting{Key: "version", Value: config.GetVersion()},
		&model.Client{
			Name:     "alice",
			Enable:   true,
			Config:   json.RawMessage(`{"vless":{"name":"alice","uuid":"11111111-1111-1111-1111-111111111111"}}`),
			Inbounds: json.RawMessage(`[]`),
			Links:    json.RawMessage(`[]`),
		},
		&model.Client{
			Name:     "bob",
			Enable:   true,
			Config:   json.RawMessage(`{"mieru":{"name":"bob","password":"kept-password"}}`),
			Inbounds: json.RawMessage(`[]`),
			Links:    json.RawMessage(`[]`),
		},
	}
	for _, row := range rows {
		if err := db.Create(row).Error; err != nil {
			t.Fatalf("seeding %T: %v", row, err)
		}
	}
	closeDB(t, db)

	if err := MigrateDb(); err != nil {
		t.Fatalf("first MigrateDb failed: %v", err)
	}

	db = reopenDB(t)
	aliceCfg := clientConfig(t, db, 1)
	bobCfg := clientConfig(t, db, 2)
	closeDB(t, db)

	aliceMieru := aliceCfg["mieru"]
	if aliceMieru == nil || aliceMieru["name"] != "alice" || aliceMieru["password"] == "" {
		t.Fatalf("alice missing backfilled mieru credentials: %v", aliceMieru)
	}
	aliceTsubasa := aliceCfg["tsubasa"]
	if aliceTsubasa == nil || aliceTsubasa["name"] != "alice" || aliceTsubasa["password"] == "" {
		t.Fatalf("alice missing backfilled tsubasa credentials: %v", aliceTsubasa)
	}

	bobMieru := bobCfg["mieru"]
	if bobMieru == nil || bobMieru["password"] != "kept-password" {
		t.Fatalf("bob existing mieru credentials were overwritten: %v", bobMieru)
	}
	bobTsubasa := bobCfg["tsubasa"]
	if bobTsubasa == nil || bobTsubasa["name"] != "bob" || bobTsubasa["password"] == "" {
		t.Fatalf("bob missing backfilled tsubasa credentials: %v", bobTsubasa)
	}

	// Second run must be a no-op and preserve previously generated passwords.
	if err := MigrateDb(); err != nil {
		t.Fatalf("second MigrateDb failed: %v", err)
	}
	db = reopenDB(t)
	defer closeDB(t, db)
	aliceAfter := clientConfig(t, db, 1)
	if aliceAfter["mieru"]["password"] != aliceMieru["password"] {
		t.Errorf("second MigrateDb changed alice mieru password")
	}
	if aliceAfter["tsubasa"]["password"] != aliceTsubasa["password"] {
		t.Errorf("second MigrateDb changed alice tsubasa password")
	}
}
