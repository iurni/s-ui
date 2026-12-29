package service

import (
	"encoding/json"
	"errors"
	"io"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alireza0/s-ui/core"
	"github.com/alireza0/s-ui/database"
	"github.com/alireza0/s-ui/database/model"

	"github.com/sagernet/sing-box/adapter"
	"gorm.io/gorm"
)

func TestApplyTrafficBillingModesAndMultipliers(t *testing.T) {
	drained := core.DrainedStats{
		Stats: []model.Stats{
			{Resource: "inbound", Tag: "in-hk", Direction: false, Traffic: 1000},
			{Resource: "outbound", Tag: "out-direct", Direction: false, Traffic: 1000},
			{Resource: "user", Tag: "alice", Direction: false, Traffic: 1000},
			{Resource: "user", Tag: "alice", Direction: true, Traffic: 500},
			{Resource: "user", Tag: "bob", Direction: false, Traffic: 800},
		},
		UserSamples: []core.UserTrafficSample{
			{User: "alice", Inbound: "in-hk", Outbound: "out-direct", Up: 500, Down: 1000},
			{User: "alice", Inbound: "in-free", Outbound: "out-direct", Up: 200, Down: 400},
			{User: "bob", Inbound: "in-hk", Outbound: "out-relay", Up: 0, Down: 800},
		},
	}

	policy := billingPolicy{
		mode:   BillingModeTwoWay,
		factor: 2.0,
		inboundRates: map[string]float64{
			"in-hk":   1.25,
			"in-free": 0,
		},
		outboundRates: map[string]float64{
			"out-direct": 1.0,
			"out-relay":  2.0,
		},
	}

	billed, rawTotal, billedTotal := applyTrafficBilling(drained, policy)
	if rawTotal != 500+1000+200+400+800 {
		t.Fatalf("rawTotal = %d, want 2900", rawTotal)
	}
	// alice: in-hk -> out-direct = 2 * 1.25 * 1.0 = 2.5x -> up=1250, down=2500; in-free = 0x -> 0
	// bob:   in-hk -> out-relay  = 2 * 1.25 * 2.0 = 5.0x -> down=4000
	if billedTotal != 1250+2500+4000 {
		t.Fatalf("billedTotal = %d, want 7750", billedTotal)
	}

	got := map[string]int64{}
	for _, row := range billed {
		dir := "down"
		if row.Direction {
			dir = "up"
		}
		got[row.Resource+"/"+row.Tag+"/"+dir] += row.Traffic
	}
	// Inbound and outbound stats remain raw.
	if got["inbound/in-hk/down"] != 1000 {
		t.Errorf("inbound/in-hk/down = %d, want raw 1000", got["inbound/in-hk/down"])
	}
	if got["outbound/out-direct/down"] != 1000 {
		t.Errorf("outbound/out-direct/down = %d, want raw 1000", got["outbound/out-direct/down"])
	}
	// User stats reflect multipliers.
	if got["user/alice/up"] != 1250 || got["user/alice/down"] != 2500 {
		t.Errorf("alice billed = up:%d down:%d, want up:1250 down:2500", got["user/alice/up"], got["user/alice/down"])
	}
	if got["user/bob/down"] != 4000 {
		t.Errorf("bob billed down = %d, want 4000", got["user/bob/down"])
	}
}

func TestInboundAndOutboundTrafficRatePersistenceAndConfigStrip(t *testing.T) {
	inSvc := enableTestService(t)
	outSvc := &OutboundService{}
	db := database.GetDB()

	// New inbound with default rate (omitted -> 1), explicit 0 (free), and 1.25.
	saveInbound(t, inSvc, "new", `{"type":"mixed","tag":"in-def","listen":"::","listen_port":11001}`)
	saveInbound(t, inSvc, "new", `{"type":"mixed","tag":"in-zero","traffic_rate":0,"listen":"::","listen_port":11002}`)
	saveInbound(t, inSvc, "new", `{"type":"mixed","tag":"in-rate","traffic_rate":1.25,"listen":"::","listen_port":11003}`)

	// Invalid inbound rates must fail.
	for _, bad := range []string{
		`{"type":"mixed","tag":"in-neg","traffic_rate":-0.5,"listen":"::","listen_port":11004}`,
		`{"type":"mixed","tag":"in-huge","traffic_rate":101,"listen":"::","listen_port":11005}`,
	} {
		tx := db.Begin()
		if err := inSvc.Save(tx, "new", json.RawMessage(bad), "", "localhost"); err == nil {
			tx.Rollback()
			t.Fatalf("expected error for invalid inbound payload %s", bad)
		}
		tx.Rollback()
	}

	// Verify DB values including explicit 0.
	checkInRate := func(tag string, want float64) uint {
		t.Helper()
		var row model.Inbound
		if err := db.Where("tag = ?", tag).First(&row).Error; err != nil {
			t.Fatal(err)
		}
		if row.TrafficRate != want {
			t.Fatalf("inbound %s traffic_rate = %v, want %v", tag, row.TrafficRate, want)
		}
		return row.Id
	}
	checkInRate("in-def", 1)
	checkInRate("in-zero", 0)
	rateId := checkInRate("in-rate", 1.25)

	// Editing an inbound without traffic_rate preserves the stored rate.
	saveInbound(t, inSvc, "edit", `{"id":`+itoa(rateId)+`,"type":"mixed","tag":"in-rate","listen":"::","listen_port":11003}`)
	checkInRate("in-rate", 1.25)

	// Sing-box config JSON must never contain traffic_rate.
	inConfigs, err := inSvc.GetAllConfig(db, 0)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(strings.Join(rawStrings(inConfigs), ","), "traffic_rate") {
		t.Fatalf("traffic_rate leaked into inbound sing-box config: %s", strings.Join(rawStrings(inConfigs), ","))
	}

	// Outbound default, explicit 0, explicit 2.5, edit preserve, invalid reject, config strip.
	for _, payload := range []string{
		`{"type":"direct","tag":"out-def"}`,
		`{"type":"direct","tag":"out-zero","traffic_rate":0}`,
		`{"type":"direct","tag":"out-rate","traffic_rate":2.5}`,
	} {
		if err := outSvc.Save(db, "new", json.RawMessage(payload)); err != nil {
			t.Fatalf("save outbound %s: %v", payload, err)
		}
	}
	for _, bad := range []string{
		`{"type":"direct","tag":"out-neg","traffic_rate":-1}`,
		`{"type":"direct","tag":"out-huge","traffic_rate":150}`,
	} {
		if err := outSvc.Save(db, "new", json.RawMessage(bad)); err == nil {
			t.Fatalf("expected error for invalid outbound payload %s", bad)
		}
	}

	checkOutRate := func(tag string, want float64) uint {
		t.Helper()
		var row model.Outbound
		if err := db.Where("tag = ?", tag).First(&row).Error; err != nil {
			t.Fatal(err)
		}
		if row.TrafficRate != want {
			t.Fatalf("outbound %s traffic_rate = %v, want %v", tag, row.TrafficRate, want)
		}
		return row.Id
	}
	checkOutRate("out-def", 1)
	checkOutRate("out-zero", 0)
	outRateId := checkOutRate("out-rate", 2.5)

	if err := outSvc.Save(db, "edit", json.RawMessage(`{"id":`+itoa(outRateId)+`,"type":"direct","tag":"out-rate"}`)); err != nil {
		t.Fatalf("edit outbound: %v", err)
	}
	checkOutRate("out-rate", 2.5)

	outConfigs, err := outSvc.GetAllConfig(db)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(strings.Join(rawStrings(outConfigs), ","), "traffic_rate") {
		t.Fatalf("traffic_rate leaked into outbound sing-box config: %s", strings.Join(rawStrings(outConfigs), ","))
	}
}

func TestSaveStatsCheckDepleteAppliesMultipliersAndDetectsDepletion(t *testing.T) {
	db := clientTestDB(t)
	alice := createClient(t, db, &model.Client{Enable: true, Name: "alice", Volume: 4000})

	// Configure two_way (2x), inbound rate 1.25, outbound rate 2.0 => total 5.0x.
	settingSvc := &SettingService{}
	payload, _ := json.Marshal(map[string]string{"trafficBillingMode": BillingModeTwoWay})
	if err := settingSvc.Save(db, payload); err != nil {
		t.Fatal(err)
	}
	if err := db.Create(&model.Inbound{Type: "mixed", Tag: "in-mul", Enable: true, TrafficRate: 1.25}).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Create(&model.Outbound{Type: "direct", Tag: "out-mul", TrafficRate: 2.0}).Error; err != nil {
		t.Fatal(err)
	}

	prev := corePtr
	corePtr = core.NewCore()
	if err := corePtr.Start([]byte(`{"log":{"level":"error"}}`)); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = corePtr.Stop()
		corePtr = prev
		statsMu.Lock()
		pendingStats = nil
		statsMu.Unlock()
	})

	tracker := corePtr.GetInstance().SessionTracker()
	sendDown := func(n int) {
		t.Helper()
		local, remote := net.Pipe()
		go io.Copy(io.Discard, remote)
		conn := tracker.RoutedConnection(t.Context(), local, adapter.InboundContext{
			User:          "alice",
			Inbound:       "in-mul",
			RouteOutbound: "out-mul",
		}, nil, nil)
		defer conn.Close()
		if _, err := conn.Write(make([]byte, n)); err != nil {
			t.Fatal(err)
		}
	}

	statsSvc := &StatsService{}

	// 500 raw bytes * 5.0x = 2500 billed <= 4000 volume -> not depleted yet.
	sendDown(500)
	depleted, err := statsSvc.SaveStatsCheckDeplete(true, 60)
	if err != nil {
		t.Fatalf("SaveStatsCheckDeplete(1): %v", err)
	}
	if depleted {
		t.Fatal("alice should not be depleted at 2500/4000 bytes")
	}
	if got := reload(t, db, alice.Id); got.Down != 2500 {
		t.Fatalf("alice.Down = %d, want 2500", got.Down)
	}

	// Another 500 raw bytes * 5.0x = +2500 => 5000 billed > 4000 volume -> immediate depletion!
	sendDown(500)
	depleted, err = statsSvc.SaveStatsCheckDeplete(true, 60)
	if err != nil {
		t.Fatalf("SaveStatsCheckDeplete(2): %v", err)
	}
	if !depleted {
		t.Fatal("expected SaveStatsCheckDeplete to report depletion at 5000/4000 bytes")
	}
	if got := reload(t, db, alice.Id); got.Down != 5000 {
		t.Fatalf("alice.Down = %d, want 5000", got.Down)
	}

	// DepleteClients disables alice immediately.
	if _, err := (&ClientService{}).DepleteClients(); err != nil {
		t.Fatal(err)
	}
	if got := reload(t, db, alice.Id); got.Enable {
		t.Fatal("expected alice to be disabled by DepleteClients")
	}
}

func TestTrafficCalibrationReconciliationAndReset(t *testing.T) {
	db := settingTestDB(t)

	prevReader := nicCountersReader
	var mockRx, mockTx uint64 = 10000, 10000
	nicCountersReader = func(filter string) (uint64, uint64, []string, error) {
		if filter != "" {
			return mockRx, mockTx, []string{filter}, nil
		}
		return mockRx, mockTx, []string{"eth0"}, nil
	}
	t.Cleanup(func() {
		nicCountersReader = prevReader
		calibrationMu.Lock()
		calibrationState.loaded = false
		calibrationState.db = nil
		calibrationMu.Unlock()
	})

	settingSvc := &SettingService{}
	payload, _ := json.Marshal(map[string]string{
		"trafficBillingMode": BillingModeTwoWay,
		"trafficNic":         "eth0",
	})
	if err := settingSvc.Save(db, payload); err != nil {
		t.Fatal(err)
	}

	// Prime baseline NIC snapshot.
	recordCalibrationSample(db, 0, 0)

	// Simulate 1000 raw proxy bytes, 2000 billed user bytes, and 2200 NIC RX+TX bytes (10% wire overhead).
	mockRx += 1100
	mockTx += 1100
	recordCalibrationSample(db, 1000, 2000)

	srv := &ServerService{}
	cal := srv.GetTrafficCalibration()
	if cal["billingMode"] != BillingModeTwoWay {
		t.Fatalf("billingMode = %v, want two_way", cal["billingMode"])
	}
	if cal["nicBilled"] != int64(2200) {
		t.Fatalf("nicBilled = %v, want 2200", cal["nicBilled"])
	}
	if cal["billedUser"] != int64(2000) {
		t.Fatalf("billedUser = %v, want 2000", cal["billedUser"])
	}
	if cal["diffBytes"] != int64(-200) {
		t.Fatalf("diffBytes = %v, want -200", cal["diffBytes"])
	}
	if cal["effectiveRate"] != 2.2 {
		t.Fatalf("effectiveRate = %v, want 2.2", cal["effectiveRate"])
	}
	if cal["recommendedRate"] != 1.1 {
		t.Fatalf("recommendedRate = %v, want 1.1", cal["recommendedRate"])
	}

	// Switch to one_way: nicBilled should compare against TX only (1100).
	payload, _ = json.Marshal(map[string]string{"trafficBillingMode": BillingModeOneWay})
	if err := settingSvc.Save(db, payload); err != nil {
		t.Fatal(err)
	}
	calOneWay := srv.GetTrafficCalibration()
	if calOneWay["nicBilled"] != int64(1100) {
		t.Fatalf("one_way nicBilled = %v, want 1100", calOneWay["nicBilled"])
	}

	// Reset zeroes all counters cleanly.
	if err := (&StatsService{}).ResetTrafficCalibration(); err != nil {
		t.Fatal(err)
	}
	afterReset := srv.GetTrafficCalibration()
	if afterReset["nicBilled"] != int64(0) || afterReset["billedUser"] != int64(0) || afterReset["rawProxy"] != int64(0) {
		t.Fatalf("expected zeroed calibration after reset, got %+v", afterReset)
	}
}

func TestTrafficBillingSettingsValidation(t *testing.T) {
	db := settingTestDB(t)
	s := &SettingService{}

	// Valid modes succeed.
	for _, mode := range []string{BillingModeOneWay, BillingModeTwoWay} {
		payload, _ := json.Marshal(map[string]string{"trafficBillingMode": mode, "trafficNic": "eth0,ens3"})
		if err := s.Save(db, payload); err != nil {
			t.Fatalf("Save(%s): %v", mode, err)
		}
	}

	// Invalid mode is rejected.
	badPayload, _ := json.Marshal(map[string]string{"trafficBillingMode": "three_way"})
	if err := s.Save(db, badPayload); err == nil {
		t.Fatal("expected error for invalid trafficBillingMode")
	}

	// trafficCalibration is protected and omitted from GetAllSetting.
	all, err := s.GetAllSetting()
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := (*all)[trafficCalibrationKey]; ok {
		t.Fatal("trafficCalibration should not be exposed in GetAllSetting")
	}
	if (*all)["trafficBillingMode"] != BillingModeTwoWay {
		t.Fatalf("trafficBillingMode = %q, want %q", (*all)["trafficBillingMode"], BillingModeTwoWay)
	}
}

func TestCalibrationDebounceAndNonBlockingRead(t *testing.T) {
	db := settingTestDB(t)

	prevReader := nicCountersReader
	var mockRx, mockTx uint64 = 1000, 1000
	nicCountersReader = func(filter string) (uint64, uint64, []string, error) {
		return mockRx, mockTx, []string{"eth0"}, nil
	}
	t.Cleanup(func() {
		nicCountersReader = prevReader
		calibrationMu.Lock()
		calibrationState.loaded = false
		calibrationState.db = nil
		calibrationMu.Unlock()
	})

	// Count writes to settings for trafficCalibrationKey.
	var writes atomic.Int64
	if err := db.Callback().Create().After("gorm:create").Register("test:count_cal_create", func(tx *gorm.DB) {
		if tx.Statement != nil && tx.Statement.Table == "settings" {
			writes.Add(1)
		}
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Callback().Update().After("gorm:update").Register("test:count_cal_update", func(tx *gorm.DB) {
		if tx.Statement != nil && tx.Statement.Table == "settings" {
			writes.Add(1)
		}
	}); err != nil {
		t.Fatal(err)
	}

	// Baseline + first dirty sample persists once (lastPersist was zero).
	recordCalibrationSample(db, 0, 0)
	mockRx += 500
	mockTx += 500
	recordCalibrationSample(db, 500, 500)
	firstWrites := writes.Load()
	if firstWrites == 0 {
		t.Fatal("expected initial calibration sample to persist")
	}

	// Repeated samples with rawProxyTotal > 0 within <30s must NOT write to SQLite.
	for i := 0; i < 5; i++ {
		mockRx += 100
		mockTx += 100
		recordCalibrationSample(db, 100, 100)
	}
	if got := writes.Load(); got != firstWrites {
		t.Fatalf("calibration persisted %d extra times inside 30s debounce window (want 0)", got-firstWrites)
	}

	// forcePersist=true flushes immediately.
	recordCalibrationSampleWithFilter(db, "", 50, 50, true)
	if got := writes.Load(); got <= firstWrites {
		t.Fatalf("forcePersist=true did not flush calibration to SQLite")
	}

	// GetTrafficCalibration must not block while calibrationPersistMu is held (simulated slow SQLite write).
	calibrationPersistMu.Lock()
	done := make(chan struct{})
	go func() {
		_ = (&ServerService{}).GetTrafficCalibration()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		calibrationPersistMu.Unlock()
		t.Fatal("GetTrafficCalibration blocked while calibrationPersistMu was held")
	}

	// An older in-flight persist snapshot (stale gen) must NOT overwrite a newer ResetTrafficCalibration.
	calibrationMu.Lock()
	staleGen := calibrationState.persistGen
	staleSnap := calibrationState.persisted
	calibrationMu.Unlock()
	calibrationPersistMu.Unlock()

	if err := (&StatsService{}).ResetTrafficCalibration(); err != nil {
		t.Fatalf("ResetTrafficCalibration: %v", err)
	}
	if err := persistCalibrationSnapshot(db, staleSnap, staleGen); err != nil {
		t.Fatalf("stale persistCalibrationSnapshot: %v", err)
	}
	var row model.Setting
	if err := db.Where("key = ?", trafficCalibrationKey).First(&row).Error; err != nil {
		t.Fatal(err)
	}
	var stored TrafficCalibrationPersisted
	if err := json.Unmarshal([]byte(row.Value), &stored); err != nil {
		t.Fatal(err)
	}
	if stored.RawProxy != 0 || stored.BilledUser != 0 || stored.NicTx != 0 {
		t.Fatalf("stale in-flight persist overwrote reset calibration: %+v", stored)
	}

	// ResetTrafficCalibration must return DB errors instead of swallowing them.
	if err := db.Callback().Update().Before("gorm:update").Register("test:fail_cal_reset", func(tx *gorm.DB) {
		if tx.Statement != nil && tx.Statement.Table == "settings" {
			_ = tx.AddError(errors.New("simulated write failure"))
		}
	}); err != nil {
		t.Fatal(err)
	}
	if err := (&StatsService{}).ResetTrafficCalibration(); err == nil {
		t.Fatal("expected ResetTrafficCalibration to return DB error")
	}
}

func TestInboundAndOutboundEditTrafficRateToZero(t *testing.T) {
	inSvc := enableTestService(t)
	outSvc := &OutboundService{}
	db := database.GetDB()

	saveInbound(t, inSvc, "new", `{"type":"mixed","tag":"in-edit-zero","traffic_rate":1.25,"listen":"::","listen_port":11091}`)
	var inRow model.Inbound
	if err := db.Where("tag = ?", "in-edit-zero").First(&inRow).Error; err != nil {
		t.Fatal(err)
	}
	saveInbound(t, inSvc, "edit", `{"id":`+itoa(inRow.Id)+`,"type":"mixed","tag":"in-edit-zero","traffic_rate":0,"listen":"::","listen_port":11091}`)
	if err := db.Where("id = ?", inRow.Id).First(&inRow).Error; err != nil {
		t.Fatal(err)
	}
	if inRow.TrafficRate != 0 {
		t.Fatalf("inbound edited traffic_rate = %v, want 0", inRow.TrafficRate)
	}

	if err := outSvc.Save(db, "new", json.RawMessage(`{"type":"direct","tag":"out-edit-zero","traffic_rate":2.5}`)); err != nil {
		t.Fatal(err)
	}
	var outRow model.Outbound
	if err := db.Where("tag = ?", "out-edit-zero").First(&outRow).Error; err != nil {
		t.Fatal(err)
	}
	if err := outSvc.Save(db, "edit", json.RawMessage(`{"id":`+itoa(outRow.Id)+`,"type":"direct","tag":"out-edit-zero","traffic_rate":0}`)); err != nil {
		t.Fatal(err)
	}
	if err := db.Where("id = ?", outRow.Id).First(&outRow).Error; err != nil {
		t.Fatal(err)
	}
	if outRow.TrafficRate != 0 {
		t.Fatalf("outbound edited traffic_rate = %v, want 0", outRow.TrafficRate)
	}
}
