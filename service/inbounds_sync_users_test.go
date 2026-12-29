package service

import (
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/alireza0/s-ui/database"
	"github.com/alireza0/s-ui/database/model"

	"gorm.io/gorm"
)

func inboundListening(port int) bool {
	conn, err := net.DialTimeout("tcp", fmt.Sprint("127.0.0.1:", port), time.Second)
	if err != nil {
		return false
	}
	conn.Close()
	return true
}

// The deplete and reset jobs push the users of inbounds to the core once their
// own transaction is committed. Done on the plain handle, that push could run
// alongside a save: it still saw the row of an inbound the save was deleting
// and put the inbound back into the core, minus the users the deletion had
// already removed from it. It must queue behind the save, like another save.
func TestSyncInboundsUsersWaitsForASave(t *testing.T) {
	s := enableTestService(t)
	t.Cleanup(func() { _ = corePtr.Stop() })
	if err := corePtr.Start([]byte(`{"log":{"level":"error"}}`)); err != nil {
		t.Fatal(err)
	}

	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := l.Addr().(*net.TCPAddr).Port
	l.Close()

	saveInbound(t, s, "new", fmt.Sprintf(`{"type":"http","tag":"deleted","listen":"127.0.0.1","listen_port":%d}`, port))
	if !inboundListening(port) {
		t.Fatal("the new inbound is not listening")
	}
	var id uint
	database.GetDB().Model(model.Inbound{}).Select("id").Where("tag = ?", "deleted").Scan(&id)

	// A save that has removed the inbound from the core but is not committed yet
	save := database.GetDB().Begin()
	if err := s.Save(save, "del", json.RawMessage(`"deleted"`), "", "localhost"); err != nil {
		save.Rollback()
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- s.SyncInboundsUsers([]uint{id}) }()

	select {
	case err := <-done:
		save.Rollback()
		t.Fatalf("the update did not wait for the save in progress (returned %v)", err)
	case <-time.After(300 * time.Millisecond):
	}

	if err := save.Commit().Error; err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("SyncInboundsUsers: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the update was still waiting after the save had committed")
	}
	if inboundListening(port) {
		t.Fatal("the deleted inbound is back in the core")
	}
}

func TestFailedSyncInboundsUsersRetriedOnNextTick(t *testing.T) {
	s := enableTestService(t)
	t.Cleanup(func() { _ = corePtr.Stop() })
	if err := corePtr.Start([]byte(`{"log":{"level":"error"}}`)); err != nil {
		t.Fatal(err)
	}

	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := l.Addr().(*net.TCPAddr).Port
	l.Close()

	db := database.GetDB()
	saveInbound(t, s, "new", fmt.Sprintf(`{"type":"vless","tag":"retry-vless","listen":"127.0.0.1","listen_port":%d}`, port))
	var inb model.Inbound
	if err := db.Where("tag = ?", "retry-vless").First(&inb).Error; err != nil {
		t.Fatal(err)
	}
	client := model.Client{
		Enable:   true,
		Name:     "alice",
		Expiry:   1, // expired!
		Inbounds: json.RawMessage(fmt.Sprintf("[%d]", inb.Id)),
		Links:    json.RawMessage(`[]`),
		Config:   json.RawMessage(`{"vless":{"name":"alice","uuid":"11111111-1111-1111-1111-111111111111"}}`),
	}
	if err := db.Create(&client).Error; err != nil {
		t.Fatal(err)
	}
	if err := s.SyncInboundsUsers([]uint{inb.Id}); err != nil {
		t.Fatalf("initial sync: %v", err)
	}

	// Simulate transient DB failure during inbound query in SyncInboundsUsers on tick 1.
	failOnce := true
	if err := db.Callback().Query().Before("gorm:query").Register("test:fail_sync_once", func(tx *gorm.DB) {
		if failOnce && tx.Statement != nil && tx.Statement.Table == "inbounds" {
			failOnce = false
			_ = tx.AddError(errors.New("simulated SQLITE_BUSY during sync"))
		}
	}); err != nil {
		t.Fatal(err)
	}

	cSvc := &ClientService{}
	// Tick 1: DepleteClients disables alice in DB, SyncInboundsUsers fails -> IDs stay queued!
	if err := cSvc.DepleteAndSync(s); err == nil {
		t.Fatal("expected tick 1 DepleteAndSync to fail on simulated sync error")
	}

	// Verify alice is already disabled in DB, so tick 2's DepleteClients returns nothing new.
	var stored model.Client
	if err := db.Where("id = ?", client.Id).First(&stored).Error; err != nil {
		t.Fatal(err)
	}
	if stored.Enable {
		t.Fatal("expected alice to be disabled in DB after tick 1")
	}
	pendingSyncMu.Lock()
	_, queued := pendingSyncInbounds[inb.Id]
	pendingSyncMu.Unlock()
	if !queued {
		t.Fatalf("expected inbound %d to remain queued in pendingSyncInbounds after failed sync", inb.Id)
	}

	// Tick 2: retries the queued inbound even though DepleteClients finds 0 newly due clients.
	if err := cSvc.DepleteAndSync(s); err != nil {
		t.Fatalf("tick 2 DepleteAndSync retry failed: %v", err)
	}
	pendingSyncMu.Lock()
	remaining := len(pendingSyncInbounds)
	pendingSyncMu.Unlock()
	if remaining != 0 {
		t.Fatalf("expected pendingSyncInbounds to clear after successful retry, got %d", remaining)
	}
}

func TestUpdateInboundsUsersConsistentBoxOnSwap(t *testing.T) {
	s := enableTestService(t)
	t.Cleanup(func() { _ = corePtr.Stop() })
	if err := corePtr.Start([]byte(`{"log":{"level":"error"}}`)); err != nil {
		t.Fatal(err)
	}

	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := l.Addr().(*net.TCPAddr).Port
	l.Close()

	db := database.GetDB()
	saveInbound(t, s, "new", fmt.Sprintf(`{"type":"vless","tag":"swap-vless","listen":"127.0.0.1","listen_port":%d}`, port))
	var inb model.Inbound
	if err := db.Where("tag = ?", "swap-vless").First(&inb).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Create(&model.Client{
		Enable:   true,
		Name:     "bob",
		Inbounds: json.RawMessage(fmt.Sprintf("[%d]", inb.Id)),
		Links:    json.RawMessage(`[]`),
		Config:   json.RawMessage(`{"vless":{"name":"bob","uuid":"22222222-2222-2222-2222-222222222222"}}`),
	}).Error; err != nil {
		t.Fatal(err)
	}

	// Capture box1, then replace corePtr with a separate stopped/restarted core instance
	// before running updateInboundUsers against box1: all ops must act strictly on box1.
	box1 := corePtr.GetInstance()
	if box1 == nil {
		t.Fatal("expected running box1")
	}
	prevCore := corePtr
	corePtr = nil // guarantees updateInboundUsers never touches corePtr!
	defer func() { corePtr = prevCore }()

	closer, err := s.updateInboundUsers(db, box1, &inb)
	if err != nil {
		t.Fatalf("updateInboundUsers against captured box1 with corePtr=nil: %v", err)
	}
	if closer != nil {
		closer()
	}
}
