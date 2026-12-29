package service

import (
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/alireza0/s-ui/core"
	"github.com/alireza0/s-ui/database"
	"github.com/alireza0/s-ui/database/model"

	"github.com/sagernet/sing-box/adapter"
	"gorm.io/gorm"
)

// Retried cycles fold into one row per (resource, tag, direction) instead of
// piling up (#1294).
func TestMergeStatsFoldsRetries(t *testing.T) {
	var rows []model.Stats
	for i := 0; i < 100; i++ {
		rows = append(rows,
			model.Stats{Resource: "user", Tag: "alice", Direction: true, Traffic: 1},
			model.Stats{Resource: "user", Tag: "alice", Direction: false, Traffic: 2},
			model.Stats{Resource: "inbound", Tag: "alice", Direction: true, Traffic: 3},
		)
	}
	merged := mergeStats(rows)
	if len(merged) != 3 {
		t.Fatalf("expected 3 rows, got %d", len(merged))
	}
	for i, want := range []int64{100, 200, 300} {
		if merged[i].Traffic != want {
			t.Fatalf("row %d: expected traffic %d, got %d", i, want, merged[i].Traffic)
		}
	}
}

// A cycle that fails at commit is held together with the row ids its insert
// got back. Retried in a later bucket, those ids used to clash with the rows of
// the earlier bucket, and no cycle after that could save anything.
func TestHeldStatsAreSavedInALaterBucket(t *testing.T) {
	db := clientTestDB(t)
	alice := createClient(t, db, &model.Client{Enable: true, Name: "alice"})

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
	download := func(n int) {
		t.Helper()
		local, remote := net.Pipe()
		go io.Copy(io.Discard, remote)
		conn := tracker.RoutedConnection(t.Context(), local, adapter.InboundContext{User: "alice"}, nil, nil)
		defer conn.Close()
		if _, err := conn.Write(make([]byte, n)); err != nil {
			t.Fatal(err)
		}
	}
	held := func() int {
		statsMu.Lock()
		defer statsMu.Unlock()
		return len(pendingStats)
	}
	s := &StatsService{}

	// No clock value reaches the end of a bucket this long, so the first two
	// cycles land in the same one no matter when the test runs.
	const oneBucket = math.MaxInt64
	download(100)
	if err := s.SaveStats(true, oneBucket); err != nil {
		t.Fatalf("first cycle: %v", err)
	}

	// The second cycle has its transaction taken away after the insert and
	// before the commit, the way a full disk fails it.
	failCommit := true
	err := db.Callback().Create().After("gorm:create").Register("test:fail_commit", func(tx *gorm.DB) {
		if failCommit {
			failCommit = false
			_ = tx.Statement.ConnPool.(gorm.TxCommitter).Rollback()
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	download(200)
	_ = s.SaveStats(true, oneBucket)
	if held() != 1 {
		t.Fatalf("expected the failed cycle to be held, got %d rows", held())
	}

	// The third cycle falls into a different bucket.
	download(300)
	if err := s.SaveStats(true, 1); err != nil {
		t.Fatalf("cycle after the failed one: %v", err)
	}
	if got := reload(t, db, alice.Id); got.Down != 600 {
		t.Fatalf("expected alice to be charged 600 bytes, got %d", got.Down)
	}
	var saved int64
	if err := db.Model(model.Stats{}).Select("sum(traffic)").Scan(&saved).Error; err != nil {
		t.Fatal(err)
	}
	if saved != 600 || held() != 0 {
		t.Fatalf("expected 600 bytes in the statistics and nothing held, got %d and %d rows held", saved, held())
	}
}

// Traffic is counted inside the core instance and the stats job reads only a
// running core, so what a client moved after the job's last run must be charged
// when the core is stopped. Otherwise every restart gives that traffic away.
func TestStopCoreChargesTrafficSinceLastSave(t *testing.T) {
	s := lifecycleService(t)
	db := database.GetDB()
	alice := createClient(t, db, &model.Client{Enable: true, Name: "alice"})

	if err := corePtr.Start([]byte(`{"log":{"level":"error"}}`)); err != nil {
		t.Fatalf("start: %v", err)
	}
	t.Cleanup(func() { _ = corePtr.Stop() })

	client, server := net.Pipe()
	defer client.Close()
	tracked := corePtr.GetInstance().SessionTracker().RoutedConnection(t.Context(), server,
		adapter.InboundContext{Inbound: "in", User: "alice"}, nil, nil)
	go func() {
		_, _ = client.Write(make([]byte, 1000))
	}()
	if _, err := io.ReadFull(tracked, make([]byte, 1000)); err != nil {
		t.Fatal(err)
	}

	if err := s.StopCore(); err != nil {
		t.Fatalf("StopCore: %v", err)
	}
	if got := reload(t, db, alice.Id); got.Up != 1000 {
		t.Fatalf("expected the 1000 bytes alice sent before the stop to be charged, got %d", got.Up)
	}
}

// Inbounds are started in sequence and each proxies from the moment it is up.
// When a later one blocks on an ACME certificate and then fails the whole
// start, the instance is dropped without ever having been the running core,
// and the usage of the clients of the earlier inbounds is counted only in it.
// The next stats run must still charge that usage; otherwise clients proxy
// outside their quota for as long as the start keeps failing.
func TestFailedStartChargesTrafficOfStartedInbounds(t *testing.T) {
	lifecycleService(t)
	db := database.GetDB()
	alice := createClient(t, db, &model.Client{Enable: true, Name: "alice"})

	listen := func() net.Listener {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		return l
	}
	port := func(l net.Listener) int { return l.Addr().(*net.TCPAddr).Port }

	// Stands in for the certificate authority: connections are accepted and
	// left unanswered, then all dropped when outage is closed.
	ca := listen()
	defer ca.Close()
	outage := make(chan struct{})
	go func() {
		for {
			conn, err := ca.Accept()
			if err != nil {
				return
			}
			go func() {
				<-outage
				conn.Close()
			}()
		}
	}()

	const size = 100000
	site := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write(make([]byte, size))
	}))
	defer site.Close()

	free := listen()
	proxyPort := port(free)
	free.Close()
	free = listen()
	acmePort := port(free)
	free.Close()
	config := fmt.Sprintf(`{"log":{"level":"error"},"inbounds":[
		{"type":"mixed","tag":"proxy","listen":"127.0.0.1","listen_port":%d,
		 "users":[{"username":"alice","password":"alice-key"}]},
		{"type":"mixed","tag":"with-acme","listen":"127.0.0.1","listen_port":%d,
		 "tls":{"enabled":true,"server_name":"vpn.example","acme":{"domain":["vpn.example"],
		 "email":"operator@vpn.example","data_directory":%q,"provider":"https://127.0.0.1:%d/dir"}}}]}`,
		proxyPort, acmePort, t.TempDir(), port(ca))

	started := make(chan error, 1)
	go func() { started <- corePtr.Start([]byte(config)) }()
	t.Cleanup(func() { _ = corePtr.Stop() })

	// The second inbound is stuck on its certificate; alice fetches the file
	// through the first one in the meantime.
	proxy, _ := url.Parse(fmt.Sprintf("http://alice:alice-key@127.0.0.1:%d", proxyPort))
	client := &http.Client{Transport: &http.Transport{Proxy: http.ProxyURL(proxy), DisableKeepAlives: true}}
	var downloaded int
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		response, err := client.Get(site.URL)
		if err == nil {
			body, _ := io.ReadAll(response.Body)
			response.Body.Close()
			downloaded = len(body)
			break
		}
		select {
		case err := <-started:
			t.Fatalf("the start ended before the first inbound served anybody: %v", err)
		default:
		}
		if time.Now().After(deadline) {
			t.Fatalf("the first inbound does not serve while the second one starts: %v", err)
		}
	}
	if downloaded != size {
		t.Fatalf("expected to download %d bytes through the starting core, got %d", size, downloaded)
	}

	close(outage)
	select {
	case err := <-started:
		if err == nil {
			t.Fatal("expected the start to fail without a certificate")
		}
	case <-time.After(60 * time.Second):
		t.Fatal("the start did not end")
	}
	if corePtr.IsRunning() {
		t.Fatal("the core runs after a failed start")
	}
	if err := (&StatsService{}).SaveStats(false, 0); err != nil {
		t.Fatalf("SaveStats: %v", err)
	}
	if got := reload(t, db, alice.Id); got.Down < size {
		t.Fatalf("expected the %d bytes alice downloaded before the start failed to be charged, got %d", size, got.Down)
	}
}

func TestSaveDrainedBatchUpdateAndDepletion(t *testing.T) {
	db := clientTestDB(t)
	const totalUsers = 120
	clients := make([]model.Client, 0, totalUsers)
	for i := 0; i < totalUsers; i++ {
		vol := int64(1 << 30)
		if i == 77 {
			vol = 500 // will cross volume quota
		}
		clients = append(clients, model.Client{
			Enable:   true,
			Name:     fmt.Sprintf("batch-u-%03d", i),
			Volume:   vol,
			Inbounds: []byte("[]"),
			Links:    []byte("[]"),
			Config:   []byte("{}"),
		})
	}
	if err := db.CreateInBatches(&clients, 100).Error; err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		statsMu.Lock()
		pendingStats = nil
		statsMu.Unlock()
	})

	now := time.Now().Unix()
	drained := make([]model.Stats, 0, totalUsers*2)
	for i := 0; i < totalUsers; i++ {
		tag := fmt.Sprintf("batch-u-%03d", i)
		switch {
		case i%3 == 0:
			// up only
			drained = append(drained, model.Stats{DateTime: now, Resource: "user", Tag: tag, Direction: true, Traffic: int64(100 + i)})
		case i%3 == 1:
			// down only
			drained = append(drained, model.Stats{DateTime: now, Resource: "user", Tag: tag, Direction: false, Traffic: int64(200 + i)})
		default:
			// both directions (includes i == 77: 77%3 == 2 -> up 300 + down 400 = 700 > 500)
			drained = append(drained,
				model.Stats{DateTime: now, Resource: "user", Tag: tag, Direction: true, Traffic: 300},
				model.Stats{DateTime: now, Resource: "user", Tag: tag, Direction: false, Traffic: 400},
			)
		}
	}

	svc := &StatsService{}
	hasDepleted, err := svc.saveDrained(drained, true, 60)
	if err != nil {
		t.Fatalf("saveDrained: %v", err)
	}
	if !hasDepleted {
		t.Fatal("expected hasDepleted == true when batch-u-077 crossed quota")
	}

	var stored []model.Client
	if err := db.Order("name ASC").Find(&stored).Error; err != nil {
		t.Fatal(err)
	}
	if len(stored) != totalUsers {
		t.Fatalf("stored count = %d, want %d", len(stored), totalUsers)
	}
	for i, c := range stored {
		if c.OnlineAt == 0 {
			t.Fatalf("user %s online_at not updated", c.Name)
		}
		var wantUp, wantDown int64
		switch i % 3 {
		case 0:
			wantUp = int64(100 + i)
		case 1:
			wantDown = int64(200 + i)
		default:
			wantUp, wantDown = 300, 400
		}
		if c.Up != wantUp || c.Down != wantDown {
			t.Fatalf("user %s: got up=%d down=%d, want up=%d down=%d", c.Name, c.Up, c.Down, wantUp, wantDown)
		}
	}
}

func TestGetStatsSQLDownsamplingParity(t *testing.T) {
	db := clientTestDB(t)
	now := int64(1_700_000_000)
	start := now - 30*86400

	// Seed 10,000 rows spanning 30d across user, inbound, outbound (endpoint) plus boundary rows.
	rows := make([]model.Stats, 0, 10020)
	for i := 0; i < 5000; i++ {
		ts := start + int64(i+1)*500
		rows = append(rows,
			model.Stats{DateTime: ts, Resource: "user", Tag: "alice", Direction: true, Traffic: int64(i%97 + 1)},
			model.Stats{DateTime: ts, Resource: "user", Tag: "alice", Direction: false, Traffic: int64(i%53 + 2)},
		)
	}
	// Boundary rows: exactly at start (must be excluded since date_time > startTime),
	// at start+1, and exactly at endTime (must be included since date_time <= endTime).
	rows = append(rows,
		model.Stats{DateTime: start, Resource: "user", Tag: "alice", Direction: true, Traffic: 99999},
		model.Stats{DateTime: start + 1, Resource: "user", Tag: "alice", Direction: true, Traffic: 11},
		model.Stats{DateTime: now, Resource: "user", Tag: "alice", Direction: false, Traffic: 22},
		model.Stats{DateTime: now + 60, Resource: "user", Tag: "alice", Direction: false, Traffic: 88888},
		model.Stats{DateTime: start + 1000, Resource: "inbound", Tag: "wg0", Direction: true, Traffic: 100},
		model.Stats{DateTime: start + 1000, Resource: "outbound", Tag: "wg0", Direction: true, Traffic: 250},
		model.Stats{DateTime: start + 1000, Resource: "outbound", Tag: "wg0", Direction: false, Traffic: 400},
		model.Stats{DateTime: start + 2000, Resource: "inbound", Tag: "in-1", Direction: false, Traffic: 777},
		model.Stats{DateTime: start + 2000, Resource: "outbound", Tag: "out-1", Direction: true, Traffic: 888},
	)
	if err := db.CreateInBatches(&rows, 500).Error; err != nil {
		t.Fatal(err)
	}

	svc := &StatsService{}
	cases := []struct {
		name     string
		resource string
		tag      string
		start    int64
		end      int64
	}{
		{"user 30d + boundaries", "user", "alice", start, now},
		{"inbound", "inbound", "in-1", start, now},
		{"outbound", "outbound", "out-1", start, now},
		{"endpoint combines inbound+outbound", "endpoint", "wg0", start, now},
		{"empty range", "user", "nobody", start, now},
		{"narrow 120s range", "user", "alice", start, start + 120},
	}

	bucketSeconds, _ := (&SettingService{}).GetStatsBucketSeconds()
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gotAny, err := svc.GetStats(tc.resource, tc.tag, 24*30, tc.start, tc.end)
			if err != nil {
				t.Fatalf("GetStats: %v", err)
			}
			got := gotAny.(map[string]any)

			// Compute reference using original Go downsampleStats.
			resources := []string{tc.resource}
			if tc.resource == "endpoint" {
				resources = []string{"inbound", "outbound"}
			}
			var raw []model.Stats
			if err := db.Model(model.Stats{}).
				Where("resource IN ? AND tag = ? AND date_time > ? AND date_time <= ?", resources, tc.tag, tc.start, tc.end).
				Order("date_time ASC").Scan(&raw).Error; err != nil {
				t.Fatal(err)
			}
			numBuckets := 360
			if maxB := (tc.end - tc.start) / bucketSeconds; maxB < int64(numBuckets) {
				numBuckets = int(maxB)
			}
			if numBuckets < 1 {
				numBuckets = 1
			}
			want := svc.downsampleStats(raw, tc.start, tc.end, numBuckets).(map[string]any)

			if got["startTime"] != want["startTime"] || got["bucketSpan"] != want["bucketSpan"] || got["numBuckets"] != want["numBuckets"] {
				t.Fatalf("meta mismatch: got=%+v want=%+v", got, want)
			}
			gotStats := got["stats"].(map[int64][]int64)
			wantStats := want["stats"].(map[int64][]int64)
			if len(gotStats) != len(wantStats) {
				t.Fatalf("bucket count mismatch: got %d, want %d", len(gotStats), len(wantStats))
			}
			for b, w := range wantStats {
				g, ok := gotStats[b]
				if !ok || len(g) != 2 || g[0] != w[0] || g[1] != w[1] {
					t.Fatalf("bucket %d mismatch: got %v, want %v", b, g, w)
				}
			}
		})
	}
}
