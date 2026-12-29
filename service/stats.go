package service

import (
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/alireza0/s-ui/core"
	"github.com/alireza0/s-ui/database"
	"github.com/alireza0/s-ui/database/model"
	"github.com/alireza0/s-ui/util/common"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

type onlines struct {
	Inbound  []string `json:"inbound,omitempty"`
	User     []string `json:"user,omitempty"`
	Outbound []string `json:"outbound,omitempty"`
}

var (
	// Guards both values below: SaveStats runs on the ten-second cron while
	// GetOnlines is read from a gin handler.
	statsMu         sync.Mutex
	onlineResources = &onlines{}

	// Traffic drained from the core that has not reached the database yet.
	// GetStats is destructive (it Swap(0)s every counter), so without this a
	// single SQLITE_BUSY loses the whole ten-second window for every user.
	pendingStats []model.Stats
)

type StatsService struct {
}

func (s *StatsService) SaveStats(enableTraffic bool, bucketSeconds int64) error {
	_, err := s.SaveStatsCheckDeplete(enableTraffic, bucketSeconds)
	return err
}

// SaveStatsCheckDeplete drains the core's counters, applies the configured
// billing mode and inbound/outbound multipliers, records NIC calibration
// deltas, commits user traffic, and reports whether any user who had traffic
// in this cycle just crossed their volume quota.
func (s *StatsService) SaveStatsCheckDeplete(enableTraffic bool, bucketSeconds int64) (bool, error) {
	if corePtr == nil {
		return false, nil
	}
	// Not only when the core runs: a start that failed can have relayed client
	// traffic first, and the core keeps those counters until they are collected.
	drained := corePtr.DrainTraffic()
	db := database.GetDB()
	mode, nicFilter := loadBillingSettings(db)
	policy := loadBillingPolicyWithMode(db, mode, len(drained.UserSamples) > 0)
	billed, rawUserTotal, billedUserTotal := applyTrafficBilling(drained, policy)
	recordCalibrationSampleWithFilter(db, nicFilter, rawUserTotal, billedUserTotal, false)
	return s.saveDrained(billed, enableTraffic, bucketSeconds)
}

// saveStoppedStats charges the traffic a core instance counted after the last
// SaveStats and before it was stopped. The counters belong to the instance and
// SaveStats looks at a running core only, so every stop has to come through
// here, otherwise nobody pays for those bytes.
func (s *StatsService) saveStoppedStats(box *core.Box) error {
	if box == nil || box.SessionTracker() == nil {
		return nil
	}
	drained := box.SessionTracker().GetStatsWithSamples()
	if len(drained.Stats) == 0 && len(drained.UserSamples) == 0 {
		return nil
	}
	db := database.GetDB()
	mode, nicFilter := loadBillingSettings(db)
	policy := loadBillingPolicyWithMode(db, mode, len(drained.UserSamples) > 0)
	billed, rawUserTotal, billedUserTotal := applyTrafficBilling(drained, policy)
	recordCalibrationSampleWithFilter(db, nicFilter, rawUserTotal, billedUserTotal, true)
	if len(billed) == 0 {
		return nil
	}
	// Read again here: the stats job got these two settings when it started.
	settings := &SettingService{}
	trafficAge, err := settings.GetTrafficAge()
	var bucketSeconds int64
	if err == nil {
		bucketSeconds, err = settings.GetStatsBucketSeconds()
	}
	if err != nil {
		// The counters are already zero, so the rows are kept for the next
		// cycle, the same way a failed commit keeps them.
		statsMu.Lock()
		pendingStats = append(pendingStats, billed...)
		statsMu.Unlock()
		return err
	}
	_, err = s.saveDrained(billed, trafficAge > 0, bucketSeconds)
	return err
}

// saveDrained commits traffic that was drained from a core's counters and
// reports whether any active client updated in this batch now exceeds their
// configured volume quota.
func (s *StatsService) saveDrained(drained []model.Stats, enableTraffic bool, bucketSeconds int64) (hasDepleted bool, err error) {
	statsMu.Lock()
	// Anything a previous cycle could not commit goes in ahead of this one,
	// folded so a run of failed cycles cannot grow it without bound (#1294).
	batch := mergeStats(append(pendingStats, drained...))
	pendingStats = nil
	online := &onlines{}
	statsMu.Unlock()

	if len(batch) == 0 {
		statsMu.Lock()
		onlineResources = online
		statsMu.Unlock()
		return false, nil
	}

	db := database.GetDB()
	tx := db.Begin()
	defer func() {
		if err == nil {
			if cErr := tx.Commit().Error; cErr != nil {
				err = cErr
				hasDepleted = false
			}
		} else {
			tx.Rollback()
			hasDepleted = false
		}
		statsMu.Lock()
		if err != nil {
			// Hold the drained traffic for the next cycle rather than dropping
			// it on the floor. Added to what is held, not assigned: a stop of
			// the core saves next to the stats job, and both may fail.
			pendingStats = append(batch, pendingStats...)
		} else {
			onlineResources = online
		}
		statsMu.Unlock()
	}()

	now := time.Now().Unix()

	// Aggregate per-resource so each active inbound/outbound/user is reported
	// online once (a tag may now appear in both directions), and each user's
	// up+down collapse into a single batched UPDATE.
	type traffic struct{ up, down int64 }
	userTraffic := map[string]*traffic{}
	seenInbound := map[string]bool{}
	seenOutbound := map[string]bool{}
	for _, stat := range batch {
		switch stat.Resource {
		case "inbound":
			if !seenInbound[stat.Tag] {
				seenInbound[stat.Tag] = true
				online.Inbound = append(online.Inbound, stat.Tag)
			}
		case "outbound":
			if !seenOutbound[stat.Tag] {
				seenOutbound[stat.Tag] = true
				online.Outbound = append(online.Outbound, stat.Tag)
			}
		case "user":
			t, ok := userTraffic[stat.Tag]
			if !ok {
				t = &traffic{}
				userTraffic[stat.Tag] = t
				online.User = append(online.User, stat.Tag)
			}
			if stat.Direction {
				t.up += stat.Traffic
			} else {
				t.down += stat.Traffic
			}
		}
	}

	type userDelta struct {
		name string
		up   int64
		down int64
	}
	userDeltas := make([]userDelta, 0, len(userTraffic))
	updatedUsers := make([]string, 0, len(userTraffic))
	for name, t := range userTraffic {
		updatedUsers = append(updatedUsers, name)
		userDeltas = append(userDeltas, userDelta{name: name, up: t.up, down: t.down})
	}
	for chunk := range slices.Chunk(userDeltas, clientUpdateBatch) {
		var sb strings.Builder
		sb.WriteString("WITH batch(name, du, dd) AS (VALUES ")
		args := make([]any, 0, len(chunk)*3+1)
		for i, u := range chunk {
			if i > 0 {
				sb.WriteByte(',')
			}
			sb.WriteString("(?,?,?)")
			args = append(args, u.name, u.up, u.down)
		}
		sb.WriteString(") UPDATE clients SET online_at = ?, up = COALESCE(up, 0) + batch.du, down = COALESCE(down, 0) + batch.dd FROM batch WHERE clients.name = batch.name")
		args = append(args, now)
		if err = tx.Exec(sb.String(), args...).Error; err != nil {
			return false, err
		}
	}

	for chunk := range slices.Chunk(updatedUsers, clientUpdateBatch) {
		var one int
		if qErr := tx.Raw(
			"SELECT 1 FROM clients WHERE enable = 1 AND volume > 0 AND up + down > volume AND name IN ? LIMIT 1",
			chunk,
		).Scan(&one).Error; qErr == nil && one == 1 {
			hasDepleted = true
			break
		}
	}

	if !enableTraffic {
		return hasDepleted, nil
	}

	// Round each sample down to its bucket and upsert, so all 10s cycles within
	// the same bucket accumulate into one row per (resource, tag, direction).
	if bucketSeconds < 1 {
		bucketSeconds = 1
	}
	bucket := now - (now % bucketSeconds)
	for i := range batch {
		batch[i].DateTime = bucket
		// Rows held from a failed cycle still carry the id the insert wrote
		// back into them. In a later bucket that id belongs to another row, so
		// keeping it fails this cycle and every one after it.
		batch[i].Id = 0
	}
	err = tx.Clauses(clause.OnConflict{
		Columns:   []clause.Column{{Name: "resource"}, {Name: "tag"}, {Name: "date_time"}, {Name: "direction"}},
		DoUpdates: clause.Assignments(map[string]interface{}{"traffic": gorm.Expr("stats.traffic + excluded.traffic")}),
	}).CreateInBatches(&batch, statsInsertBatch).Error
	if err != nil {
		return false, err
	}
	return hasDepleted, nil
}

// Rows per INSERT / UPDATE batch, well under SQLite's 32766 bound variables so
// a server with thousands of active users still saves in one cycle.
const (
	statsInsertBatch  = 1000
	clientUpdateBatch = 500
)

// mergeStats folds rows of the same (resource, tag, direction) into one. Every
// row is stamped with the current bucket before the insert, so nothing is lost.
func mergeStats(rows []model.Stats) []model.Stats {
	type key struct {
		resource  string
		tag       string
		direction bool
	}
	index := make(map[key]int, len(rows))
	merged := make([]model.Stats, 0, len(rows))
	for _, row := range rows {
		k := key{row.Resource, row.Tag, row.Direction}
		if i, ok := index[k]; ok {
			merged[i].Traffic += row.Traffic
			continue
		}
		index[k] = len(merged)
		merged = append(merged, row)
	}
	return merged
}

func (s *StatsService) GetStats(resource string, tag string, limit int, start int64, end int64) (any, error) {
	// Custom range when both start and end are provided, otherwise the last
	// `limit` hours up to now.
	var startTime, endTime int64
	if start > 0 && end > start {
		startTime, endTime = start, end
	} else {
		endTime = time.Now().Unix()
		startTime = endTime - (int64(limit) * 3600)
	}

	bucketSeconds, _ := (&SettingService{}).GetStatsBucketSeconds()
	if bucketSeconds < 1 {
		bucketSeconds = 1
	}
	numBuckets := 360
	if maxBuckets := (endTime - startTime) / bucketSeconds; maxBuckets < int64(numBuckets) {
		numBuckets = int(maxBuckets)
	}
	if numBuckets < 1 {
		numBuckets = 1
	}
	bucketSpan := (endTime - startTime) / int64(numBuckets)
	if bucketSpan == 0 {
		bucketSpan = 1
	}

	db := database.GetDB()
	resources := []string{resource}
	if resource == "endpoint" {
		resources = []string{"inbound", "outbound"}
	}

	var rows []struct {
		Bucket int64
		Up     int64
		Down   int64
	}
	err := db.Raw(
		`SELECT MIN(MAX((date_time - ?) / ?, 0), ?) AS bucket,
		        SUM(CASE WHEN direction != 0 THEN traffic ELSE 0 END) AS up,
		        SUM(CASE WHEN direction != 0 THEN 0 ELSE traffic END) AS down
		 FROM stats
		 WHERE resource IN ? AND tag = ? AND date_time > ? AND date_time <= ?
		 GROUP BY bucket`,
		startTime, bucketSpan, int64(numBuckets)-1,
		resources, tag, startTime, endTime,
	).Scan(&rows).Error
	if err != nil {
		return nil, err
	}

	result := make(map[int64][]int64, len(rows))
	for _, r := range rows {
		result[r.Bucket] = []int64{r.Up, r.Down}
	}
	return map[string]any{"stats": result, "startTime": startTime, "bucketSpan": bucketSpan, "numBuckets": numBuckets}, nil
}

func (s *StatsService) downsampleStats(stats []model.Stats, startTime, endTime int64, numBuckets int) any {
	result := make(map[int64][]int64)
	bucketSpan := (endTime - startTime) / int64(numBuckets)
	if bucketSpan == 0 {
		bucketSpan = 1
	}

	for _, r := range stats {
		bucket := (r.DateTime - startTime) / bucketSpan
		if bucket < 0 {
			bucket = 0
		}
		if bucket >= int64(numBuckets) {
			bucket = int64(numBuckets) - 1
		}
		if _, ok := result[bucket]; !ok {
			result[bucket] = []int64{0, 0}
		}
		if r.Direction {
			result[bucket][0] += r.Traffic
		} else {
			result[bucket][1] += r.Traffic
		}
	}

	return map[string]any{"stats": result, "startTime": startTime, "bucketSpan": bucketSpan, "numBuckets": numBuckets}
}

func (s *StatsService) GetOnlines() (onlines, error) {
	statsMu.Lock()
	defer statsMu.Unlock()
	// Copied: the caller must not hold slices the next cron tick replaces.
	return onlines{
		Inbound:  append([]string(nil), onlineResources.Inbound...),
		User:     append([]string(nil), onlineResources.User...),
		Outbound: append([]string(nil), onlineResources.Outbound...),
	}, nil
}

// GetSessions lists the live routed connections, narrowed to one user, inbound
// or outbound. Sorted newest first so the panel shows fresh connections on top.
func (s *StatsService) GetSessions(resource string, tag string) ([]core.SessionInfo, error) {
	if corePtr == nil || !corePtr.IsRunning() {
		return []core.SessionInfo{}, nil
	}
	box := corePtr.GetInstance()
	if box == nil {
		return []core.SessionInfo{}, nil
	}
	sessions := box.SessionTracker().Sessions()
	if tag != "" {
		var match func(core.SessionInfo) bool
		switch resource {
		case "user":
			match = func(session core.SessionInfo) bool { return session.User == tag }
		case "inbound":
			match = func(session core.SessionInfo) bool { return session.Inbound == tag }
		case "outbound":
			match = func(session core.SessionInfo) bool { return session.Outbound == tag }
		case "endpoint":
			// An endpoint can serve either side, so it is matched on both.
			match = func(session core.SessionInfo) bool {
				return session.Inbound == tag || session.Outbound == tag
			}
		default:
			return nil, common.NewError("unknown resource: ", resource)
		}
		filtered := sessions[:0]
		for _, session := range sessions {
			if match(session) {
				filtered = append(filtered, session)
			}
		}
		sessions = filtered
	}
	sort.Slice(sessions, func(i, j int) bool {
		return sessions[i].CreatedAt > sessions[j].CreatedAt
	})
	return sessions, nil
}

// CloseUserSessions disconnects a user: every routed connection of theirs is
// closed, and so is every protocol-level session that has one of its own, which
// is what a multiplex or QUIC client would otherwise keep using. The user stays
// enabled, so nothing stops them from connecting again.
func (s *StatsService) CloseUserSessions(user string) error {
	if user == "" {
		return common.NewError("empty user name")
	}
	if corePtr == nil || !corePtr.IsRunning() {
		return common.NewError("core is not running")
	}
	box := corePtr.GetInstance()
	if box == nil {
		return common.NewError("core is not running")
	}
	box.SessionTracker().CloseByUser(user)
	corePtr.KickUserSessions(user)
	return nil
}

// delOldStatsChunk caps how many rows one DELETE removes, so the write lock is
// released between chunks.
const delOldStatsChunk = 5000

// DelOldStats drops stats older than the retention window, in bounded chunks.
// One unbounded DELETE held the write lock past the busy timeout, which made
// the daily cleanup itself a cause of lost traffic accounting.
func (s *StatsService) DelOldStats(days int) error {
	oldTime := time.Now().AddDate(0, 0, -(days)).Unix()
	db := database.GetDB()
	for {
		res := db.Where("id IN (?)",
			db.Model(model.Stats{}).Select("id").Where("date_time < ?", oldTime).Limit(delOldStatsChunk),
		).Delete(model.Stats{})
		if res.Error != nil {
			return res.Error
		}
		if res.RowsAffected < delOldStatsChunk {
			return nil
		}
	}
}
