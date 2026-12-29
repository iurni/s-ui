package service

import (
	"encoding/json"
	"math"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/alireza0/s-ui/core"
	"github.com/alireza0/s-ui/database"
	"github.com/alireza0/s-ui/database/model"
	"github.com/alireza0/s-ui/logger"
	"github.com/alireza0/s-ui/util/common"

	gnet "github.com/shirou/gopsutil/v4/net"
	"gorm.io/gorm"
)

const (
	BillingModeOneWay = "one_way"
	BillingModeTwoWay = "two_way"

	maxTrafficRate            = 100.0
	trafficCalibrationKey     = "trafficCalibration"
	calibrationPersistMinWait = 30 * time.Second
)

func validateTrafficRate(rate float64) error {
	if math.IsNaN(rate) || math.IsInf(rate, 0) || rate < 0 || rate > maxTrafficRate {
		return common.NewErrorf("invalid traffic_rate %v: must be between 0 and %.0f", rate, maxTrafficRate)
	}
	return nil
}

func normalizeBillingMode(mode string) string {
	switch strings.ToLower(strings.TrimSpace(mode)) {
	case BillingModeTwoWay:
		return BillingModeTwoWay
	default:
		return BillingModeOneWay
	}
}

func billingModeFactor(mode string) float64 {
	if normalizeBillingMode(mode) == BillingModeTwoWay {
		return 2.0
	}
	return 1.0
}

type billingPolicy struct {
	mode          string
	factor        float64
	inboundRates  map[string]float64
	outboundRates map[string]float64
}

func loadBillingSettings(db *gorm.DB) (mode string, nicFilter string) {
	mode = BillingModeOneWay
	if db == nil {
		return mode, ""
	}
	var rows []model.Setting
	if err := db.Where("key IN ?", []string{"trafficBillingMode", "trafficNic"}).Find(&rows).Error; err == nil {
		var seenMode, seenNic bool
		for _, row := range rows {
			switch row.Key {
			case "trafficBillingMode":
				if !seenMode {
					mode = normalizeBillingMode(row.Value)
					seenMode = true
				}
			case "trafficNic":
				if !seenNic {
					nicFilter = strings.TrimSpace(row.Value)
					seenNic = true
				}
			}
		}
	}
	return mode, nicFilter
}

func loadBillingPolicyWithMode(db *gorm.DB, mode string, needRates bool) billingPolicy {
	mode = normalizeBillingMode(mode)
	policy := billingPolicy{
		mode:          mode,
		factor:        billingModeFactor(mode),
		inboundRates:  map[string]float64{},
		outboundRates: map[string]float64{},
	}
	if db == nil || !needRates {
		return policy
	}

	var inbounds []struct {
		Tag         string
		TrafficRate float64
	}
	if err := db.Model(&model.Inbound{}).Select("tag, traffic_rate").Where("traffic_rate != 1").Find(&inbounds).Error; err == nil {
		for _, inb := range inbounds {
			policy.inboundRates[inb.Tag] = inb.TrafficRate
		}
	}

	var outbounds []struct {
		Tag         string
		TrafficRate float64
	}
	if err := db.Model(&model.Outbound{}).Select("tag, traffic_rate").Where("traffic_rate != 1").Find(&outbounds).Error; err == nil {
		for _, out := range outbounds {
			policy.outboundRates[out.Tag] = out.TrafficRate
		}
	}
	return policy
}

func loadBillingPolicy(db *gorm.DB) billingPolicy {
	mode, _ := loadBillingSettings(db)
	return loadBillingPolicyWithMode(db, mode, true)
}

func (p billingPolicy) inboundRate(tag string) float64 {
	if tag == "" {
		return 1.0
	}
	if r, ok := p.inboundRates[tag]; ok && !math.IsNaN(r) && !math.IsInf(r, 0) && r >= 0 {
		return r
	}
	return 1.0
}

func (p billingPolicy) outboundRate(tag string) float64 {
	if tag == "" {
		return 1.0
	}
	if r, ok := p.outboundRates[tag]; ok && !math.IsNaN(r) && !math.IsInf(r, 0) && r >= 0 {
		return r
	}
	return 1.0
}

func scaleBytes(raw int64, factor float64) int64 {
	if raw <= 0 || factor <= 0 {
		return 0
	}
	if factor == 1.0 {
		return raw
	}
	return int64(math.Round(float64(raw) * factor))
}

// applyTrafficBilling replaces raw user stats rows with billed user totals
// computed from per-(user, inbound, outbound) samples, global billing mode
// (one_way=1x, two_way=2x), and per-inbound/per-outbound multipliers.
// Inbound and outbound resource rows remain raw actual traffic.
func applyTrafficBilling(drained core.DrainedStats, policy billingPolicy) (billed []model.Stats, rawUserTotal int64, billedUserTotal int64) {
	now := time.Now().Unix()
	billed = make([]model.Stats, 0, len(drained.Stats))

	if len(drained.UserSamples) > 0 {
		for _, row := range drained.Stats {
			if row.Resource == "user" {
				continue
			}
			billed = append(billed, row)
		}

		type dirTotals struct{ up, down int64 }
		userBilled := map[string]*dirTotals{}
		for _, sample := range drained.UserSamples {
			if sample.User == "" || (sample.Up <= 0 && sample.Down <= 0) {
				continue
			}
			rawUserTotal += sample.Up + sample.Down
			factor := policy.factor * policy.inboundRate(sample.Inbound) * policy.outboundRate(sample.Outbound)
			bUp := scaleBytes(sample.Up, factor)
			bDown := scaleBytes(sample.Down, factor)
			if bUp == 0 && bDown == 0 {
				continue
			}
			t, ok := userBilled[sample.User]
			if !ok {
				t = &dirTotals{}
				userBilled[sample.User] = t
			}
			t.up += bUp
			t.down += bDown
			billedUserTotal += bUp + bDown
		}
		for user, totals := range userBilled {
			if totals.down > 0 {
				billed = append(billed, model.Stats{
					DateTime:  now,
					Resource:  "user",
					Tag:       user,
					Direction: false,
					Traffic:   totals.down,
				})
			}
			if totals.up > 0 {
				billed = append(billed, model.Stats{
					DateTime:  now,
					Resource:  "user",
					Tag:       user,
					Direction: true,
					Traffic:   totals.up,
				})
			}
		}
		return billed, rawUserTotal, billedUserTotal
	}

	// Fallback when no per-route user samples were provided (e.g. legacy callers).
	for _, row := range drained.Stats {
		if row.Resource == "user" {
			rawUserTotal += row.Traffic
			row.Traffic = scaleBytes(row.Traffic, policy.factor)
			billedUserTotal += row.Traffic
			if row.Traffic <= 0 {
				continue
			}
		}
		billed = append(billed, row)
	}
	return billed, rawUserTotal, billedUserTotal
}

// TrafficCalibrationPersisted holds cumulative NIC vs proxy billing counters
// stored in the settings table so calibration survives panel restarts.
type TrafficCalibrationPersisted struct {
	Since      int64 `json:"since"`
	NicRx      int64 `json:"nicRx"`
	NicTx      int64 `json:"nicTx"`
	RawProxy   int64 `json:"rawProxy"`
	BilledUser int64 `json:"billedUser"`
}

var (
	calibrationMu        sync.Mutex
	calibrationPersistMu sync.Mutex
	calibrationState     struct {
		db           *gorm.DB
		loaded       bool
		persisted    TrafficCalibrationPersisted
		hasLastNic   bool
		lastNicRx    uint64
		lastNicTx    uint64
		lastNicKey   string
		lastIfaces   []string
		lastPersist  time.Time
		dirtyPending bool
		persistGen   uint64
	}

	// nicCountersReader is injectable for deterministic tests.
	nicCountersReader = readExternalNicCounters
)

func isIgnoredNic(name string) bool {
	lower := strings.ToLower(strings.TrimSpace(name))
	if lower == "" || lower == "lo" || lower == "lo0" {
		return true
	}
	for _, prefix := range []string{
		"docker", "veth", "br-", "virbr", "tun", "tap", "utun",
		"wg", "tailscale", "cni", "flannel", "cali", "kube",
		"podman", "sit", "gre", "ip6tnl", "dummy", "lo:",
	} {
		if strings.HasPrefix(lower, prefix) {
			return true
		}
	}
	return false
}

func readExternalNicCounters(filter string) (uint64, uint64, []string, error) {
	stats, err := gnet.IOCounters(true)
	if err != nil {
		return 0, 0, nil, err
	}

	want := map[string]bool{}
	for _, part := range strings.Split(filter, ",") {
		if name := strings.TrimSpace(part); name != "" {
			want[name] = true
		}
	}

	var rx, tx uint64
	var ifaces []string
	for _, st := range stats {
		if len(want) > 0 {
			if !want[st.Name] {
				continue
			}
		} else if isIgnoredNic(st.Name) {
			continue
		}
		rx += st.BytesRecv
		tx += st.BytesSent
		ifaces = append(ifaces, st.Name)
	}

	// Fallback to all non-loopback interfaces if heuristic filtered everything out.
	if len(want) == 0 && len(ifaces) == 0 {
		for _, st := range stats {
			lower := strings.ToLower(strings.TrimSpace(st.Name))
			if lower == "lo" || lower == "lo0" {
				continue
			}
			rx += st.BytesRecv
			tx += st.BytesSent
			ifaces = append(ifaces, st.Name)
		}
	}
	sort.Strings(ifaces)
	return rx, tx, ifaces, nil
}

func loadTrafficNicFilter(db *gorm.DB) string {
	_, nicFilter := loadBillingSettings(db)
	return nicFilter
}

func ensureCalibrationLoadedLocked(db *gorm.DB) {
	if calibrationState.loaded && calibrationState.db == db {
		return
	}
	calibrationState.db = db
	calibrationState.loaded = true
	calibrationState.hasLastNic = false
	calibrationState.lastNicRx = 0
	calibrationState.lastNicTx = 0
	calibrationState.lastNicKey = ""
	calibrationState.lastIfaces = nil
	calibrationState.lastPersist = time.Time{}
	calibrationState.dirtyPending = false
	calibrationState.persistGen++
	calibrationState.persisted = TrafficCalibrationPersisted{Since: time.Now().Unix()}

	if db == nil {
		return
	}
	var row model.Setting
	if err := db.Where("key = ?", trafficCalibrationKey).Limit(1).Find(&row).Error; err == nil && row.Id > 0 && row.Value != "" {
		var saved TrafficCalibrationPersisted
		if json.Unmarshal([]byte(row.Value), &saved) == nil {
			if saved.Since <= 0 {
				saved.Since = time.Now().Unix()
			}
			calibrationState.persisted = saved
		}
	}
}

func persistCalibrationSnapshot(db *gorm.DB, snapshot TrafficCalibrationPersisted, gen uint64) error {
	if db == nil {
		return nil
	}
	raw, err := json.Marshal(snapshot)
	if err != nil {
		return err
	}
	val := string(raw)

	calibrationPersistMu.Lock()
	defer calibrationPersistMu.Unlock()

	calibrationMu.Lock()
	superseded := calibrationState.db != db || calibrationState.persistGen != gen
	calibrationMu.Unlock()
	if superseded {
		return nil
	}

	res := db.Model(&model.Setting{}).Where("key = ?", trafficCalibrationKey).Update("value", val)
	if res.Error != nil {
		logger.Warning("failed to persist traffic calibration:", res.Error)
		return res.Error
	}
	if res.RowsAffected == 0 {
		if err := db.Create(&model.Setting{Key: trafficCalibrationKey, Value: val}).Error; err != nil {
			logger.Warning("failed to create traffic calibration row:", err)
			return err
		}
	}
	return nil
}

func recordCalibrationSample(db *gorm.DB, rawProxyTotal, billedUserTotal int64) {
	recordCalibrationSampleWithFilter(db, loadTrafficNicFilter(db), rawProxyTotal, billedUserTotal, false)
}

func recordCalibrationSampleWithFilter(db *gorm.DB, nicFilter string, rawProxyTotal, billedUserTotal int64, forcePersist bool) {
	curRx, curTx, ifaces, err := nicCountersReader(nicFilter)

	calibrationMu.Lock()
	ensureCalibrationLoadedLocked(db)

	var deltaRx, deltaTx int64
	if err == nil {
		ifaceKey := strings.Join(ifaces, ",")
		if calibrationState.hasLastNic && calibrationState.lastNicKey == ifaceKey {
			if curRx >= calibrationState.lastNicRx {
				deltaRx = int64(curRx - calibrationState.lastNicRx)
			}
			if curTx >= calibrationState.lastNicTx {
				deltaTx = int64(curTx - calibrationState.lastNicTx)
			}
		}
		calibrationState.hasLastNic = true
		calibrationState.lastNicRx = curRx
		calibrationState.lastNicTx = curTx
		calibrationState.lastNicKey = ifaceKey
		calibrationState.lastIfaces = ifaces
	}

	if deltaRx > 0 {
		calibrationState.persisted.NicRx += deltaRx
		calibrationState.dirtyPending = true
	}
	if deltaTx > 0 {
		calibrationState.persisted.NicTx += deltaTx
		calibrationState.dirtyPending = true
	}
	if rawProxyTotal > 0 {
		calibrationState.persisted.RawProxy += rawProxyTotal
		calibrationState.dirtyPending = true
	}
	if billedUserTotal > 0 {
		calibrationState.persisted.BilledUser += billedUserTotal
		calibrationState.dirtyPending = true
	}

	shouldPersist := calibrationState.dirtyPending && (forcePersist || calibrationState.lastPersist.IsZero() || time.Since(calibrationState.lastPersist) >= calibrationPersistMinWait)
	var snapshot TrafficCalibrationPersisted
	var gen uint64
	if shouldPersist {
		calibrationState.persistGen++
		gen = calibrationState.persistGen
		snapshot = calibrationState.persisted
		calibrationState.dirtyPending = false
		calibrationState.lastPersist = time.Now()
	}
	calibrationMu.Unlock()

	if shouldPersist {
		if err := persistCalibrationSnapshot(db, snapshot, gen); err != nil {
			calibrationMu.Lock()
			if calibrationState.db == db && calibrationState.persistGen == gen {
				calibrationState.dirtyPending = true
				calibrationState.lastPersist = time.Time{}
			}
			calibrationMu.Unlock()
		}
	}
}

func roundTo(val float64, places int) float64 {
	if math.IsNaN(val) || math.IsInf(val, 0) {
		return 0
	}
	pow := math.Pow(10, float64(places))
	return math.Round(val*pow) / pow
}

// GetTrafficCalibration returns the live VPS NIC vs panel billed traffic
// reconciliation metrics for the Dashboard tile.
func (s *ServerService) GetTrafficCalibration() map[string]interface{} {
	db := database.GetDB()
	mode, nicFilter := loadBillingSettings(db)
	factor := billingModeFactor(mode)

	curRx, curTx, ifaces, err := nicCountersReader(nicFilter)

	calibrationMu.Lock()
	ensureCalibrationLoadedLocked(db)
	// Include any NIC delta since the last 10s cron tick so the dashboard card
	// feels live without double-counting on the next tick.
	liveRx := calibrationState.persisted.NicRx
	liveTx := calibrationState.persisted.NicTx
	if err == nil {
		ifaceKey := strings.Join(ifaces, ",")
		if calibrationState.hasLastNic && calibrationState.lastNicKey == ifaceKey {
			if curRx >= calibrationState.lastNicRx {
				liveRx += int64(curRx - calibrationState.lastNicRx)
			}
			if curTx >= calibrationState.lastNicTx {
				liveTx += int64(curTx - calibrationState.lastNicTx)
			}
		} else {
			calibrationState.hasLastNic = true
			calibrationState.lastNicRx = curRx
			calibrationState.lastNicTx = curTx
			calibrationState.lastNicKey = ifaceKey
			calibrationState.lastIfaces = ifaces
		}
	} else {
		ifaces = calibrationState.lastIfaces
	}
	since := calibrationState.persisted.Since
	rawProxy := calibrationState.persisted.RawProxy
	billedUser := calibrationState.persisted.BilledUser
	calibrationMu.Unlock()

	nicBilled := liveTx
	if mode == BillingModeTwoWay {
		nicBilled = liveRx + liveTx
	}

	diffBytes := billedUser - nicBilled
	diffPercent := 0.0
	if nicBilled > 0 {
		diffPercent = roundTo(float64(diffBytes)/float64(nicBilled)*100.0, 1)
	}

	effectiveRate := 0.0
	recommendedRate := 0.0
	if rawProxy > 0 && nicBilled > 0 {
		rawEff := float64(nicBilled) / float64(rawProxy)
		effectiveRate = roundTo(rawEff, 2)
		recommendedRate = roundTo(rawEff/factor, 2)
	}

	if ifaces == nil {
		ifaces = []string{}
	}

	return map[string]interface{}{
		"billingMode":     mode,
		"billingFactor":   factor,
		"since":           since,
		"interfaces":      ifaces,
		"nicRx":           liveRx,
		"nicTx":           liveTx,
		"nicBilled":       nicBilled,
		"rawProxy":        rawProxy,
		"billedUser":      billedUser,
		"diffBytes":       diffBytes,
		"diffPercent":     diffPercent,
		"effectiveRate":   effectiveRate,
		"recommendedRate": recommendedRate,
	}
}

// ResetTrafficCalibration zeroes the cumulative NIC vs panel calibration window
// starting from now.
func (s *StatsService) ResetTrafficCalibration() error {
	db := database.GetDB()
	nicFilter := loadTrafficNicFilter(db)
	curRx, curTx, ifaces, err := nicCountersReader(nicFilter)

	calibrationMu.Lock()
	ensureCalibrationLoadedLocked(db)
	calibrationState.persisted = TrafficCalibrationPersisted{
		Since: time.Now().Unix(),
	}
	if err == nil {
		calibrationState.hasLastNic = true
		calibrationState.lastNicRx = curRx
		calibrationState.lastNicTx = curTx
		calibrationState.lastNicKey = strings.Join(ifaces, ",")
		calibrationState.lastIfaces = ifaces
	} else {
		calibrationState.hasLastNic = false
	}
	calibrationState.persistGen++
	gen := calibrationState.persistGen
	snapshot := calibrationState.persisted
	calibrationState.dirtyPending = false
	calibrationState.lastPersist = time.Now()
	calibrationMu.Unlock()

	if pErr := persistCalibrationSnapshot(db, snapshot, gen); pErr != nil {
		calibrationMu.Lock()
		if calibrationState.db == db && calibrationState.persistGen == gen {
			calibrationState.dirtyPending = true
			calibrationState.lastPersist = time.Time{}
		}
		calibrationMu.Unlock()
		return pErr
	}
	return nil
}
