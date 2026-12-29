package sub

import (
	"encoding/json"
	"maps"
	"regexp"
	"slices"
	"strconv"
	"sync/atomic"

	"github.com/alireza0/s-ui/database/model"
	"github.com/alireza0/s-ui/logger"
	"github.com/alireza0/s-ui/service"

	"gopkg.in/yaml.v3"
	"gorm.io/gorm"
)

var subSettingKeys = []string{
	"subShowInfo",
	"subEncode",
	"subUpdates",
	"subRemarkPrefix",
	"subJsonExt",
	"subClashExt",
	"subClashUdp",
	"subClashNoDefGrp",
	"subClashSprtAll",
}

type parsedClashTemplate struct {
	raw        string
	base       map[string]interface{}
	err        error
	takenNames []string
	filters    map[string]*regexp.Regexp
}

var defaultParsedClashTemplate = parseClashTemplate(basicClashConfig)

func parseClashTemplate(raw string) *parsedClashTemplate {
	tmpl := &parsedClashTemplate{
		raw: raw,
	}
	var base map[string]interface{}
	if err := yaml.Unmarshal([]byte(raw), &base); err != nil {
		tmpl.err = err
		tmpl.takenNames = slices.Clip([]string{"DIRECT", "REJECT", "REJECT-DROP", "PASS", "COMPATIBLE", "GLOBAL", "Proxy", "Auto"})
		return tmpl
	}
	if base == nil {
		base = map[string]interface{}{}
	}
	tmpl.base = base

	names := []string{"DIRECT", "REJECT", "REJECT-DROP", "PASS", "COMPATIBLE", "GLOBAL", "Proxy", "Auto"}
	for _, key := range []string{"proxies", "proxy-groups"} {
		for _, item := range proxyGroupList(base[key]) {
			if name, ok := item["name"].(string); ok {
				names = append(names, name)
			}
		}
	}
	tmpl.takenNames = slices.Clip(names)

	var filters map[string]*regexp.Regexp
	for _, group := range proxyGroupList(base["proxy-groups"]) {
		filter, _ := group["filter"].(string)
		if filter == "" {
			continue
		}
		if filters != nil {
			if _, seen := filters[filter]; seen {
				continue
			}
		}
		re, err := regexp.Compile(filter)
		if err != nil {
			logger.Warning("sub: invalid Clash proxy-group filter:", err)
			if filters == nil {
				filters = map[string]*regexp.Regexp{}
			}
			filters[filter] = nil
			continue
		}
		if filters == nil {
			filters = map[string]*regexp.Regexp{}
		}
		filters[filter] = re
	}
	tmpl.filters = filters
	return tmpl
}

// cloneClashTemplateBase shallow-clones every map/slice that ConvertToClashMeta
// and buildProxyGroups mutate, while sharing immutable sections (dns, tun,
// rule-providers, etc.) safely across concurrent subscription requests.
func cloneClashTemplateBase(tmpl *parsedClashTemplate) map[string]interface{} {
	if tmpl == nil || len(tmpl.base) == 0 {
		return make(map[string]interface{})
	}
	out := maps.Clone(tmpl.base)
	if pg, ok := out["proxy-groups"]; ok {
		groups := proxyGroupList(pg)
		if len(groups) > 0 {
			cloned := make([]map[string]interface{}, len(groups))
			for i, g := range groups {
				cloned[i] = maps.Clone(g)
			}
			out["proxy-groups"] = cloned
		}
	}
	if subRules, ok := out["sub-rules"].(map[string]interface{}); ok {
		out["sub-rules"] = maps.Clone(subRules)
	}
	return out
}

type subSettingsSnapshot struct {
	db            *gorm.DB
	gen           uint64
	showInfo      bool
	encode        bool
	updates       int
	remarkPrefix  bool
	jsonExtStr    string
	jsonExt       map[string]interface{}
	jsonExtErr    error
	clashExtStr   string
	clashTmpl     *parsedClashTemplate
	clashUdp      bool
	clashNoDefGrp bool
	clashSprtAll  bool
}

type disabledInboundsSnapshot struct {
	db       *gorm.DB
	gen      uint64
	disabled map[string]struct{}
}

var (
	subSettingsCache      atomic.Pointer[subSettingsSnapshot]
	disabledInboundsCache atomic.Pointer[disabledInboundsSnapshot]
)

func defaultSubSettingsSnapshot(db *gorm.DB, gen uint64) *subSettingsSnapshot {
	return &subSettingsSnapshot{
		db:            db,
		gen:           gen,
		showInfo:      false,
		encode:        true,
		updates:       12,
		remarkPrefix:  true,
		clashTmpl:     defaultParsedClashTemplate,
		clashUdp:      false,
		clashNoDefGrp: false,
		clashSprtAll:  false,
	}
}

func loadSubSettings(db *gorm.DB) *subSettingsSnapshot {
	gen := service.UpdateGeneration()
	if snap := subSettingsCache.Load(); snap != nil && snap.db == db && snap.gen == gen {
		return snap
	}
	snap := defaultSubSettingsSnapshot(db, gen)
	if db == nil {
		return snap
	}

	var rows []model.Setting
	if err := db.Model(model.Setting{}).Where("key IN ?", subSettingKeys).Find(&rows).Error; err != nil {
		return snap
	}
	seen := make(map[string]bool, len(rows))
	for _, row := range rows {
		if seen[row.Key] {
			continue
		}
		seen[row.Key] = true
		switch row.Key {
		case "subShowInfo":
			if v, err := strconv.ParseBool(row.Value); err == nil {
				snap.showInfo = v
			}
		case "subEncode":
			if v, err := strconv.ParseBool(row.Value); err == nil {
				snap.encode = v
			}
		case "subUpdates":
			if v, err := strconv.Atoi(row.Value); err == nil {
				snap.updates = v
			}
		case "subRemarkPrefix":
			if v, err := strconv.ParseBool(row.Value); err == nil {
				snap.remarkPrefix = v
			}
		case "subJsonExt":
			snap.jsonExtStr = row.Value
		case "subClashExt":
			snap.clashExtStr = row.Value
		case "subClashUdp":
			if v, err := strconv.ParseBool(row.Value); err == nil {
				snap.clashUdp = v
			}
		case "subClashNoDefGrp":
			if v, err := strconv.ParseBool(row.Value); err == nil {
				snap.clashNoDefGrp = v
			}
		case "subClashSprtAll":
			if v, err := strconv.ParseBool(row.Value); err == nil {
				snap.clashSprtAll = v
			}
		}
	}

	if len(snap.jsonExtStr) > 0 {
		var parsed map[string]interface{}
		if err := json.Unmarshal([]byte(snap.jsonExtStr), &parsed); err != nil {
			snap.jsonExtErr = err
		} else {
			snap.jsonExt = parsed
		}
	}
	if len(snap.clashExtStr) > 0 {
		snap.clashTmpl = parseClashTemplate(snap.clashExtStr)
	}

	subSettingsCache.Store(snap)
	return snap
}

func loadDisabledInbounds(db *gorm.DB) (map[string]struct{}, error) {
	if db == nil {
		return nil, nil
	}
	gen := service.UpdateGeneration()
	if snap := disabledInboundsCache.Load(); snap != nil && snap.db == db && snap.gen == gen {
		return snap.disabled, nil
	}
	var tags []string
	if err := db.Model(model.Inbound{}).Where("enable = ?", false).Pluck("tag", &tags).Error; err != nil {
		return nil, err
	}
	var disabled map[string]struct{}
	if len(tags) > 0 {
		disabled = make(map[string]struct{}, len(tags))
		for _, tag := range tags {
			disabled[tag] = struct{}{}
		}
	}
	disabledInboundsCache.Store(&disabledInboundsSnapshot{
		db:       db,
		gen:      gen,
		disabled: disabled,
	})
	return disabled, nil
}
