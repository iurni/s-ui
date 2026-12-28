package model

import (
	"encoding/json"
	"fmt"
)

type Inbound struct {
	Id     uint   `json:"id" form:"id" gorm:"primaryKey;autoIncrement"`
	Type   string `json:"type" form:"type"`
	Tag    string `json:"tag" form:"tag" gorm:"unique"`
	Enable bool   `json:"enable" form:"enable" gorm:"default:true"`
	// EnableSet reports whether the decoded JSON gave the switch as a boolean
	EnableSet bool `json:"-" form:"-" gorm:"-"`

	// TrafficRate is the billing multiplier applied to traffic arriving through
	// this inbound (1 = normal, 0 = free, e.g. 1.25 for FEC overhead). It is
	// panel metadata and never emitted into sing-box config JSON.
	TrafficRate    float64 `json:"traffic_rate" form:"traffic_rate" gorm:"default:1;not null"`
	TrafficRateSet bool    `json:"-" form:"-" gorm:"-"`

	// Foreign key to tls table
	TlsId uint `json:"tls_id" form:"tls_id"`
	Tls   *Tls `json:"tls" form:"tls" gorm:"foreignKey:TlsId;references:Id"`

	Addrs   json.RawMessage `json:"addrs" form:"addrs"`
	OutJson json.RawMessage `json:"out_json" form:"out_json"`
	Options json.RawMessage `json:"-" form:"-"`
}

func (i *Inbound) UnmarshalJSON(data []byte) error {
	var err error
	var raw map[string]interface{}
	if err = json.Unmarshal(data, &raw); err != nil {
		return err
	}

	// Extract fixed fields and store the rest in Options
	if val, exists := raw["id"].(float64); exists {
		i.Id = uint(val)
	}
	delete(raw, "id")
	i.Type, _ = raw["type"].(string)
	delete(raw, "type")
	i.Tag, _ = raw["tag"].(string)
	delete(raw, "tag")
	// Absent means enabled when the inbound is new, so callers that predate
	// the switch keep working. On an edit it means the switch was not
	// touched: EnableSet tells the save to keep the stored value.
	i.Enable = true
	i.EnableSet = false
	if val, exists := raw["enable"].(bool); exists {
		i.Enable = val
		i.EnableSet = true
	}
	delete(raw, "enable")

	i.TrafficRate = 1
	i.TrafficRateSet = false
	if rawRate, exists := raw["traffic_rate"]; exists {
		if rawRate != nil {
			val, ok := rawRate.(float64)
			if !ok {
				return fmt.Errorf("invalid traffic_rate")
			}
			i.TrafficRate = val
			i.TrafficRateSet = true
		}
		delete(raw, "traffic_rate")
	}

	// TlsId
	if val, exists := raw["tls_id"].(float64); exists {
		i.TlsId = uint(val)
	}
	delete(raw, "tls_id")
	delete(raw, "tls")
	delete(raw, "users")

	// Addrs
	i.Addrs, _ = json.MarshalIndent(raw["addrs"], "", "  ")
	delete(raw, "addrs")

	// OutJson
	i.OutJson, _ = json.MarshalIndent(raw["out_json"], "", "  ")
	delete(raw, "out_json")

	// Remaining fields
	i.Options, err = json.MarshalIndent(raw, "", "  ")
	return err
}

// MarshalJSON customizes marshalling
func (i Inbound) MarshalJSON() ([]byte, error) {
	// Combine fixed fields and dynamic fields into one map
	combined := make(map[string]interface{})
	combined["type"] = i.Type
	combined["tag"] = i.Tag
	if i.Tls != nil {
		combined["tls"] = i.Tls.Server
	}

	if i.Options != nil {
		var restFields map[string]json.RawMessage
		if err := json.Unmarshal(i.Options, &restFields); err != nil {
			return nil, err
		}

		for k, v := range restFields {
			combined[k] = v
		}
	}

	return json.Marshal(combined)
}

func (i Inbound) MarshalFull() (*map[string]interface{}, error) {
	combined := make(map[string]interface{})
	combined["id"] = i.Id
	combined["type"] = i.Type
	combined["tag"] = i.Tag
	combined["enable"] = i.Enable
	combined["traffic_rate"] = i.TrafficRate
	combined["tls_id"] = i.TlsId
	combined["addrs"] = i.Addrs
	combined["out_json"] = i.OutJson

	if i.Options != nil {
		var restFields map[string]interface{}
		if err := json.Unmarshal(i.Options, &restFields); err != nil {
			return nil, err
		}

		for k, v := range restFields {
			combined[k] = v
		}
	}
	return &combined, nil
}
