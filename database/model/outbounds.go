package model

import (
	"encoding/json"
	"fmt"
)

type Outbound struct {
	Id      uint            `json:"id" form:"id" gorm:"primaryKey;autoIncrement"`
	Type    string          `json:"type" form:"type"`
	Tag     string          `json:"tag" form:"tag" gorm:"unique"`
	Options json.RawMessage `json:"-" form:"-"`

	// TrafficRate is the billing multiplier applied to traffic leaving through
	// this outbound (1 = normal, 0 = free). Panel metadata only; never emitted
	// into sing-box config JSON.
	TrafficRate    float64 `json:"traffic_rate" form:"traffic_rate" gorm:"default:1;not null"`
	TrafficRateSet bool    `json:"-" form:"-" gorm:"-"`
}

func (o *Outbound) UnmarshalJSON(data []byte) error {
	var err error
	var raw map[string]interface{}
	if err = json.Unmarshal(data, &raw); err != nil {
		return err
	}

	// Extract fixed fields and store the rest in Options
	if val, exists := raw["id"].(float64); exists {
		o.Id = uint(val)
	}
	delete(raw, "id")
	o.Type, _ = raw["type"].(string)
	delete(raw, "type")
	o.Tag, _ = raw["tag"].(string)
	delete(raw, "tag")

	o.TrafficRate = 1
	o.TrafficRateSet = false
	if rawRate, exists := raw["traffic_rate"]; exists {
		if rawRate != nil {
			val, ok := rawRate.(float64)
			if !ok {
				return fmt.Errorf("invalid traffic_rate")
			}
			o.TrafficRate = val
			o.TrafficRateSet = true
		}
		delete(raw, "traffic_rate")
	}

	// Remaining fields
	o.Options, err = json.MarshalIndent(raw, "", "  ")
	return err
}

// MarshalJSON customizes marshalling
func (o Outbound) MarshalJSON() ([]byte, error) {
	// Combine fixed fields and dynamic fields into one map
	combined := make(map[string]interface{})
	combined["type"] = o.Type
	combined["tag"] = o.Tag

	if o.Options != nil {
		var restFields map[string]json.RawMessage
		if err := json.Unmarshal(o.Options, &restFields); err != nil {
			return nil, err
		}

		for k, v := range restFields {
			combined[k] = v
		}
	}

	if tlsRaw, ok := combined["tls"].(json.RawMessage); ok {
		var tlsObj map[string]interface{}
		if json.Unmarshal(tlsRaw, &tlsObj) == nil {
			if enabled, _ := tlsObj["enabled"].(bool); !enabled {
				delete(combined, "tls")
			}
		}
	}

	return json.Marshal(combined)
}
