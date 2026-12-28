package migration

import (
	"encoding/json"
	"fmt"

	"github.com/alireza0/s-ui/util/common"

	"gorm.io/gorm"
)

const customProtocolPasswordLength = 10

// ensureCustomProtocolClientConfigs gives every existing client mieru and
// tsubasa credentials when those protocol entries are absent from its config.
// Existing entries are left untouched, so running it repeatedly is a no-op.
func ensureCustomProtocolClientConfigs(tx *gorm.DB) (int, error) {
	if !tx.Migrator().HasTable("clients") {
		return 0, nil
	}
	var clients []clientRow
	if err := tx.Raw("SELECT id, name, config FROM clients").Scan(&clients).Error; err != nil {
		return 0, err
	}

	changed := 0
	for _, client := range clients {
		config := map[string]json.RawMessage{}
		if len(client.Config) > 0 {
			if err := json.Unmarshal(client.Config, &config); err != nil {
				fmt.Printf("custom protocols: skipping client %q, cannot parse config: %v\n", client.Name, err)
				continue
			}
		}
		if config == nil {
			config = map[string]json.RawMessage{}
		}

		updated := false
		for _, proto := range []string{"mieru", "tsubasa"} {
			if _, exists := config[proto]; exists {
				continue
			}
			entry, err := json.Marshal(map[string]string{
				"name":     client.Name,
				"password": common.Random(customProtocolPasswordLength),
			})
			if err != nil {
				return 0, err
			}
			config[proto] = entry
			updated = true
		}
		if !updated {
			continue
		}

		encoded, err := json.Marshal(config)
		if err != nil {
			return 0, err
		}
		if err := tx.Exec("UPDATE clients SET config = ? WHERE id = ?", encoded, client.Id).Error; err != nil {
			return 0, err
		}
		changed++
	}
	if changed > 0 {
		fmt.Printf("custom protocols: added mieru/tsubasa credentials to %d client(s)\n", changed)
	}
	return changed, nil
}
