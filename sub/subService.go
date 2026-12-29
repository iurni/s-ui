package sub

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/alireza0/s-ui/database"
	"github.com/alireza0/s-ui/database/model"
	"github.com/alireza0/s-ui/service"
	"github.com/alireza0/s-ui/util"

	"gorm.io/gorm"
)

type SubService struct {
	service.SettingService
	LinkService
}

func (s *SubService) GetSubs(subId string) (*string, []string, error) {
	return s.getSubs(subId, nil)
}

func (s *SubService) getSubs(subId string, transform func([]string) []string) (*string, []string, error) {
	client, err := s.getClientBySubId(subId)
	if err != nil {
		return nil, nil, err
	}

	db := database.GetDB()
	snap := loadSubSettings(db)

	clientInfo := ""
	if snap.showInfo {
		clientInfo = s.getClientInfo(client)
	}

	links, err := parseEnabledLinks(db, client.Links)
	if err != nil {
		return nil, nil, err
	}
	linksArray := s.LinkService.getLinks(links, "all", clientInfo)
	if transform != nil {
		linksArray = transform(linksArray)
	}
	result := strings.Join(linksArray, "\n")

	headers := util.GetHeaders(client, snap.updates)

	if snap.encode {
		result = base64.StdEncoding.EncodeToString([]byte(result))
	}

	return &result, headers, nil
}

// parseEnabledLinks decodes client.Links once and removes local links of
// disabled inbounds. They stay stored on the client so that enabling the
// inbound again brings them back.
func parseEnabledLinks(db *gorm.DB, raw json.RawMessage) ([]Link, error) {
	disabled, err := loadDisabledInbounds(db)
	if err != nil {
		return nil, err
	}
	var links []Link
	if err := json.Unmarshal(raw, &links); err != nil {
		return nil, nil
	}
	if len(disabled) == 0 {
		return links, nil
	}
	kept := links[:0]
	for _, link := range links {
		if link.Type == "local" {
			if _, off := disabled[link.Remark]; off {
				continue
			}
		}
		kept = append(kept, link)
	}
	return kept, nil
}

func (j *SubService) getClientBySubId(subId string) (*model.Client, error) {
	db := database.GetDB()
	client := &model.Client{}
	err := db.Model(model.Client{}).Where("enable = true and name = ?", subId).First(client).Error
	if err != nil {
		return nil, err
	}
	return client, nil
}

func (s *SubService) getClientHeaders(client *model.Client) []string {
	snap := loadSubSettings(database.GetDB())
	return util.GetHeaders(client, snap.updates)
}

func (s *SubService) getClientInfo(c *model.Client) string {
	now := time.Now().Unix()

	var result []string
	if vol := c.Volume - (c.Up + c.Down); vol > 0 {
		result = append(result, fmt.Sprintf("%s%s", s.formatTraffic(vol), "📊"))
	}
	if c.Expiry > 0 {
		result = append(result, fmt.Sprintf("%d%s⏳", (c.Expiry-now)/86400, "Days"))
	}
	if len(result) > 0 {
		return " " + strings.Join(result, " ")
	} else {
		return " ♾"
	}
}

func (s *SubService) formatTraffic(trafficBytes int64) string {
	if trafficBytes < 1024 {
		return fmt.Sprintf("%.2fB", float64(trafficBytes)/float64(1))
	} else if trafficBytes < (1024 * 1024) {
		return fmt.Sprintf("%.2fKB", float64(trafficBytes)/float64(1024))
	} else if trafficBytes < (1024 * 1024 * 1024) {
		return fmt.Sprintf("%.2fMB", float64(trafficBytes)/float64(1024*1024))
	} else if trafficBytes < (1024 * 1024 * 1024 * 1024) {
		return fmt.Sprintf("%.2fGB", float64(trafficBytes)/float64(1024*1024*1024))
	} else if trafficBytes < (1024 * 1024 * 1024 * 1024 * 1024) {
		return fmt.Sprintf("%.2fTB", float64(trafficBytes)/float64(1024*1024*1024*1024))
	} else {
		return fmt.Sprintf("%.2fEB", float64(trafficBytes)/float64(1024*1024*1024*1024*1024))
	}
}
