package cronjob

import (
	"github.com/alireza0/s-ui/logger"
	"github.com/alireza0/s-ui/service"
)

type StatsJob struct {
	service.StatsService
	service.ClientService
	service.InboundService
	enableTraffic bool
	bucketSeconds int64
}

func NewStatsJob(saveTraffic bool, bucketSeconds int64) *StatsJob {
	return &StatsJob{
		enableTraffic: saveTraffic,
		bucketSeconds: bucketSeconds,
	}
}

func (s *StatsJob) Run() {
	hasDepleted, err := s.StatsService.SaveStatsCheckDeplete(s.enableTraffic, s.bucketSeconds)
	if err != nil {
		logger.Warning("Get stats failed: ", err)
	}
	if hasDepleted {
		if err := s.ClientService.DepleteAndSync(&s.InboundService); err != nil {
			logger.Error("Immediate disable depleted users / sync failed: ", err)
		}
		return
	}
	if err := s.InboundService.SyncInboundsUsersWithRetry(nil); err != nil {
		logger.Error("unable to retry inbound users sync: ", err)
	}
}
