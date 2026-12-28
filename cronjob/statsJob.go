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
		return
	}
	if !hasDepleted {
		return
	}
	inboundIds, err := s.ClientService.DepleteClients()
	if err != nil {
		logger.Warning("Immediate disable depleted users failed: ", err)
		return
	}
	if len(inboundIds) > 0 {
		if err := s.InboundService.SyncInboundsUsers(inboundIds); err != nil {
			logger.Error("unable to update inbound users after depletion: ", err)
		}
	}
}
