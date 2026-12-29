package cronjob

import (
	"github.com/alireza0/s-ui/logger"
	"github.com/alireza0/s-ui/service"
)

type DepleteJob struct {
	service.ClientService
	service.InboundService
}

func NewDepleteJob() *DepleteJob {
	return new(DepleteJob)
}

func (s *DepleteJob) Run() {
	if err := s.ClientService.DepleteAndSync(&s.InboundService); err != nil {
		logger.Error("Disable depleted users / sync failed: ", err)
	}
}
