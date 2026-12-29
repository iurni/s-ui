package app

import (
	"log"
	"time"

	"github.com/alireza0/s-ui/config"
	"github.com/alireza0/s-ui/core"
	"github.com/alireza0/s-ui/cronjob"
	"github.com/alireza0/s-ui/database"
	"github.com/alireza0/s-ui/logger"
	"github.com/alireza0/s-ui/service"
	"github.com/alireza0/s-ui/sub"
	"github.com/alireza0/s-ui/web"

	"github.com/op/go-logging"
)

type APP struct {
	service.SettingService
	configService *service.ConfigService
	webServer     *web.Server
	subServer     *sub.Server
	cronJob       *cronjob.CronJob
	logger        *logging.Logger
	core          *core.Core
}

func NewApp() *APP {
	return &APP{}
}

func (a *APP) Init() error {
	log.Printf("%v %v", config.GetName(), config.GetVersion())

	a.initLog()

	err := database.InitDB(config.GetDBPath())
	if err != nil {
		return err
	}

	// Init Setting
	a.SettingService.GetAllSetting()

	a.core = core.NewCore()

	a.cronJob = cronjob.NewCronJob()
	a.webServer = web.NewServer()
	a.subServer = sub.NewServer()

	a.configService = service.NewConfigService(a.core)

	return nil
}

func (a *APP) Start() error {
	// Clear any shutdown gate left by a previous Stop() (e.g. RestartApp).
	service.EndShutdown()

	loc, err := a.SettingService.GetTimeLocation()
	if err != nil {
		return err
	}

	trafficAge, err := a.SettingService.GetTrafficAge()
	if err != nil {
		return err
	}

	statsBucketSeconds, err := a.SettingService.GetStatsBucketSeconds()
	if err != nil {
		return err
	}

	err = a.cronJob.Start(loc, trafficAge, statsBucketSeconds)
	if err != nil {
		return err
	}

	err = a.webServer.Start()
	if err != nil {
		a.cronJob.StopWait(5 * time.Second)
		return err
	}

	err = a.subServer.Start()
	if err != nil {
		if stopErr := a.webServer.Stop(); stopErr != nil {
			logger.Warning("rollback Web Server err:", stopErr)
		}
		a.cronJob.StopWait(5 * time.Second)
		return err
	}

	// StartCore does nothing while maintenance is on, so say why rather than
	// leave the operator looking at a panel that came up with no core.
	if maintenance, mErr := a.SettingService.GetMaintenance(); mErr == nil && maintenance {
		logger.Warning("maintenance mode is on: core not started, clients cannot connect")
	} else {
		err = a.configService.StartCore()
		if err != nil {
			logger.Error(err)
		}
	}

	return nil
}

func (a *APP) Stop() {
	err := a.subServer.Stop()
	if err != nil {
		logger.Warning("stop Sub Server err:", err)
	}
	err = a.webServer.Stop()
	if err != nil {
		logger.Warning("stop Web Server err:", err)
	}
	// Block new core starts and abort queued detached restarts/reloads before
	// draining cron jobs and detached goroutines, so nothing can resurrect the
	// core after StopCore returns.
	service.BeginShutdown()
	// Stop scheduling new ticks, then cancel any in-flight core start so a
	// CheckCoreJob or detached restart stuck on a remote host unblocks and does
	// not deadlock waiting for cron/detached completion.
	cronCtx := a.cronJob.StopScheduling()
	if a.core != nil {
		a.core.CancelStart()
	}
	const shutdownDrainTimeout = 15 * time.Second
	deadline := time.Now().Add(shutdownDrainTimeout)
	if cronCtx != nil {
		timer := time.NewTimer(time.Until(deadline))
		select {
		case <-cronCtx.Done():
		case <-timer.C:
			logger.Warning("timed out waiting for cron jobs to finish")
		}
		timer.Stop()
	}
	if remaining := time.Until(deadline); remaining > 0 {
		if !service.WaitDetached(remaining) {
			logger.Warning("timed out waiting for detached core tasks to finish")
		}
	} else if !service.WaitDetached(100 * time.Millisecond) {
		logger.Warning("timed out waiting for detached core tasks to finish")
	}
	err = a.configService.StopCore()
	if err != nil {
		logger.Warning("stop Core err:", err)
	}
}

func (a *APP) initLog() {
	switch config.GetLogLevel() {
	case config.Debug:
		logger.InitLogger(logging.DEBUG)
	case config.Info:
		logger.InitLogger(logging.INFO)
	case config.Warn:
		logger.InitLogger(logging.WARNING)
	case config.Error:
		logger.InitLogger(logging.ERROR)
	default:
		log.Fatal("unknown log level:", config.GetLogLevel())
	}
}

// RestartApp stops everything and starts it again. Its error used to be
// dropped: a start that failed (a certificate the panel cannot load, say) left
// the process running with no web server, so the service looked up while the
// panel could not be reached, and nothing said why.
func (a *APP) RestartApp() error {
	a.Stop()
	return a.Start()
}

func (a *APP) GetCore() *core.Core {
	return a.core
}
