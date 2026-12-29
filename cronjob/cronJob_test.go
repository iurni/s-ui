package cronjob

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/robfig/cron/v3"
)

type blockingJob struct {
	started chan struct{}
	release chan struct{}
	done    atomic.Bool
}

func (j *blockingJob) Run() {
	select {
	case j.started <- struct{}{}:
	default:
	}
	<-j.release
	j.done.Store(true)
}

// CronJob.Stop used to ignore the context returned by robfig/cron.Stop(),
// returning immediately while CheckCoreJob or StatsJob was still running.
func TestCronJobStopWaitsForRunningJobs(t *testing.T) {
	cj := NewCronJob()
	cj.cron = cron.New(cron.WithSeconds())
	job := &blockingJob{
		started: make(chan struct{}, 1),
		release: make(chan struct{}),
	}
	if _, err := cj.cron.AddJob("* * * * * *", job); err != nil {
		t.Fatal(err)
	}
	cj.cron.Start()

	select {
	case <-job.started:
	case <-time.After(3 * time.Second):
		t.Fatal("blocking job did not start")
	}

	stopReturned := make(chan struct{})
	go func() {
		cj.Stop()
		close(stopReturned)
	}()

	select {
	case <-stopReturned:
		t.Fatal("CronJob.Stop returned before running job finished")
	case <-time.After(120 * time.Millisecond):
		// Expected: Stop is waiting for the in-flight job.
	}

	close(job.release)

	select {
	case <-stopReturned:
	case <-time.After(3 * time.Second):
		t.Fatal("CronJob.Stop did not return after running job finished")
	}
	if !job.done.Load() {
		t.Fatal("expected running job to have completed before Stop returned")
	}
}

func TestCronJobStopNilIsSafe(t *testing.T) {
	var cj *CronJob
	cj.Stop()
	NewCronJob().Stop()
	if !NewCronJob().StopWait(time.Second) {
		t.Fatal("expected StopWait on unstarted CronJob to return true")
	}
}
