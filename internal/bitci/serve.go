package bitci

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"sync"
	"time"

	"modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"
)

func (controller *Controller) Serve(ctx context.Context, maxWorkers int, interval time.Duration, socketPath string, httpAddresses ...string) error {
	if maxWorkers < 0 || (maxWorkers == 0 && controller.ClusterListen == "") {
		return fmt.Errorf("max-workers must be positive, or zero with a runner listen address")
	}
	if len(httpAddresses) > 1 {
		return fmt.Errorf("serve accepts at most one dashboard address")
	}
	release, err := controller.acquireOwner()
	if err != nil {
		return err
	}
	defer release()
	controller.serving.Store(true)
	defer controller.serving.Store(false)
	listener, err := controller.Listen(socketPath)
	if err != nil {
		return err
	}
	defer listener.Close()
	if err := controller.RecoverInterrupted(); err != nil {
		return err
	}
	httpAddress := ""
	if len(httpAddresses) > 0 {
		httpAddress = httpAddresses[0]
	}
	var dashboard *http.Server
	var dashboardListener net.Listener
	if httpAddress != "" {
		dashboardListener, err = listenDashboard(httpAddress)
		if err != nil {
			return err
		}
		dashboard = &http.Server{Handler: controller.DashboardHandler(), ReadHeaderTimeout: 5 * time.Second}
	}
	if interval <= 0 {
		interval = time.Second
	}
	runContext, cancel := context.WithCancel(ctx)
	defer cancel()
	errors := make(chan error, maxWorkers+2)
	var workers sync.WaitGroup
	workers.Add(1)
	go func() {
		defer workers.Done()
		if err := controller.ServeRPC(runContext, listener); err != nil {
			errors <- err
		}
	}()
	if dashboard != nil {
		go func() {
			err := dashboard.Serve(dashboardListener)
			if err != nil && err != http.ErrServerClosed {
				errors <- err
			}
		}()
	}
	go controller.serveRecovery(runContext, interval, errors)
	if len(controller.Watch) > 0 {
		workers.Add(1)
		go func() {
			defer workers.Done()
			controller.serveWatch(runContext, watchInterval)
		}()
	}
	if controller.ClusterListen != "" {
		cluster, err := controller.listenCluster(controller.ClusterListen)
		if err != nil {
			cancel()
			return err
		}
		workers.Add(1)
		go func() {
			defer workers.Done()
			if err := cluster.serve(runContext); err != nil {
				errors <- err
			}
		}()
	}
	for worker := 0; worker < maxWorkers; worker++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			controller.serveWorker(runContext, maxWorkers, interval, errors)
		}()
	}
	shutdown := func() {
		cancel()
		_ = listener.Close()
		if dashboard != nil {
			shutdownContext, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
			_ = dashboard.Shutdown(shutdownContext)
			shutdownCancel()
			_ = dashboardListener.Close()
		}
		workers.Wait()
	}
	for {
		select {
		case <-ctx.Done():
			shutdown()
			return nil
		case err := <-errors:
			if err != nil {
				shutdown()
				return err
			}
		}
	}
}

func (controller *Controller) serveWorker(ctx context.Context, maxWorkers int, interval time.Duration, errors chan<- error) {
	for {
		ran, err := controller.runOnce(ctx, maxWorkers)
		if err != nil {
			if ran || !isSQLiteBusy(err) {
				errors <- err
				return
			}
		}
		if ran && err == nil {
			continue
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(interval):
		}
	}
}

func isSQLiteBusy(err error) bool {
	var sqliteError *sqlite.Error
	return errors.As(err, &sqliteError) && sqliteError.Code()&0xff == sqlite3.SQLITE_BUSY
}
