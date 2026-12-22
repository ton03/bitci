package bitci

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
	"time"
)

func (controller *Controller) lockOwner() (func(), error) {
	path := filepath.Join(controller.stateDir, "controller.lock")
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		file.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN) {
			return nil, fmt.Errorf("another controller owns state directory")
		}
		return nil, err
	}
	return func() {
		_ = syscall.Flock(int(file.Fd()), syscall.LOCK_UN)
		_ = file.Close()
	}, nil
}

func (controller *Controller) acquireStageLock(ctx context.Context) (func(), error) {
	controller.initStageGate()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	select {
	case <-controller.stageGate:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	gitMetadata, err := gitCommonDirectory(controller.configPath)
	if err != nil {
		controller.stageGate <- struct{}{}
		return func() {}, nil
	}
	file, err := os.OpenFile(filepath.Join(gitMetadata, "bitci-stage.lock"), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		controller.stageGate <- struct{}{}
		return nil, err
	}
	release := func() {
		_ = syscall.Flock(int(file.Fd()), syscall.LOCK_UN)
		_ = file.Close()
		controller.stageGate <- struct{}{}
	}
	for {
		err = syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		if err == nil {
			return release, nil
		}
		if !errors.Is(err, syscall.EWOULDBLOCK) && !errors.Is(err, syscall.EAGAIN) {
			release()
			return nil, err
		}
		timer := time.NewTimer(25 * time.Millisecond)
		select {
		case <-ctx.Done():
			if !timer.Stop() {
				<-timer.C
			}
			release()
			return nil, ctx.Err()
		case <-timer.C:
		}
	}
}

func (controller *Controller) initStageGate() {
	controller.stageInit.Do(func() {
		controller.stageGate = make(chan struct{}, 1)
		controller.stageGate <- struct{}{}
	})
}

func (controller *Controller) acquireOwner() (func(), error) {
	controller.ownerMu.Lock()
	defer controller.ownerMu.Unlock()
	if controller.ownerCount > 0 {
		controller.ownerCount++
		return controller.releaseOwner, nil
	}
	release, err := controller.lockOwner()
	if err != nil {
		return nil, err
	}
	controller.ownerRelease = release
	controller.ownerCount = 1
	return controller.releaseOwner, nil
}

func (controller *Controller) releaseOwner() {
	controller.ownerMu.Lock()
	defer controller.ownerMu.Unlock()
	controller.ownerCount--
	if controller.ownerCount == 0 {
		release := controller.ownerRelease
		controller.ownerRelease = nil
		release()
	}
}
