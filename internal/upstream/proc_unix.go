//go:build unix

package upstream

import (
	"errors"
	"os/exec"
	"syscall"
)

// processGroupSupported 标记当前平台是否支持按进程组回收子进程。
const processGroupSupported = true

// configureProcessGroup 让子进程成为新进程组的组长。
// 这样关闭时可以对整个进程组发信号，把 npx / node 之类的孙进程一并回收。
func configureProcessGroup(cmd *exec.Cmd) {
	if cmd.SysProcAttr == nil {
		cmd.SysProcAttr = &syscall.SysProcAttr{}
	}
	cmd.SysProcAttr.Setpgid = true
}

// terminateProcessGroup 向整个进程组发送 SIGTERM。
func terminateProcessGroup(pid int) error { return signalGroup(pid, syscall.SIGTERM) }

// killProcessGroup 向整个进程组发送 SIGKILL。
func killProcessGroup(pid int) error { return signalGroup(pid, syscall.SIGKILL) }

// processAlive 报告单个进程是否仍然存活。
func processAlive(pid int) bool {
	if pid <= 0 {
		return false
	}
	err := syscall.Kill(pid, 0)
	return err == nil || errors.Is(err, syscall.EPERM)
}

// processGroupAlive 报告进程组是否仍有存活进程。
func processGroupAlive(pid int) bool {
	if pid <= 0 {
		return false
	}
	err := syscall.Kill(-pid, 0)
	return err == nil || errors.Is(err, syscall.EPERM)
}

func signalGroup(pid int, sig syscall.Signal) error {
	if pid <= 0 {
		return nil
	}
	if err := syscall.Kill(-pid, sig); err != nil && !errors.Is(err, syscall.ESRCH) {
		return err
	}
	return nil
}
