//go:build linux

package upstream

import (
	"os/exec"
	"syscall"
)

// setParentDeathSignal 让子进程在网关被 SIGKILL 时也收到 SIGTERM（仅 Linux 支持）。
// 其它平台见 proc_bsd.go / proc_other.go 的空实现。
func setParentDeathSignal(cmd *exec.Cmd) {
	if cmd.SysProcAttr == nil {
		cmd.SysProcAttr = &syscall.SysProcAttr{}
	}
	cmd.SysProcAttr.Pdeathsig = syscall.SIGTERM
}
