//go:build !unix

package upstream

import "os/exec"

// processGroupSupported 标记当前平台是否支持按进程组回收子进程。
const processGroupSupported = false

// configureProcessGroup 在不支持进程组的平台上是空操作。
func configureProcessGroup(*exec.Cmd) {}

// setParentDeathSignal 在不支持 Pdeathsig 的平台上是空操作。
func setParentDeathSignal(*exec.Cmd) {}

// terminateProcessGroup 在不支持进程组的平台上是空操作。
func terminateProcessGroup(int) error { return nil }

// killProcessGroup 在不支持进程组的平台上是空操作。
func killProcessGroup(int) error { return nil }

// processAlive 在不支持进程组的平台上恒为 false。
func processAlive(int) bool { return false }

// processGroupAlive 在不支持进程组的平台上恒为 false。
func processGroupAlive(int) bool { return false }
