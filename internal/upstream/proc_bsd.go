//go:build unix && !linux

package upstream

import "os/exec"

// setParentDeathSignal 在不支持 Pdeathsig 的 unix 平台上是空操作。
// 网关被 SIGKILL 时子进程仍可能残留，因此必须走优雅退出路径。
func setParentDeathSignal(*exec.Cmd) {}
