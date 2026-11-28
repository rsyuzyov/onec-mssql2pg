//go:build linux

package main

import (
	"os/exec"
	"syscall"
)

// bindChildToParent — дочерний bcp получает SIGKILL, если утилита умерла (kill, падение, OOM).
// Без этого bcp остается сиротой навсегда: он сам открывает /dev/fd/3 на чтение и запись, держит
// читающий конец своего канала, поэтому смерть читателя не дает ему EPIPE — bcp висит в записи в канал
// и держит сеанс на источнике (проверено 28.11: kill читателя-помощника — 3 bcp висели в anon_pipe_write).
// Сигнал переживает exec (nice -n 10 bcp ...).
func bindChildToParent(command *exec.Cmd) {
	if command.SysProcAttr == nil {
		command.SysProcAttr = &syscall.SysProcAttr{}
	}
	command.SysProcAttr.Pdeathsig = syscall.SIGKILL
}
