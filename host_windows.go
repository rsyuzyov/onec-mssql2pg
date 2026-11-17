//go:build windows

package main

import (
	"os/exec"
	"syscall"
	"unsafe"

	"golang.org/x/sys/windows"
)

// lowerOwnPriority — класс приоритета BelowNormal; дочерние процессы (bcp) его наследуют.
func lowerOwnPriority() error {
	return windows.SetPriorityClass(windows.CurrentProcess(), windows.BELOW_NORMAL_PRIORITY_CLASS)
}

// lowPriorityCommand — дочерний процесс с классом BelowNormal.
func lowPriorityCommand(command *exec.Cmd) {
	if command.SysProcAttr == nil {
		command.SysProcAttr = &syscall.SysProcAttr{}
	}
	command.SysProcAttr.CreationFlags |= windows.BELOW_NORMAL_PRIORITY_CLASS
}

// processCPUSeconds — ЦП самого процесса (user+kernel), секунд; дочерние bcp сюда не входят.
func processCPUSeconds() float64 {
	var creationTime, exitTime, kernelTime, userTime windows.Filetime
	if err := windows.GetProcessTimes(windows.CurrentProcess(), &creationTime, &exitTime, &kernelTime, &userTime); err != nil {
		return 0
	}
	ticks := func(value windows.Filetime) float64 {
		return float64(uint64(value.HighDateTime)<<32 | uint64(value.LowDateTime))
	}
	return (ticks(kernelTime) + ticks(userTime)) / 1e7
}

type memoryStatusEx struct {
	length               uint32
	memoryLoad           uint32
	totalPhys            uint64
	availPhys            uint64
	totalPageFile        uint64
	availPageFile        uint64
	totalVirtual         uint64
	availVirtual         uint64
	availExtendedVirtual uint64
}

var globalMemoryStatusEx = windows.NewLazySystemDLL("kernel32.dll").NewProc("GlobalMemoryStatusEx")

// hostMemoryMB — всего и доступно физической памяти, МБ.
func hostMemoryMB() (totalMB, availableMB int64) {
	var status memoryStatusEx
	status.length = uint32(unsafe.Sizeof(status))
	if result, _, _ := globalMemoryStatusEx.Call(uintptr(unsafe.Pointer(&status))); result == 0 {
		return 0, 0
	}
	return int64(status.totalPhys >> 20), int64(status.availPhys >> 20)
}

// hostLoadAverage — в Windows нет; -1.
func hostLoadAverage() float64 { return -1 }
