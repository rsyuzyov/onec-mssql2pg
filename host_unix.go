//go:build !windows

package main

import (
	"bufio"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
)

// lowerOwnPriority — nice 10 всем потокам процесса (в Linux приоритет — у потока, новые потоки
// наследуют его от создающего).
func lowerOwnPriority() error {
	taskDirs, _ := filepath.Glob("/proc/self/task/*")
	if len(taskDirs) == 0 {
		return syscall.Setpriority(syscall.PRIO_PROCESS, 0, 10)
	}
	var firstErr error
	for _, taskDir := range taskDirs {
		threadID, err := strconv.Atoi(filepath.Base(taskDir))
		if err != nil {
			continue
		}
		if err := syscall.Setpriority(syscall.PRIO_PROCESS, threadID, 10); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// lowPriorityCommand — команда под nice -n 10 (если nice есть), иначе как есть.
func lowPriorityCommand(command *exec.Cmd) {
	nicePath, err := exec.LookPath("nice")
	if err != nil {
		return
	}
	command.Args = append([]string{nicePath, "-n", "10"}, command.Args...)
	command.Path = nicePath
}

// processCPUSeconds — ЦП процесса и его завершившихся дочерних (bcp), user+sys, секунд.
func processCPUSeconds() float64 {
	var selfUsage, childUsage syscall.Rusage
	syscall.Getrusage(syscall.RUSAGE_SELF, &selfUsage)
	syscall.Getrusage(syscall.RUSAGE_CHILDREN, &childUsage)
	seconds := func(value syscall.Timeval) float64 { return float64(value.Sec) + float64(value.Usec)/1e6 }
	return seconds(selfUsage.Utime) + seconds(selfUsage.Stime) + seconds(childUsage.Utime) + seconds(childUsage.Stime)
}

// hostMemoryMB — всего и доступно памяти хоста утилиты, МБ (в контейнере LXC /proc/meminfo — его лимит).
func hostMemoryMB() (totalMB, availableMB int64) {
	file, err := os.Open("/proc/meminfo")
	if err != nil {
		return 0, 0
	}
	defer file.Close()
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		if len(fields) < 2 {
			continue
		}
		kilobytes, _ := strconv.ParseInt(fields[1], 10, 64)
		switch fields[0] {
		case "MemTotal:":
			totalMB = kilobytes / 1024
		case "MemAvailable:":
			availableMB = kilobytes / 1024
		}
	}
	return totalMB, availableMB
}

// hostLoadAverage — средняя загрузка за минуту (-1 — неизвестно).
func hostLoadAverage() float64 {
	content, err := os.ReadFile("/proc/loadavg")
	if err != nil {
		return -1
	}
	fields := strings.Fields(string(content))
	if len(fields) == 0 {
		return -1
	}
	load, err := strconv.ParseFloat(fields[0], 64)
	if err != nil {
		return -1
	}
	return load
}
