//go:build windows

package main

import "syscall"

func selfCPUSplit() (user, sys float64) {
	var creation, exit, kernel, u syscall.Filetime
	h, err := syscall.GetCurrentProcess()
	if err != nil {
		return 0, 0
	}
	if err := syscall.GetProcessTimes(h, &creation, &exit, &kernel, &u); err != nil {
		return 0, 0
	}
	return float64(u.Nanoseconds()) / 1e9, float64(kernel.Nanoseconds()) / 1e9
}
