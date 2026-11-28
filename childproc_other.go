//go:build !linux

package main

import "os/exec"

// bindChildToParent — вне Linux ничего не делает: в Windows bcp пишет в именованный канал утилиты,
// и смерть утилиты закрывает канал — запись bcp падает, и он выходит сам.
func bindChildToParent(command *exec.Cmd) {}
