//go:build windows

package executor

import (
	"os/exec"
	"time"
)

// configureShellProcess is a no-op for process groups on Windows (no Setpgid /
// process-group signals). WaitDelay still prevents a cancelled command from
// blocking forever when a child inherited the output pipes. Shell jobs use
// /bin/sh and are therefore only meaningful on Unix-like systems.
func configureShellProcess(cmd *exec.Cmd) {
	cmd.WaitDelay = 2 * time.Second
}
