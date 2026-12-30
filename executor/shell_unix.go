//go:build !windows

package executor

import (
	"os/exec"
	"syscall"
	"time"
)

// configureShellProcess makes a shell job cancellable as a whole process group.
// exec.CommandContext only kills the /bin/sh parent; pipelines and background
// children survive, inherit the stdout/stderr pipes and keep cmd.Run() blocked
// long after the context deadline. Killing -pgid plus WaitDelay fixes both the
// leaked children and the wait on their inherited pipes.
func configureShellProcess(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		if cmd.Process == nil {
			return nil
		}
		return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
	}
	cmd.WaitDelay = 2 * time.Second
}
