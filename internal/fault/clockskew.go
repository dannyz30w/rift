package fault

import (
	"context"
	"fmt"
	"runtime"
	"time"
)

// ApplyClockSkew injects a wall-clock offset into a running Weaviate container process
// using github.com/bkaznowski/epochd (faketimectl). Linux x86-64 only.
func ApplyClockSkew(ctx context.Context, runner CmdRunner, container string, skewMs int64) (int, error) {
	if runtime.GOOS != "linux" || runtime.GOARCH != "amd64" {
		return 0, fmt.Errorf("epochd clock skew requires linux/amd64, running on %s/%s", runtime.GOOS, runtime.GOARCH)
	}
	pid, err := ContainerPID(ctx, runner, container)
	if err != nil {
		return 0, fmt.Errorf("resolve container PID: %w", err)
	}
	// Note: pinned epochd v0.9.0 (`faketimectl inject --time`) strictly requires
	// RFC3339 (second resolution) and rejects RFC3339Nano timestamps.
	targetTime := time.Now().UTC().Add(time.Duration(skewMs) * time.Millisecond).Format(time.RFC3339)
	if _, err := runner.Run(ctx, "faketimectl", "inject",
		"--pid", fmt.Sprintf("%d", pid),
		"--time", targetTime,
	); err != nil {
		return pid, fmt.Errorf("faketimectl inject pid=%d: %w", pid, err)
	}
	return pid, nil
}

// ResetClockSkew restores real wall-clock time on the target PID.
func ResetClockSkew(ctx context.Context, runner CmdRunner, pid int) error {
	if pid <= 0 || runtime.GOOS != "linux" || runtime.GOARCH != "amd64" {
		return nil
	}
	_, err := runner.Run(ctx, "faketimectl", "reset", "--pid", fmt.Sprintf("%d", pid))
	return err
}
