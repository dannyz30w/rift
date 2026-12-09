package fault

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

// CmdRunner executes shell commands (mockable in unit tests).
type CmdRunner interface {
	Run(ctx context.Context, name string, args ...string) (string, error)
}

// ExecRunner runs real OS commands via os/exec.
type ExecRunner struct{}

func (ExecRunner) Run(ctx context.Context, name string, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, name, args...)
	var out bytes.Buffer
	var errBuf bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &errBuf
	err := cmd.Run()
	if err != nil {
		return out.String(), fmt.Errorf("%s %s failed (%w): %s", name, strings.Join(args, " "), err, strings.TrimSpace(errBuf.String()))
	}
	return strings.TrimSpace(out.String()), nil
}

// ComposeUp starts a Docker Compose cluster in detached mode.
func ComposeUp(ctx context.Context, runner CmdRunner, composeFile string) error {
	_, err := runner.Run(ctx, "docker", "compose", "-f", composeFile, "up", "-d", "--build")
	return err
}

// ComposeDown tears down a Docker Compose cluster and its volumes.
func ComposeDown(ctx context.Context, runner CmdRunner, composeFile string) error {
	_, err := runner.Run(ctx, "docker", "compose", "-f", composeFile, "down", "-v", "--remove-orphans")
	return err
}

// ContainerIP returns the container's IPv4 address on the Compose bridge network.
func ContainerIP(ctx context.Context, runner CmdRunner, container string) (string, error) {
	out, err := runner.Run(ctx, "docker", "inspect", "-f", "{{range .NetworkSettings.Networks}}{{.IPAddress}} {{end}}", container)
	if err != nil {
		return "", err
	}
	fields := strings.Fields(out)
	if len(fields) == 0 {
		return "", fmt.Errorf("container %s has no network IP", container)
	}
	return fields[0], nil
}

// ContainerPID returns the host OS PID of a running container's main process.
func ContainerPID(ctx context.Context, runner CmdRunner, container string) (int, error) {
	out, err := runner.Run(ctx, "docker", "inspect", "-f", "{{.State.Pid}}", container)
	if err != nil {
		return 0, err
	}
	var pid int
	if _, err := fmt.Sscanf(strings.TrimSpace(out), "%d", &pid); err != nil || pid <= 0 {
		return 0, fmt.Errorf("invalid PID %q for container %s", out, container)
	}
	return pid, nil
}

// CaptureComposeLogs saves `docker compose logs` into outDir/compose.log for triage.
func CaptureComposeLogs(ctx context.Context, runner CmdRunner, composeFile, outDir, sinceISO string) error {
	if runner == nil {
		runner = ExecRunner{}
	}
	if composeFile == "" || outDir == "" {
		return nil
	}
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return err
	}
	args := []string{"compose", "-f", composeFile, "logs", "--no-color", "--timestamps"}
	if sinceISO != "" {
		args = append(args, "--since", sinceISO)
	}
	out, err := runner.Run(ctx, "docker", args...)
	logPath := filepath.Join(outDir, "compose.log")
	_ = os.WriteFile(logPath, []byte(out), 0o644)
	return err
}
