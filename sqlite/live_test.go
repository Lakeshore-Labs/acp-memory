package sqlite_test

import (
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/Lakeshore-Labs/acp-memory/memorytest"
	acp "github.com/coder/acp-go-sdk"
)

func TestALiveAgentRecallsWhatAnotherWasTold(t *testing.T) {
	j, file := open(t)
	command := filepath.Join(t.TempDir(), "acp-memory-sqlite")
	if out, err := exec.Command("go", "build", "-o", command, "./cmd/acp-memory-sqlite").CombinedOutput(); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	memorytest.Live(t, j, func(cwd string) acp.McpServer {
		return acp.McpServer{Stdio: &acp.McpServerStdio{Name: "memory", Command: command, Args: []string{"-db", file, "-cwd", cwd}, Env: []acp.EnvVariable{}}}
	})
}
