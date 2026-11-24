package testutil

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

const (
	minAPITokenBytes = 32
	yamlOwnerRW      = 0o600
)

func ValidToken() string { return strings.Repeat("a", minAPITokenBytes) }

func MinimalYAML(token string) string {
	return "api_token: \"" + token + "\"\nlog_level: info\nlog_stack_traces: false\n"
}

func WriteTempConfig(dir, token string) (string, error) {
	path := filepath.Join(dir, "hopper.yaml")

	err := os.WriteFile(path, []byte(MinimalYAML(token)), yamlOwnerRW)
	if err != nil {
		return "", fmt.Errorf("write %s: %w", path, err)
	}

	return path, nil
}
