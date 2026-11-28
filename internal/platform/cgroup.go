package platform

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime/debug"
	"strconv"
	"strings"
)

const (
	cgroupMemoryMaxPath     = "/sys/fs/cgroup/memory.max"
	envGoMemLimit           = "GOMEMLIMIT"
	cgroupMemoryUnlimited   = "max"
	defaultMemoryLimitRatio = 0.85
	queryCurrentMemoryLimit = -1
	unsetMemoryLimit        = -1
	cgroupIntBase           = 10
	cgroupIntBitSize        = 64
)

var errMemoryUnlimited = errors.New("cgroup memory limit is unlimited")

func readMemoryMax(path string) (int64, error) {
	clean := filepath.Clean(path)

	root, err := os.OpenRoot(filepath.Dir(clean))
	if err != nil {
		return unsetMemoryLimit, fmt.Errorf("read cgroup memory.max: %w", err)
	}

	defer func() {
		_ = root.Close()
	}()

	data, err := root.ReadFile(filepath.Base(clean))
	if err != nil {
		return unsetMemoryLimit, fmt.Errorf("read cgroup memory.max: %w", err)
	}

	content := strings.TrimSpace(string(data))
	if content == cgroupMemoryUnlimited {
		return unsetMemoryLimit, errMemoryUnlimited
	}

	limit, err := strconv.ParseInt(content, cgroupIntBase, cgroupIntBitSize)
	if err != nil {
		return unsetMemoryLimit, fmt.Errorf("parse cgroup memory.max %q: %w", content, err)
	}

	if limit <= 0 {
		return unsetMemoryLimit, fmt.Errorf("%w: non-positive cgroup memory limit %d", ErrConfig, limit)
	}

	return limit, nil
}

func CalibrateMemoryLimit() (int64, error) {
	return CalibrateMemoryLimitFrom(cgroupMemoryMaxPath, defaultMemoryLimitRatio)
}

func CalibrateMemoryLimitFrom(path string, ratio float64) (int64, error) {
	if os.Getenv(envGoMemLimit) != "" {
		return debug.SetMemoryLimit(queryCurrentMemoryLimit), nil
	}

	if !(ratio > 0.0 && ratio < 1.0) {
		ratio = defaultMemoryLimitRatio
	}

	limit, err := readMemoryMax(path)
	if err != nil {
		if errors.Is(err, errMemoryUnlimited) || errors.Is(err, os.ErrNotExist) {
			return debug.SetMemoryLimit(queryCurrentMemoryLimit), nil
		}

		return unsetMemoryLimit, err
	}

	targetLimit := int64(float64(limit) * ratio)
	debug.SetMemoryLimit(targetLimit)

	return targetLimit, nil
}
