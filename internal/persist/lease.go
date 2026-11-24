package persist

import (
	"fmt"
	"time"

	"github.com/flexer2006/hopper/internal/domain"
)

func CheckLeaseBudget(lease, httpTimeout, outcomeTimeout, confirmTimeout time.Duration) error {
	err := domain.CheckLeaseBudget(lease, httpTimeout, outcomeTimeout, confirmTimeout)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrLeaseBudget, err)
	}

	return nil
}
