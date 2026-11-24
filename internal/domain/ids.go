package domain

import "time"

const (
	JobIDHexLen = 24
	HashHexLen  = 64
	LeaseMargin = 5 * time.Second
)

func ValidJobID(id string) bool { return ValidHex(id, JobIDHexLen) }

func ValidHex(value string, n int) bool {
	if n < 0 || len(value) != n {
		return false
	}

	for i := range n {
		ch := value[i]
		if (ch < '0' || ch > '9') && (ch < 'a' || ch > 'f') {
			return false
		}
	}

	return true
}

func CheckLeaseBudget(lease, httpTimeout, outcomeTimeout, confirmTimeout time.Duration) error {
	need := httpTimeout + outcomeTimeout + confirmTimeout + LeaseMargin
	if lease < need {
		return ErrLeaseBudget
	}

	return nil
}
