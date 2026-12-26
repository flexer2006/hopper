package domain

import "strconv"

const keyPrefix = "hopper/"

func IdempotencyKey(jobID string, cycle, attempt int) string {
	return keyPrefix + jobID + "/" + strconv.Itoa(cycle) + "/" + strconv.Itoa(attempt)
}
