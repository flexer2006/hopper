package domain

const (
	QueueJobs = "jobs"
	QueueDLQ  = "jobs.dlq"

	backoffShiftCap   = 6
	backoffCapSeconds = 60
	delayQueuePrefix  = "jobs.delay."
	delayQueueSuffix  = "s"
	minDelaySeconds   = 1
	delayBucketCount  = backoffShiftCap + 1

	delay1s  = 1
	delay2s  = 2
	delay4s  = 4
	delay8s  = 8
	delay16s = 16
	delay32s = 32

	queueDelay1s  = delayQueuePrefix + "1" + delayQueueSuffix
	queueDelay2s  = delayQueuePrefix + "2" + delayQueueSuffix
	queueDelay4s  = delayQueuePrefix + "4" + delayQueueSuffix
	queueDelay8s  = delayQueuePrefix + "8" + delayQueueSuffix
	queueDelay16s = delayQueuePrefix + "16" + delayQueueSuffix
	queueDelay32s = delayQueuePrefix + "32" + delayQueueSuffix
	queueDelay60s = delayQueuePrefix + "60" + delayQueueSuffix
)

func BackoffSeconds(attemptsDone int) (int, error) {
	if attemptsDone < 0 {
		return 0, ErrInvalidBackoff
	}

	return bucketAt(min(attemptsDone, delayBucketCount-1)), nil
}

func bucketAt(idx int) int {
	if idx >= backoffShiftCap {
		return backoffCapSeconds
	}

	return minDelaySeconds << idx
}

func DelayBuckets() [delayBucketCount]int {
	var out [delayBucketCount]int

	for idx := range out {
		out[idx] = bucketAt(idx)
	}

	return out
}

func DelayQueue(seconds int) (string, error) {
	switch seconds {
	case delay1s:
		return queueDelay1s, nil
	case delay2s:
		return queueDelay2s, nil
	case delay4s:
		return queueDelay4s, nil
	case delay8s:
		return queueDelay8s, nil
	case delay16s:
		return queueDelay16s, nil
	case delay32s:
		return queueDelay32s, nil
	case backoffCapSeconds:
		return queueDelay60s, nil
	default:
		return "", ErrInvalidBackoff
	}
}

func DelayQueues() [delayBucketCount]string {
	return [delayBucketCount]string{
		queueDelay1s,
		queueDelay2s,
		queueDelay4s,
		queueDelay8s,
		queueDelay16s,
		queueDelay32s,
		queueDelay60s,
	}
}
