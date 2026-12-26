package domain

import "fmt"

func (j *Job) RecordSuccess(att *Attempt) error {
	if j.Status != StatusRunning {
		return fmt.Errorf("%w: success from %s", ErrIllegalTransition, j.Status)
	}

	if att == nil {
		return ErrInvalidAttempt
	}

	outcome, _, err := ClassifyHTTP(att.StatusCode)
	if err != nil {
		return err
	}

	if outcome != OutcomeSuccess {
		return ErrInvalidAttempt
	}

	att.Outcome = OutcomeSuccess
	att.FailureClass = ""
	att.Error = ""

	prepared, err := j.prepare(att)
	if err != nil {
		return err
	}

	j.Attempts = append(j.Attempts, prepared)
	j.AttemptsDone++
	j.Status = StatusSucceeded

	return nil
}

func (j *Job) RecordFailure(att *Attempt) (Route, error) {
	if j.Status != StatusRunning {
		return Route{}, fmt.Errorf("%w: failure from %s", ErrIllegalTransition, j.Status)
	}

	if att == nil {
		return Route{}, ErrInvalidAttempt
	}

	if att.Outcome != OutcomeFailure && att.Outcome != "" {
		return Route{}, ErrInvalidAttempt
	}

	err := setFailureClass(att)
	if err != nil {
		return Route{}, err
	}

	att.Outcome = OutcomeFailure
	att.Error = TruncateRunes(att.Error, MaxErrorRunes)

	prepared, err := j.prepare(att)
	if err != nil {
		return Route{}, err
	}

	done := j.AttemptsDone

	route, err := nextRoute(prepared.FailureClass, done, done+1, j.MaxAttempts)
	if err != nil {
		return Route{}, err
	}

	j.Attempts = append(j.Attempts, prepared)
	j.AttemptsDone++
	j.Status = route.Status

	return route, nil
}

func setFailureClass(att *Attempt) error {
	if att.StatusCode == 0 {
		return nil
	}

	outcome, class, err := ClassifyHTTP(att.StatusCode)
	if err != nil {
		return err
	}

	if outcome != OutcomeFailure {
		return ErrInvalidAttempt
	}

	att.FailureClass = class

	return nil
}

func (j *Job) prepare(att *Attempt) (Attempt, error) {
	att.Cycle = j.Cycle
	att.Number = j.NextAttempt()

	err := att.check()
	if err != nil {
		return Attempt{}, err
	}

	return *att, nil
}

func nextRoute(class FailureClass, done, next, maxAttempts int) (Route, error) {
	switch class {
	case ClassTerminalHTTP, ClassNonRetryableLocal:
		return Route{Queue: QueueDLQ, Status: StatusDead, DelaySeconds: 0}, nil
	case ClassRetryable:
		if next >= maxAttempts {
			return Route{Queue: QueueDLQ, Status: StatusDead, DelaySeconds: 0}, nil
		}

		seconds, err := BackoffSeconds(done)
		if err != nil {
			return Route{}, err
		}

		queue, _ := DelayQueue(seconds)

		return Route{Queue: queue, Status: StatusQueued, DelaySeconds: seconds}, nil
	default:
		return Route{}, ErrInvalidAttempt
	}
}
