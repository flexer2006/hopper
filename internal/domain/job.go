package domain

import "fmt"

type Status string

type JobType string

type Job struct {
	ID             string
	Target         string
	Type           JobType
	Status         Status
	Attempts       []Attempt
	Cycle          int
	AttemptsDone   int
	DeliveryStarts int
	MaxAttempts    int
	ReplayCount    int
}

type Route struct {
	Queue        string
	Status       Status
	DelaySeconds int
}

type NewParams struct {
	ID, Target  string
	Type        JobType
	MaxAttempts int
}

const (
	StatusQueued    Status = "queued"
	StatusRunning   Status = "running"
	StatusSucceeded Status = "succeeded"
	StatusDead      Status = "dead"

	TypeHTTPPost JobType = "http_post"

	DefaultMaxAttempts  = 5
	MinMaxAttempts      = 1
	MaxMaxAttempts      = 20
	ReplayCap           = 20
	DeliveryStartsSlack = 3
)

func NewJob(params NewParams) (*Job, error) {
	if params.ID == "" {
		return nil, ErrInvalidJobID
	}

	jobType := params.Type
	if jobType == "" {
		jobType = TypeHTTPPost
	}

	if jobType != TypeHTTPPost {
		return nil, ErrInvalidType
	}

	maxAttempts := params.MaxAttempts
	if maxAttempts == 0 {
		maxAttempts = DefaultMaxAttempts
	}

	if maxAttempts < MinMaxAttempts || maxAttempts > MaxMaxAttempts {
		return nil, ErrInvalidMaxAttempts
	}

	err := ValidateTarget(params.Target)
	if err != nil {
		return nil, err
	}

	return new(Job{
		Attempts:       nil,
		ID:             params.ID,
		Target:         params.Target,
		Type:           jobType,
		Status:         StatusQueued,
		Cycle:          0,
		AttemptsDone:   0,
		DeliveryStarts: 0,
		MaxAttempts:    maxAttempts,
		ReplayCount:    0,
	}), nil
}

func (j *Job) NextAttempt() int { return j.AttemptsDone + 1 }

func (j *Job) CheckHTTP() error {
	switch j.Status {
	case StatusRunning:
		if j.HasSuccess(j.Cycle, j.NextAttempt()) {
			return ErrSkipHTTP
		}

		return nil
	case StatusQueued, StatusSucceeded, StatusDead:
		return fmt.Errorf("%w: status %s", ErrHTTPForbidden, j.Status)
	default:
		return fmt.Errorf("%w: status %s", ErrIllegalTransition, j.Status)
	}
}

func (j *Job) HasSuccess(cycle, attempt int) bool {
	for i := range j.Attempts {
		att := j.Attempts[i]
		if att.Cycle == cycle && att.Number == attempt && att.Outcome == OutcomeSuccess {
			return true
		}
	}

	return false
}
