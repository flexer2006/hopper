package domain

import (
	"time"
	"unicode/utf8"
)

type Attempt struct {
	At                                    time.Time
	Error                                 string
	Outcome                               Outcome
	FailureClass                          FailureClass
	Cycle, Number, DurationMS, StatusCode int
}

const MaxErrorRunes = 1024

func (a *Attempt) Validate() error {
	if a == nil {
		return ErrInvalidAttempt
	}

	return a.validateForAppend()
}

func (a *Attempt) validateForAppend() error {
	if a.DurationMS < 0 {
		return ErrInvalidAttempt
	}

	switch a.Outcome {
	case OutcomeSuccess:
		if a.FailureClass != "" || a.StatusCode == 0 {
			return ErrInvalidAttempt
		}
	case OutcomeFailure:
		if a.FailureClass == "" || a.Error == "" {
			return ErrInvalidAttempt
		}
	default:
		return ErrInvalidAttempt
	}

	return nil
}

func TruncateRunes(text string, maxRunes int) string {
	if maxRunes <= 0 {
		return ""
	}

	if len(text) <= maxRunes || utf8.RuneCountInString(text) <= maxRunes {
		return text
	}

	runes := []rune(text)

	return string(runes[:maxRunes])
}
