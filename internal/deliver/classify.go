package deliver

import (
	"errors"
	"fmt"
	"net"

	"github.com/flexer2006/hopper/internal/domain"
)

func ClassifyLocal(err error) domain.FailureClass {
	if err == nil {
		return ""
	}

	class, classErr := domain.ClassifyLocal(localKind(err))
	if classErr != nil {
		return domain.ClassRetryable
	}

	return class
}

func localKind(err error) domain.LocalKind {
	switch {
	case errors.Is(err, ErrBlocked):
		return domain.LocalSSRF
	case errors.Is(err, ErrEmptyDNS):
		return domain.LocalNXDOMAIN
	case errors.Is(err, ErrInvalidHTTP),
		errors.Is(err, domain.ErrInvalidTarget),
		errors.Is(err, domain.ErrHTTPForbidden):
		return domain.LocalInvalidURL
	case errors.Is(err, ErrMalformedPayload):
		return domain.LocalMalformedBody
	}

	if dns, ok := errors.AsType[*net.DNSError](err); ok {
		switch {
		case dns.IsNotFound:
			return domain.LocalNXDOMAIN
		case dns.IsTimeout:
			return domain.LocalDNSTimeout
		default:
			return domain.LocalSERVFAIL
		}
	}

	return domain.LocalTransport
}

func ClassifyPost(res HTTPResult, postErr error) (domain.Outcome, domain.FailureClass, string) {
	if postErr != nil {
		return domain.OutcomeFailure, ClassifyLocal(postErr), postErr.Error()
	}

	outcome, class, statusErr := domain.ClassifyHTTP(res.StatusCode)
	if statusErr == nil {
		if outcome == domain.OutcomeSuccess {
			return outcome, "", httpDetail(res)
		}

		return outcome, class, httpDetail(res)
	}

	if res.BodyErr != nil {
		return domain.OutcomeFailure, ClassifyLocal(res.BodyErr), res.BodyErr.Error()
	}

	return domain.OutcomeFailure, domain.ClassRetryable, fmt.Sprintf("http %d", res.StatusCode)
}

func httpDetail(res HTTPResult) string {
	if res.BodyErr != nil {
		return fmt.Sprintf("http %d: %s", res.StatusCode, res.BodyErr.Error())
	}

	if res.Truncated {
		return fmt.Sprintf("http %d: %s", res.StatusCode, ErrBodyLimit.Error())
	}

	return fmt.Sprintf("http %d", res.StatusCode)
}
