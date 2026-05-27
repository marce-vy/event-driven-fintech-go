package errtax

import "errors"

// Kind is the taxonomy classification for handler errors.
type Kind uint8

const (
	KindUnknown Kind = iota
	KindRetryable
	KindPoison
)

type retryableError struct {
	err error
}

func (e *retryableError) Error() string {
	return e.err.Error()
}

func (e *retryableError) Unwrap() error {
	return e.err
}

type poisonError struct {
	err error
}

func (e *poisonError) Error() string {
	return e.err.Error()
}

func (e *poisonError) Unwrap() error {
	return e.err
}

// Retryable marks an error as retryable for consumers.
func Retryable(err error) error {
	if err == nil {
		return nil
	}
	return &retryableError{err: err}
}

// Poison marks an error as poison (non-retryable) for consumers.
func Poison(err error) error {
	if err == nil {
		return nil
	}
	return &poisonError{err: err}
}

// IsRetryable reports whether err has retryable classification.
func IsRetryable(err error) bool {
	var target *retryableError
	return errors.As(err, &target)
}

// IsPoison reports whether err has poison classification.
func IsPoison(err error) bool {
	var target *poisonError
	return errors.As(err, &target)
}

// Classify resolves the taxonomy kind for err.
func Classify(err error) Kind {
	if err == nil {
		return KindUnknown
	}
	if IsPoison(err) {
		return KindPoison
	}
	if IsRetryable(err) {
		return KindRetryable
	}
	return KindUnknown
}
