package kafkax

import "errors"

// PermanentError marks a record that cannot succeed when retried, such as an
// invalid payload or an authorization failure.
type PermanentError struct {
	err error
}

func (e *PermanentError) Error() string {
	if e == nil || e.err == nil {
		return "permanent kafka record error"
	}
	return e.err.Error()
}

func (e *PermanentError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.err
}

// Permanent classifies err as non-retryable. A nil error remains nil.
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	var target *PermanentError
	if errors.As(err, &target) {
		return err
	}
	return &PermanentError{err: err}
}

// IsPermanent reports whether err has been classified as non-retryable.
func IsPermanent(err error) bool {
	var target *PermanentError
	return errors.As(err, &target)
}
