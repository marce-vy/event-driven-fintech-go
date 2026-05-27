package errtax

import (
	"errors"
	"fmt"
	"testing"
)

func TestRetryableNil(t *testing.T) {
	if Retryable(nil) != nil {
		t.Fatalf("expected nil")
	}
}

func TestPoisonNil(t *testing.T) {
	if Poison(nil) != nil {
		t.Fatalf("expected nil")
	}
}

func TestRetryableClassification(t *testing.T) {
	base := errors.New("transient")
	err := Retryable(base)

	if !IsRetryable(err) {
		t.Fatalf("expected retryable")
	}
	if IsPoison(err) {
		t.Fatalf("expected not poison")
	}
	if !errors.Is(err, base) {
		t.Fatalf("expected wrapped base error")
	}
	if Classify(err) != KindRetryable {
		t.Fatalf("expected KindRetryable")
	}
}

func TestPoisonClassification(t *testing.T) {
	base := errors.New("invalid payload")
	err := Poison(base)

	if !IsPoison(err) {
		t.Fatalf("expected poison")
	}
	if IsRetryable(err) {
		t.Fatalf("expected not retryable")
	}
	if !errors.Is(err, base) {
		t.Fatalf("expected wrapped base error")
	}
	if Classify(err) != KindPoison {
		t.Fatalf("expected KindPoison")
	}
}

func TestClassifyUnknown(t *testing.T) {
	if Classify(nil) != KindUnknown {
		t.Fatalf("expected KindUnknown for nil")
	}
	if Classify(errors.New("plain")) != KindUnknown {
		t.Fatalf("expected KindUnknown for plain error")
	}
}

func TestPoisonTakesPrecedence(t *testing.T) {
	base := errors.New("base")
	err := Poison(fmt.Errorf("wrap: %w", Retryable(base)))

	if Classify(err) != KindPoison {
		t.Fatalf("expected poison precedence")
	}
}
