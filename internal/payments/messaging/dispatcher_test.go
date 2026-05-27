package messaging

import (
	"context"
	"errors"
	"testing"

	"github.com/marce-vy/event-driven-fintech-go/internal/messaging/errtax"
)

func TestDispatcher_InvalidEnvelope_IsPoison(t *testing.T) {
	d := NewDispatcher()

	err := d.Dispatch(context.Background(), []byte(`{`))
	if !errtax.IsPoison(err) {
		t.Fatalf("expected poison error, got %v", err)
	}
}

func TestDispatcher_MissingType_IsPoison(t *testing.T) {
	d := NewDispatcher()

	err := d.Dispatch(context.Background(), []byte(`{"id":"x"}`))
	if !errtax.IsPoison(err) {
		t.Fatalf("expected poison error, got %v", err)
	}
}

func TestDispatcher_UnknownType_IsPoison(t *testing.T) {
	d := NewDispatcher()

	err := d.Dispatch(context.Background(), []byte(`{"type":"Unknown"}`))
	if !errtax.IsPoison(err) {
		t.Fatalf("expected poison error, got %v", err)
	}
}

func TestDispatcher_KnownType_PropagatesHandlerError(t *testing.T) {
	d := NewDispatcher()
	want := errors.New("boom")
	d.RegisterHandler("Known", func(context.Context, []byte) error {
		return want
	})

	err := d.Dispatch(context.Background(), []byte(`{"type":"Known"}`))
	if !errors.Is(err, want) {
		t.Fatalf("expected propagated error, got %v", err)
	}
}
