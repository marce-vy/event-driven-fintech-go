package message

import "context"

type headersKey struct{}

// WithHeaders returns a new context carrying the current headers merged with the given headers.
// New values override existing keys.
func WithHeaders(ctx context.Context, headers map[string]string) context.Context {
	if len(headers) == 0 {
		return ctx
	}
	existing := headersFromContext(ctx)
	copied := make(map[string]string, len(existing)+len(headers))
	for k, v := range existing {
		copied[k] = v
	}
	for k, v := range headers {
		copied[k] = v
	}
	return context.WithValue(ctx, headersKey{}, copied)
}

// HeadersFromContext returns a copy of the headers stored in context.
func HeadersFromContext(ctx context.Context) map[string]string {
	headers := headersFromContext(ctx)
	if headers == nil {
		return nil
	}
	copied := make(map[string]string, len(headers))
	for k, v := range headers {
		copied[k] = v
	}
	return copied
}

// Header returns a single header value from context.
func Header(ctx context.Context, key string) string {
	if key == "" {
		return ""
	}
	headers := headersFromContext(ctx)
	if headers == nil {
		return ""
	}
	return headers[key]
}

// SetHeader sets a header in the existing context header map.
// Returns false if there is no header map in context.
func SetHeader(ctx context.Context, key, value string) bool {
	if key == "" {
		return false
	}
	headers := headersFromContext(ctx)
	if headers == nil {
		return false
	}
	headers[key] = value
	return true
}

func headersFromContext(ctx context.Context) map[string]string {
	raw := ctx.Value(headersKey{})
	if raw == nil {
		return nil
	}
	headers, ok := raw.(map[string]string)
	if !ok {
		return nil
	}
	return headers
}
