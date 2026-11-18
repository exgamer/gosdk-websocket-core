package ws

import (
	"context"
	"net/http"
	"regexp"

	sdkctx "github.com/exgamer/gosdk-core/pkg/context"
)

// CorrelationIdHeaderName — header with the end-to-end correlation id: read first on upgrade and sent in the
// upgrade response.
const CorrelationIdHeaderName = "X-Correlation-Id"

// incomingCorrelationHeaders — upgrade request headers with the correlation id, by priority: X-Correlation-Id,
// X-Request-Id (set by ingress-nginx), legacy Request-Id.
var incomingCorrelationHeaders = []string{CorrelationIdHeaderName, "X-Request-Id", "Request-Id"}

// correlationIDPattern — an accepted incoming id: UUID, ULID, hex trace id, base64, up to 128 characters
// (as in gosdk-http-core).
var correlationIDPattern = regexp.MustCompile(`^[A-Za-z0-9._:/+=-]{1,128}$`)

// upgradeCorrelationID — the correlation id of the upgrade request: the first valid header value, otherwise a new id.
func upgradeCorrelationID(r *http.Request) string {
	for _, name := range incomingCorrelationHeaders {
		if id := r.Header.Get(name); correlationIDPattern.MatchString(id) {
			return id
		}
	}

	return sdkctx.NewCorrelationID()
}

// connectionContext — the client context: values of the upgrade request (not its cancellation — the request ends
// right after the upgrade) and the correlation id.
func connectionContext(r *http.Request, id string) context.Context {
	return sdkctx.WithCorrelationID(context.WithoutCancel(r.Context()), id)
}
