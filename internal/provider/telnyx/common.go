package telnyx

import (
	"context"
	"net/http"
	"net/url"
	"time"

	"github.com/coder/websocket"

	"github.com/rasonyang/cascade-realtime-gateway/internal/provider"
)

// Name is the registry name of both providers.
const Name = "telnyx"

const defaultConnectTimeout = 10 * time.Second

// dial opens an authenticated Telnyx WebSocket with query merged into
// rawURL, bounded by timeout.
func dial(ctx context.Context, rawURL, apiKey string, query map[string]string, timeout time.Duration) (*websocket.Conn, error) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return nil, &provider.Error{Provider: Name, Kind: provider.ErrFatal, Err: err}
	}
	q := u.Query()
	for k, v := range query {
		q.Set(k, v)
	}
	u.RawQuery = q.Encode()

	dialCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	conn, resp, err := websocket.Dial(dialCtx, u.String(), &websocket.DialOptions{
		HTTPHeader: http.Header{"Authorization": []string{"Bearer " + apiKey}},
	})
	if err != nil {
		if resp != nil {
			return nil, provider.ErrorFromStatus(Name, resp.StatusCode, err.Error())
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, &provider.Error{Provider: Name, Kind: provider.ErrTransient, Err: err}
	}
	return conn, nil
}

func firstNonEmpty(a, b string) string {
	if a != "" {
		return a
	}
	return b
}
