package ws

import "errors"

var (
	// ErrClosed is returned by Client.TrySend when the client is closed or its hub has stopped.
	ErrClosed = errors.New("ws: client closed")
	// ErrBufferFull is returned by Client.TrySend when the client's send buffer is full.
	ErrBufferFull = errors.New("ws: send buffer full")
)
