package ws

// DisconnectReason describes why a client connection ended. Passed to Config.OnDisconnect.
//
// Code and Text come from the close frame sent by the client, from Client.Close,
// or are set by the package: 1006 when the connection is lost, 1001 when the hub stops,
// 1013 when the client's send buffer overflows on Broadcast, 1009 when an incoming
// message exceeds the read limit.
type DisconnectReason struct {
	Code     int
	Text     string
	ByServer bool  // the server initiated the close: Client.Close, hub stop, buffer overflow, read limit
	Err      error // read error for a lost connection or exceeded read limit; nil otherwise
}
