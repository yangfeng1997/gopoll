//go:build linux && amd64

package codec

import "gopoll/network/packet"

type DecodeResult struct {
	Ready    bool
	Consumed int
	Packet   packet.PacketView
}

type Codec interface {
	Decode(in []byte) (DecodeResult, error)
	Encode(cmd packet.CmdID, payload []byte) ([]byte, error)
}
