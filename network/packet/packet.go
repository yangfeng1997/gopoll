//go:build linux && amd64

package packet

type CmdID uint16

type Frame struct {
	Data []byte
}

type PacketView struct {
	CmdID   CmdID
	Header  []byte
	Payload []byte
}

type Packet struct {
	CmdID   CmdID
	Payload []byte
}

func (p PacketView) Clone() Packet {
	payload := make([]byte, len(p.Payload))
	copy(payload, p.Payload)
	return Packet{CmdID: p.CmdID, Payload: payload}
}
