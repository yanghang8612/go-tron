package p2p

import (
	"fmt"
	"time"

	corepb "github.com/tronprotocol/go-tron/proto/core"
	p2ppb "github.com/tronprotocol/go-tron/proto/p2p"
	"google.golang.org/protobuf/proto"
)

// ── DisconnectCode (HelloMessage.code, libp2p:2.2.9) ─────────────────────────

const (
	DisconnectCodeNormal               int32 = 0
	DisconnectCodeTooManyPeers         int32 = 1
	DisconnectCodeDifferentVersion     int32 = 2
	DisconnectCodeTimeBanned             int32 = 3
	DisconnectCodeDuplicatePeer        int32 = 4
	DisconnectCodeMaxConnectionsSameIP int32 = 5
	DisconnectCodeUnknown              int32 = 256
)

// DisconnectCodeToReason maps a libp2p DisconnectCode to DisconnectReason.
func DisconnectCodeToReason(code int32) p2ppb.DisconnectReason {
	switch code {
	case DisconnectCodeNormal:
		return p2ppb.DisconnectReason_PEER_QUITING // 0 = no error / normal
	case DisconnectCodeTooManyPeers:
		return p2ppb.DisconnectReason_TOO_MANY_PEERS
	case DisconnectCodeDifferentVersion:
		return p2ppb.DisconnectReason_DIFFERENT_VERSION
	case DisconnectCodeTimeBanned:
		return p2ppb.DisconnectReason_RECENT_DISCONNECT
	case DisconnectCodeDuplicatePeer:
		return p2ppb.DisconnectReason_DUPLICATE_PEER
	case DisconnectCodeMaxConnectionsSameIP:
		return p2ppb.DisconnectReason_TOO_MANY_PEERS_WITH_SAME_IP
	default:
		return p2ppb.DisconnectReason_UNKNOWN
	}
}

// ReasonToDisconnectCode maps a DisconnectReason to a HelloMessage DisconnectCode.
func ReasonToDisconnectCode(reason p2ppb.DisconnectReason) int32 {
	switch reason {
	case p2ppb.DisconnectReason_PEER_QUITING:
		return DisconnectCodeNormal
	case p2ppb.DisconnectReason_TOO_MANY_PEERS:
		return DisconnectCodeTooManyPeers
	case p2ppb.DisconnectReason_DIFFERENT_VERSION:
		return DisconnectCodeDifferentVersion
	case p2ppb.DisconnectReason_RECENT_DISCONNECT:
		return DisconnectCodeTimeBanned
	case p2ppb.DisconnectReason_DUPLICATE_PEER:
		return DisconnectCodeDuplicatePeer
	case p2ppb.DisconnectReason_TOO_MANY_PEERS_WITH_SAME_IP:
		return DisconnectCodeMaxConnectionsSameIP
	default:
		return DisconnectCodeUnknown
	}
}

// SupportCompress matches libp2p UpgradeController.supportCompress:
// post-handshake frames use CompressMessage framing iff both peers advertise version >= 1.
func SupportCompress(ourVersion, peerVersion int32) bool {
	return ourVersion >= 1 && peerVersion >= 1
}

// ── HelloMessage (HANDSHAKE_HELLO, 0xFD) ──────────────────────────────────────

// BuildHelloMessage constructs a libp2p HANDSHAKE_HELLO payload.
// `code` is the DisconnectCode on rejection; use 0 (DisconnectCodeNormal) on accept.
func BuildHelloMessage(localEP *corepb.Endpoint, networkID int32, code int32) *p2ppb.HelloMessage {
	return BuildHelloMessageWithVersion(localEP, networkID, Libp2pProtocolVersion, code)
}

// BuildHelloMessageWithVersion constructs a libp2p HANDSHAKE_HELLO payload with an explicit protocol version.
func BuildHelloMessageWithVersion(localEP *corepb.Endpoint, networkID, version, code int32) *p2ppb.HelloMessage {
	return &p2ppb.HelloMessage{
		From:      localEP,
		NetworkId: networkID,
		Version:   version,
		Code:      code,
		Timestamp: time.Now().UnixMilli(),
	}
}

// EncodeHello marshals a HelloMessage to bytes (payload only — caller frames
// with WriteMsg(w, MsgLibp2pHello, payload)).
func EncodeHello(msg *p2ppb.HelloMessage) ([]byte, error) {
	return proto.Marshal(msg)
}

// ParseHello deserializes a HelloMessage payload.
func ParseHello(payload []byte) (*p2ppb.HelloMessage, error) {
	var msg p2ppb.HelloMessage
	if err := proto.Unmarshal(payload, &msg); err != nil {
		return nil, fmt.Errorf("parse hello: %w", err)
	}
	return &msg, nil
}

// ValidateHello checks the peer's hello message for compatibility.
// Returns DisconnectReason_PEER_QUITING (value 0) on accept — this is the zero
// value of the enum and means "no problem". Any other value indicates rejection.
//
// NOTE on timestamp: java-tron libp2p `HelloMessage.valid()` only validates
// the From endpoint, NOT the timestamp (libp2p:HelloMessage.java:58-61).
// HandshakeService rejects non-zero Hello.code and networkId mismatches, while
// version >= 0 negotiates CompressMessage framing via SupportCompress.
func ValidateHello(peer *p2ppb.HelloMessage, ourNetworkID, ourVersion int32, now time.Time) p2ppb.DisconnectReason {
	if peer == nil || peer.From == nil || len(peer.From.NodeId) != 64 {
		return p2ppb.DisconnectReason_BAD_MESSAGE
	}
	if peer.Code != DisconnectCodeNormal {
		return DisconnectCodeToReason(peer.Code)
	}
	if peer.Version < 0 {
		return p2ppb.DisconnectReason_DIFFERENT_VERSION
	}
	if peer.NetworkId != ourNetworkID {
		return p2ppb.DisconnectReason_DIFFERENT_VERSION
	}
	return p2ppb.DisconnectReason_PEER_QUITING // "0" = accept
}

// ── StatusMessage (STATUS, 0xFC) ──────────────────────────────────────────────

func BuildStatusMessage(localEP *corepb.Endpoint, networkID, maxConn, curConn int32) *p2ppb.StatusMessage {
	return BuildStatusMessageWithVersion(localEP, networkID, Libp2pProtocolVersion, maxConn, curConn)
}

func BuildStatusMessageWithVersion(localEP *corepb.Endpoint, networkID, version, maxConn, curConn int32) *p2ppb.StatusMessage {
	return &p2ppb.StatusMessage{
		From:               localEP,
		Version:            version,
		NetworkId:          networkID,
		MaxConnections:     maxConn,
		CurrentConnections: curConn,
		Timestamp:          time.Now().UnixMilli(),
	}
}

func EncodeStatus(msg *p2ppb.StatusMessage) ([]byte, error) { return proto.Marshal(msg) }

func ParseStatus(payload []byte) (*p2ppb.StatusMessage, error) {
	var msg p2ppb.StatusMessage
	if err := proto.Unmarshal(payload, &msg); err != nil {
		return nil, fmt.Errorf("parse status: %w", err)
	}
	return &msg, nil
}

// ── KeepAliveMessage (KEEP_ALIVE_PING 0xFF / _PONG 0xFE) ──────────────────────

func BuildKeepAlive() *p2ppb.KeepAliveMessage {
	return &p2ppb.KeepAliveMessage{Timestamp: time.Now().UnixMilli()}
}

func EncodeKeepAlive(msg *p2ppb.KeepAliveMessage) ([]byte, error) { return proto.Marshal(msg) }

func ParseKeepAlive(payload []byte) (*p2ppb.KeepAliveMessage, error) {
	var msg p2ppb.KeepAliveMessage
	if err := proto.Unmarshal(payload, &msg); err != nil {
		return nil, fmt.Errorf("parse keepalive: %w", err)
	}
	return &msg, nil
}

// ── DisconnectMessage (DISCONNECT, 0xFB) ──────────────────────────────────────

func BuildDisconnect(reason p2ppb.DisconnectReason) *p2ppb.P2PDisconnectMessage {
	return &p2ppb.P2PDisconnectMessage{Reason: reason}
}

func EncodeDisconnect(msg *p2ppb.P2PDisconnectMessage) ([]byte, error) {
	return proto.Marshal(msg)
}

func ParseDisconnect(payload []byte) (*p2ppb.P2PDisconnectMessage, error) {
	var msg p2ppb.P2PDisconnectMessage
	if err := proto.Unmarshal(payload, &msg); err != nil {
		return nil, fmt.Errorf("parse disconnect: %w", err)
	}
	return &msg, nil
}
