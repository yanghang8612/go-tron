package discover

import (
	"errors"
	"fmt"
	"net"
	"net/netip"
	"strings"
	"sync/atomic"
	"time"

	discoverpb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/proto"
)

// MaxDiscoveryPacketSize is the exclusive upper bound on UDP discovery packets
// including the 1-byte message type (matching libp2p 2.3.0 Constant.MAX_DISCOVERY_PACKET_SIZE).
const MaxDiscoveryPacketSize = 2048

var (
	udpInBytes    atomic.Int64
	udpOutBytes   atomic.Int64
	udpInPackets  atomic.Int64
	udpOutPackets atomic.Int64
)

// UDPTrafficSnapshot returns the cumulative UDP discovery traffic counters
// (bytes and packets in both directions), matching libp2p TrafficStats.udp.
func UDPTrafficSnapshot() (inBytes, outBytes, inPackets, outPackets int64) {
	return udpInBytes.Load(), udpOutBytes.Load(), udpInPackets.Load(), udpOutPackets.Load()
}

// Message type codes — match libp2p MessageType.java.
const (
	MsgPing       byte = 0x01
	MsgPong       byte = 0x02
	MsgFindNode   byte = 0x03
	MsgNeighbours byte = 0x04
)

// EncodeMessage serializes a discovery message as [type(1)][proto payload].
// No signature — sender identity comes from proto fields (e.g. PingMessage.From.NodeId).
func EncodeMessage(msgType byte, msg proto.Message) ([]byte, error) {
	payload, err := proto.Marshal(msg)
	if err != nil {
		return nil, err
	}
	buf := make([]byte, 1+len(payload))
	buf[0] = msgType
	copy(buf[1:], payload)
	return buf, nil
}

// DecodeMessage parses [type(1)][proto payload]. Returns (msgType, payload).
// Enforces libp2p / java-tron's exclusive < MaxDiscoveryPacketSize (2048) limit.
func DecodeMessage(data []byte) (byte, []byte, error) {
	if len(data) < 2 {
		return 0, nil, errors.New("discover: message too short")
	}
	if len(data) >= MaxDiscoveryPacketSize {
		return 0, nil, fmt.Errorf("discover: message too large: %d bytes (max <%d)", len(data), MaxDiscoveryPacketSize)
	}
	return data[0], data[1:], nil
}

// Conn is a UDP connection for discovery.
type Conn struct {
	conn *net.UDPConn
}

// NewConn opens a UDP discovery socket bound to listenAddr.
func NewConn(listenAddr string) (*Conn, error) {
	return NewConnWithIPv6(listenAddr, true)
}

// NewConnWithIPv6 opens a UDP discovery socket bound to listenAddr. When
// enableIPv6 is false and listenAddr is not an explicit IPv6 literal, it binds
// "udp4" so dual-stack hosts do not accept IPv6 discovery packets (Zellic 3.16).
func NewConnWithIPv6(listenAddr string, enableIPv6 bool) (*Conn, error) {
	network := "udp"
	if !enableIPv6 && !isIPv6HostPort(listenAddr) {
		network = "udp4"
	}
	addr, err := net.ResolveUDPAddr(network, listenAddr)
	if err != nil {
		return nil, err
	}
	conn, err := net.ListenUDP(network, addr)
	if err != nil {
		return nil, err
	}
	return &Conn{conn: conn}, nil
}

func isIPv6HostPort(addr string) bool {
	host, _, err := net.SplitHostPort(strings.TrimSpace(addr))
	if err != nil || host == "" {
		return false
	}
	parsed, err := netip.ParseAddr(strings.TrimSuffix(strings.TrimPrefix(host, "["), "]"))
	if err != nil {
		return false
	}
	return parsed.Is6() && !parsed.Is4In6()
}

// SendPing sends a PingMessage to target.
func (c *Conn) SendPing(target *net.UDPAddr, localEP, remoteEP *discoverpb.Endpoint, networkID int32) error {
	msg := &discoverpb.PingMessage{
		From:      localEP,
		To:        remoteEP,
		Version:   networkID, // libp2p repurposes Version as networkId
		Timestamp: time.Now().UnixMilli(),
	}
	return c.send(target, MsgPing, msg)
}

// SendPong replies to a ping. `echo` is the sender's networkId (from their ping).
func (c *Conn) SendPong(target *net.UDPAddr, localEP *discoverpb.Endpoint, echo int32) error {
	msg := &discoverpb.PongMessage{
		From:      localEP,
		Echo:      echo,
		Timestamp: time.Now().UnixMilli(),
	}
	return c.send(target, MsgPong, msg)
}

// SendFindNode asks target for neighbours of targetID.
func (c *Conn) SendFindNode(target *net.UDPAddr, localEP *discoverpb.Endpoint, targetID []byte) error {
	msg := &discoverpb.FindNeighbours{
		From:      localEP,
		TargetId:  targetID,
		Timestamp: time.Now().UnixMilli(),
	}
	return c.send(target, MsgFindNode, msg)
}

// SendNeighbours replies with a list of neighbour endpoints.
func (c *Conn) SendNeighbours(target *net.UDPAddr, localEP *discoverpb.Endpoint, neighbours []*discoverpb.Endpoint) error {
	return c.SendNeighboursWithTimestamp(target, localEP, neighbours, 0)
}

// SendNeighboursWithTimestamp replies with a list of neighbour endpoints,
// echoing the caller's FindNeighbours timestamp when > 0. Trims trailing
// neighbours so the encoded UDP frame stays strictly below MaxDiscoveryPacketSize
// (matching libp2p 2.3.0 NodeHandler.sendNeighbours).
func (c *Conn) SendNeighboursWithTimestamp(target *net.UDPAddr, localEP *discoverpb.Endpoint, neighbours []*discoverpb.Endpoint, timestamp int64) error {
	if timestamp <= 0 {
		timestamp = time.Now().UnixMilli()
	}
	for size := len(neighbours); size >= 0; size-- {
		msg := &discoverpb.Neighbours{
			From:       localEP,
			Neighbours: neighbours[:size],
			Timestamp:  timestamp,
		}
		if 1+proto.Size(msg) < MaxDiscoveryPacketSize {
			return c.send(target, MsgNeighbours, msg)
		}
	}
	return nil
}

func (c *Conn) send(target *net.UDPAddr, msgType byte, msg proto.Message) error {
	data, err := EncodeMessage(msgType, msg)
	if err != nil {
		return err
	}
	_, err = c.conn.WriteToUDP(data, target)
	if err == nil {
		udpOutPackets.Add(1)
		udpOutBytes.Add(int64(len(data)))
	}
	return err
}

// ReadFrom reads the next UDP packet (blocks until data arrives or close).
func (c *Conn) ReadFrom(buf []byte) (int, *net.UDPAddr, error) {
	n, addr, err := c.conn.ReadFromUDP(buf)
	if err == nil && n > 0 {
		udpInPackets.Add(1)
		udpInBytes.Add(int64(n))
	}
	return n, addr, err
}

// Close shuts down the socket.
func (c *Conn) Close() error {
	return c.conn.Close()
}

// LocalAddr returns the bound UDP socket address.
func (c *Conn) LocalAddr() net.Addr {
	return c.conn.LocalAddr()
}
