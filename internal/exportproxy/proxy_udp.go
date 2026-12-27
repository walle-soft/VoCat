package exportproxy

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"strconv"
	"sync"
	"time"
)

const (
	maxUDPTargets  = 64
	udpIdleTimeout = 2 * time.Minute
)

// Each authenticated TCP connection owns a distinct client-facing UDP socket.
// Only the outbound sockets use the modem's route mark and interface binding.
func serveUDPAssociate(ctx context.Context, client net.Conn, port int, dialer *net.Dialer, resolver *net.Resolver) error {
	local, localOK := client.LocalAddr().(*net.TCPAddr)
	peer, peerOK := client.RemoteAddr().(*net.TCPAddr)
	if !localOK || !peerOK {
		_ = writeSocksReply(client, 1)
		return errors.New("UDP ASSOCIATE requires a TCP control connection")
	}
	relay, err := net.ListenUDP("udp", &net.UDPAddr{IP: local.IP, Zone: local.Zone})
	if err != nil {
		_ = writeSocksReply(client, 1)
		return err
	}
	defer relay.Close()
	reply := appendUDPEndpoint([]byte{5, 0, 0}, relay.LocalAddr().(*net.UDPAddr))
	if _, err := client.Write(reply); err != nil {
		return err
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(ctx, func() {
		_ = relay.Close()
		_ = client.Close()
	})
	defer stop()
	go func() {
		_, _ = io.Copy(io.Discard, client)
		cancel()
	}()

	return forwardUDP(ctx, relay, &net.UDPAddr{IP: peer.IP, Zone: peer.Zone, Port: port}, dialer, resolver)
}

func forwardUDP(ctx context.Context, relay *net.UDPConn, client *net.UDPAddr, dialer *net.Dialer, resolver *net.Resolver) error {
	// Connected sockets only accept responses from the requested endpoints.
	// Reuse them so successive datagrams keep the same source port.
	var mu sync.Mutex
	targets := make(map[string]net.Conn)
	defer func() {
		mu.Lock()
		defer mu.Unlock()
		for _, target := range targets {
			_ = target.Close()
		}
	}()

	buf := make([]byte, 65535)
	for {
		n, source, err := relay.ReadFromUDP(buf)
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return nil
			}
			return err
		}
		if !source.IP.Equal(client.IP) || source.Zone != client.Zone || (client.Port != 0 && source.Port != client.Port) {
			continue
		}
		host, dstPort, payload := parseUDPDatagram(buf[:n])
		if host == "" {
			continue
		}
		// When the client supplied port zero, pin the first valid sender.
		client.Port = source.Port
		service := strconv.Itoa(dstPort)
		key := net.JoinHostPort(host, service)
		mu.Lock()
		target := targets[key]
		full := len(targets) >= maxUDPTargets
		mu.Unlock()
		if target == nil {
			if full {
				continue
			}
			dialCtx, done := context.WithTimeout(ctx, proxyTimeout)
			target, err = dialHost(dialCtx, "udp", host, service, dialer, resolver)
			done()
			if err != nil {
				continue
			}
			mu.Lock()
			targets[key] = target
			mu.Unlock()
			go func() {
				relayUDPResponses(relay, source, target)
				_ = target.Close()
				mu.Lock()
				delete(targets, key)
				mu.Unlock()
			}()
		}
		_ = target.SetReadDeadline(time.Now().Add(udpIdleTimeout))
		if _, err := target.Write(payload); err != nil {
			_ = target.Close()
		}
	}
}

func parseUDPDatagram(packet []byte) (host string, port int, payload []byte) {
	// RSV and FRAG must be zero. Fragment reassembly is unsupported.
	if len(packet) < 4 || packet[0] != 0 || packet[1] != 0 || packet[2] != 0 {
		return "", 0, nil
	}
	reader := bytes.NewReader(packet[4:])
	host, port, err := readSocksAddress(reader, packet[3])
	if err != nil || host == "" || port == 0 {
		return "", 0, nil
	}
	return host, port, packet[len(packet)-reader.Len():]
}

func relayUDPResponses(relay *net.UDPConn, client *net.UDPAddr, target net.Conn) {
	buf := make([]byte, 65535)
	header := appendUDPEndpoint(buf[:3], target.RemoteAddr().(*net.UDPAddr))
	for {
		_ = target.SetReadDeadline(time.Now().Add(udpIdleTimeout))
		n, err := target.Read(buf[len(header):])
		if err != nil {
			return
		}
		_, _ = relay.WriteToUDP(buf[:len(header)+n], client)
	}
}

func appendUDPEndpoint(packet []byte, addr *net.UDPAddr) []byte {
	if ip := addr.IP.To4(); ip != nil {
		packet = append(packet, 1)
		packet = append(packet, ip...)
	} else {
		packet = append(packet, 4)
		packet = append(packet, addr.IP.To16()...)
	}
	return binary.BigEndian.AppendUint16(packet, uint16(addr.Port))
}
