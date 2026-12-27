package exportproxy

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"net"
	"testing"
	"time"
)

func socksControl(t *testing.T, ctx context.Context, config Config) (net.Conn, <-chan error) {
	t.Helper()
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	client, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { client.Close() })
	server, err := listener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		defer server.Close()
		done <- serveSOCKS(ctx, server, config, &net.Dialer{}, net.DefaultResolver)
	}()
	client.SetDeadline(time.Now().Add(3 * time.Second))
	return client, done
}

func exchange(t *testing.T, conn net.Conn, request []byte, size int) []byte {
	t.Helper()
	if _, err := conn.Write(request); err != nil {
		t.Fatal(err)
	}
	reply := make([]byte, size)
	if _, err := io.ReadFull(conn, reply); err != nil {
		t.Fatal(err)
	}
	return reply
}

func associate(t *testing.T, control net.Conn, port int) *net.UDPAddr {
	t.Helper()
	request := binary.BigEndian.AppendUint16([]byte{5, 3, 0, 1, 0, 0, 0, 0}, uint16(port))
	reply := exchange(t, control, request, 10)
	if !bytes.Equal(reply[:8], []byte{5, 0, 0, 1, 127, 0, 0, 1}) || binary.BigEndian.Uint16(reply[8:]) == 0 {
		t.Fatalf("UDP ASSOCIATE reply = %v", reply)
	}
	return &net.UDPAddr{IP: reply[4:8], Port: int(binary.BigEndian.Uint16(reply[8:]))}
}

func udpSocket(t *testing.T, ip net.IP) *net.UDPConn {
	t.Helper()
	conn, err := net.ListenUDP("udp", &net.UDPAddr{IP: ip})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	conn.SetDeadline(time.Now().Add(3 * time.Second))
	return conn
}

func sendUDP(t *testing.T, conn *net.UDPConn, addr *net.UDPAddr, packet []byte) {
	t.Helper()
	if _, err := conn.WriteToUDP(packet, addr); err != nil {
		t.Fatal(err)
	}
}

func receiveUDP(t *testing.T, conn *net.UDPConn, want []byte) *net.UDPAddr {
	t.Helper()
	buf := make([]byte, 65535)
	n, src, err := conn.ReadFromUDP(buf)
	if err != nil || !bytes.Equal(buf[:n], want) {
		t.Fatalf("received %x, %v, want %x", buf[:n], err, want)
	}
	return src
}

func TestSOCKSUDPAssociate(t *testing.T) {
	control, done := socksControl(t, t.Context(), Config{})
	if reply := exchange(t, control, []byte{5, 1, 0}, 2); !bytes.Equal(reply, []byte{5, 0}) {
		t.Fatalf("negotiation = %v", reply)
	}
	relay := associate(t, control, 0)
	client := udpSocket(t, relay.IP)
	target := udpSocket(t, relay.IP)
	other := udpSocket(t, relay.IP)
	header := binary.BigEndian.AppendUint16([]byte{0, 0, 0, 1, 127, 0, 0, 1}, uint16(target.LocalAddr().(*net.UDPAddr).Port))

	// Malformed and fragmented packets must neither reach the target nor pin a sender.
	sendUDP(t, other, relay, []byte{0, 0, 0, 3, 9, 'a'})
	fragment := bytes.Clone(header)
	fragment[2] = 1
	sendUDP(t, other, relay, append(fragment, 'x'))
	sendUDP(t, client, relay, append(header, 'a'))
	source := receiveUDP(t, target, []byte("a"))
	sendUDP(t, target, source, []byte("reply"))
	if got := receiveUDP(t, client, append(header, "reply"...)); got.String() != relay.String() {
		t.Fatalf("reply from %v, want %v", got, relay)
	}

	// The first valid client port and the remote-facing source port stay fixed.
	sendUDP(t, other, relay, append(header, 'x'))
	sendUDP(t, client, relay, append(header, 'b'))
	if got := receiveUDP(t, target, []byte("b")); got.String() != source.String() {
		t.Fatalf("source changed from %v to %v", source, got)
	}

	control.Close()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("UDP association outlived TCP control connection")
	}
	rebound, err := net.ListenUDP("udp", relay)
	if err != nil {
		t.Fatal(err)
	}
	rebound.Close()
}

func TestSOCKSUDPAuthenticated(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	control, done := socksControl(t, ctx, Config{AuthEnabled: true, Username: "u", Password: "p"})
	if reply := exchange(t, control, []byte{5, 2, 0, 2}, 2); !bytes.Equal(reply, []byte{5, 2}) {
		t.Fatalf("negotiation = %v", reply)
	}
	if reply := exchange(t, control, []byte{1, 1, 'u', 1, 'p'}, 2); !bytes.Equal(reply, []byte{1, 0}) {
		t.Fatalf("authentication = %v", reply)
	}
	client := udpSocket(t, net.IPv4(127, 0, 0, 1))
	relay := associate(t, control, client.LocalAddr().(*net.UDPAddr).Port)
	target := udpSocket(t, relay.IP)
	port := uint16(target.LocalAddr().(*net.UDPAddr).Port)
	domain := binary.BigEndian.AppendUint16(append([]byte{0, 0, 0, 3, 9}, "127.0.0.1"...), port)
	sendUDP(t, udpSocket(t, relay.IP), relay, append(domain, 'x'))
	sendUDP(t, client, relay, append(domain, 'a'))
	source := receiveUDP(t, target, []byte("a"))
	sendUDP(t, target, source, []byte("b"))
	header := binary.BigEndian.AppendUint16([]byte{0, 0, 0, 1, 127, 0, 0, 1}, port)
	receiveUDP(t, client, append(header, 'b'))

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("UDP association outlived listener")
	}
}

func TestSOCKSUDPIPv6Target(t *testing.T) {
	target, err := net.ListenUDP("udp6", &net.UDPAddr{IP: net.IPv6loopback})
	if err != nil {
		t.Skipf("no IPv6 loopback: %v", err)
	}
	defer target.Close()
	target.SetDeadline(time.Now().Add(3 * time.Second))
	control, _ := socksControl(t, t.Context(), Config{})
	exchange(t, control, []byte{5, 1, 0}, 2)
	relay := associate(t, control, 0)
	client := udpSocket(t, relay.IP)
	header := binary.BigEndian.AppendUint16(append([]byte{0, 0, 0, 4}, net.IPv6loopback...), uint16(target.LocalAddr().(*net.UDPAddr).Port))
	sendUDP(t, client, relay, append(header, 'a'))
	source := receiveUDP(t, target, []byte("a"))
	sendUDP(t, target, source, []byte("b"))
	receiveUDP(t, client, append(header, 'b'))
}

func TestSOCKSConnectStillForwardsTCP(t *testing.T) {
	target, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer target.Close()
	control, _ := socksControl(t, t.Context(), Config{})
	exchange(t, control, []byte{5, 1, 0}, 2)
	request := binary.BigEndian.AppendUint16([]byte{5, 1, 0, 1, 127, 0, 0, 1}, uint16(target.Addr().(*net.TCPAddr).Port))
	if reply := exchange(t, control, append(request, 'a'), 10); reply[1] != 0 {
		t.Fatalf("CONNECT reply = %v", reply)
	}
	server, err := target.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	server.SetDeadline(time.Now().Add(3 * time.Second))
	if got := exchange(t, server, []byte("b"), 1); string(got) != "a" {
		t.Fatalf("forwarded TCP data = %q", got)
	}
	var reply [1]byte
	if _, err := io.ReadFull(control, reply[:]); err != nil || reply[0] != 'b' {
		t.Fatalf("TCP response = %q, %v", reply, err)
	}
}
