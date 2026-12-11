package dnslookup

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"time"

	"golang.org/x/net/dns/dnsmessage"
)

const defaultQueryTimeout = 2 * time.Second

type transportError struct {
	err error
}

func (e *transportError) Error() string { return e.err.Error() }
func (e *transportError) Unwrap() error { return e.err }

func isTransportError(err error) bool {
	var te *transportError
	return errors.As(err, &te)
}

// Exchange sends query to addr over UDP, falling back to TCP if the UDP
// response is truncated (TC=1) or fails with a network or timeout error.
func Exchange(ctx context.Context, addr netip.AddrPort, query dnsmessage.Message) (dnsmessage.Message, error) {
	return exchangeWithTimeout(ctx, addr, query, defaultQueryTimeout)
}

func exchangeWithTimeout(ctx context.Context, addr netip.AddrPort, query dnsmessage.Message, timeout time.Duration) (dnsmessage.Message, error) {
	if timeout <= 0 {
		timeout = defaultQueryTimeout
	}
	wire, err := query.Pack()
	if err != nil {
		return dnsmessage.Message{}, fmt.Errorf("packing DNS query: %w", err)
	}
	resp, udpErr := exchangeUDP(ctx, addr, wire, query.Header.ID, timeout)
	if udpErr == nil && !resp.Header.Truncated {
		return resp, nil
	}
	if ctx.Err() != nil {
		return dnsmessage.Message{}, context.Cause(ctx)
	}
	resp, tcpErr := exchangeTCP(ctx, addr, wire, query.Header.ID, timeout)
	if tcpErr != nil {
		return dnsmessage.Message{}, &transportError{err: tcpErr}
	}
	return resp, nil
}

func dialWithTimeout(ctx context.Context, network string, addr netip.AddrPort, timeout time.Duration) (net.Conn, error) {
	deadline := time.Now().Add(timeout)
	if cd, ok := ctx.Deadline(); ok && cd.Before(deadline) {
		deadline = cd
	}
	qCtx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	var dialer net.Dialer
	conn, err := dialer.DialContext(qCtx, network, addr.String())
	if err != nil {
		return nil, err
	}
	if err := conn.SetDeadline(deadline); err != nil {
		conn.Close()
		return nil, err
	}
	return conn, nil
}

func exchangeUDP(ctx context.Context, addr netip.AddrPort, wire []byte, id uint16, timeout time.Duration) (dnsmessage.Message, error) {
	conn, err := dialWithTimeout(ctx, "udp", addr, timeout)
	if err != nil {
		return dnsmessage.Message{}, err
	}
	defer conn.Close()
	if _, err := conn.Write(wire); err != nil {
		return dnsmessage.Message{}, err
	}
	buf := make([]byte, 4096)
	for {
		n, err := conn.Read(buf)
		if err != nil {
			return dnsmessage.Message{}, err
		}
		var resp dnsmessage.Message
		if err := resp.Unpack(buf[:n]); err != nil {
			continue
		}
		if !resp.Header.Response || resp.Header.ID != id {
			continue
		}
		return resp, nil
	}
}

func exchangeTCP(ctx context.Context, addr netip.AddrPort, wire []byte, id uint16, timeout time.Duration) (dnsmessage.Message, error) {
	if len(wire) > 0xffff {
		return dnsmessage.Message{}, errors.New("DNS query exceeds TCP message length")
	}
	conn, err := dialWithTimeout(ctx, "tcp", addr, timeout)
	if err != nil {
		return dnsmessage.Message{}, err
	}
	defer conn.Close()
	frame := make([]byte, 2+len(wire))
	binary.BigEndian.PutUint16(frame[:2], uint16(len(wire)))
	copy(frame[2:], wire)
	if _, err := conn.Write(frame); err != nil {
		return dnsmessage.Message{}, err
	}
	var lenBuf [2]byte
	if _, err := io.ReadFull(conn, lenBuf[:]); err != nil {
		return dnsmessage.Message{}, err
	}
	msgLen := int(binary.BigEndian.Uint16(lenBuf[:]))
	if msgLen == 0 {
		return dnsmessage.Message{}, errors.New("empty DNS TCP response")
	}
	buf := make([]byte, msgLen)
	if _, err := io.ReadFull(conn, buf); err != nil {
		return dnsmessage.Message{}, err
	}
	var resp dnsmessage.Message
	if err := resp.Unpack(buf); err != nil {
		return dnsmessage.Message{}, err
	}
	if !resp.Header.Response || resp.Header.ID != id {
		return dnsmessage.Message{}, errors.New("mismatched DNS response ID")
	}
	return resp, nil
}
