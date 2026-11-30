package ims

import (
	"context"
	cryptorand "crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	amrwb "github.com/VoiceBlender/goamr-wb"
)

const (
	rtpClockRate     = 8000
	rtpPacketSamples = 160
)

type sdpCodecInfo struct {
	name      string
	clockRate int
}

type rtpMedia struct {
	conn *net.UDPConn

	allowAMRWB      bool

	mu              sync.RWMutex
	remote          *net.UDPAddr
	codec           string
	payloadType     byte
	dtmfPayloadType byte
	dtmfClockRate   int
	sampleRate      int
	packetSamples   int
	fmtp            string
	remoteHasQoS    bool

	writeMu       sync.Mutex
	amrEnc        *amrwb.Encoder
	amrLastCMR    amrwb.Mode
	pending       []int16
	sequence      uint16
	timestamp     uint32
	ssrc          uint32
	lastWrite     time.Time
	keepaliveOnce sync.Once

	decMu  sync.Mutex
	amrDec *amrwb.Decoder

	downlink chan []int16
	closed   chan struct{}
	close    sync.Once
}

func newRTPMedia(local net.IP) (*rtpMedia, error) {
	address := &net.UDPAddr{IP: local, Port: 0}
	connection, err := net.ListenUDP("udp", address)
	if err != nil {
		return nil, fmt.Errorf("ims: open RTP socket: %w", err)
	}
	seed := make([]byte, 10)
	if _, err := io.ReadFull(cryptorand.Reader, seed); err != nil {
		_ = connection.Close()
		return nil, fmt.Errorf("ims: initialize RTP state: %w", err)
	}
	media := &rtpMedia{
		conn:          connection,
		allowAMRWB:    amrwbEnabled(),
		sampleRate:    rtpClockRate,
		packetSamples: rtpPacketSamples,
		dtmfClockRate: rtpClockRate,
		amrLastCMR:    amrwb.NoModeRequest,
		sequence:      binary.BigEndian.Uint16(seed[:2]),
		timestamp:     binary.BigEndian.Uint32(seed[2:6]),
		ssrc:          binary.BigEndian.Uint32(seed[6:]),
		downlink:      make(chan []int16, 64),
		closed:        make(chan struct{}),
	}
	go media.receive()
	return media, nil
}

func (media *rtpMedia) Codec() string {
	media.mu.RLock()
	defer media.mu.RUnlock()
	return media.codec
}

func (media *rtpMedia) SampleRate() int {
	media.mu.RLock()
	defer media.mu.RUnlock()
	if media.sampleRate > 0 {
		return media.sampleRate
	}
	return rtpClockRate
}

func (media *rtpMedia) frameSamples() int {
	media.mu.RLock()
	defer media.mu.RUnlock()
	if media.packetSamples > 0 {
		return media.packetSamples
	}
	return rtpPacketSamples
}

func (media *rtpMedia) ready() bool {
	media.mu.RLock()
	defer media.mu.RUnlock()
	return media.remote != nil && media.codec != ""
}

func (media *rtpMedia) remoteIP() net.IP {
	media.mu.RLock()
	defer media.mu.RUnlock()
	if media.remote == nil || media.remote.IP == nil {
		return nil
	}
	return append(net.IP(nil), media.remote.IP...)
}

// ensureKeepalive sends an immediate silent RTP frame to latch symmetric RTP
// on the carrier media gateway and sends periodic comfort silence whenever no
// browser uplink audio has been written for >450ms (e.g. muted / listen-only).
func (media *rtpMedia) ensureKeepalive() {
	media.keepaliveOnce.Do(func() {
		_ = media.WritePCM(make([]int16, media.frameSamples()))
		go func() {
			ticker := time.NewTicker(500 * time.Millisecond)
			defer ticker.Stop()
			for {
				select {
				case <-media.closed:
					return
				case <-ticker.C:
					media.writeMu.Lock()
					idle := time.Since(media.lastWrite) >= 450*time.Millisecond
					media.writeMu.Unlock()
					if idle {
						_ = media.WritePCM(make([]int16, media.frameSamples()))
					}
				}
			}
		}()
	})
}

func amrwbEnabled() bool {
	switch strings.ToLower(strings.TrimSpace(os.Getenv("VOCAT_VOWIFI_AMRWB"))) {
	case "1", "true", "yes", "on":
		return true
	default:
		return false
	}
}

func (media *rtpMedia) offerSDP(local net.IP) []byte {
	if !media.allowAMRWB {
		return media.buildSDP(local, "8 0 100", []string{
			"a=rtpmap:8 PCMA/8000",
			"a=rtpmap:0 PCMU/8000",
			"a=rtpmap:100 telephone-event/8000",
			"a=fmtp:100 0-15",
		})
	}
	return media.buildSDP(local, "104 105 8 0 101 100", []string{
		"a=rtpmap:104 AMR-WB/16000",
		"a=fmtp:104 octet-aligned=1;mode-change-capability=2;max-red=220",
		"a=rtpmap:105 AMR-WB/16000",
		"a=fmtp:105 octet-aligned=0;mode-change-capability=2;max-red=220",
		"a=rtpmap:8 PCMA/8000",
		"a=rtpmap:0 PCMU/8000",
		"a=rtpmap:101 telephone-event/16000",
		"a=fmtp:101 0-15",
		"a=rtpmap:100 telephone-event/8000",
		"a=fmtp:100 0-15",
	})
}

func (media *rtpMedia) answerSDP(local net.IP) []byte {
	media.mu.RLock()
	codec, payload, dtmfPT := media.codec, media.payloadType, media.dtmfPayloadType
	rate, dtmfRate, fmtp, hasQoS := media.sampleRate, media.dtmfClockRate, media.fmtp, media.remoteHasQoS
	media.mu.RUnlock()
	if codec == "" {
		return media.offerSDP(local)
	}
	if rate <= 0 {
		rate = 8000
		if codec == "AMR-WB" {
			rate = 16000
		}
	}
	if dtmfRate <= 0 {
		dtmfRate = 8000
	}
	formats := strconv.Itoa(int(payload))
	attrs := []string{
		fmt.Sprintf("a=rtpmap:%d %s/%d", payload, codec, rate),
	}
	if fmtp != "" {
		attrs = append(attrs, fmt.Sprintf("a=fmtp:%d %s", payload, fmtp))
	}
	if dtmfPT > 0 {
		formats += " " + strconv.Itoa(int(dtmfPT))
		attrs = append(attrs,
			fmt.Sprintf("a=rtpmap:%d telephone-event/%d", dtmfPT, dtmfRate),
			fmt.Sprintf("a=fmtp:%d 0-15", dtmfPT),
		)
	}
	if hasQoS {
		attrs = append(attrs,
			"a=curr:qos local sendrecv",
			"a=curr:qos remote sendrecv",
			"a=des:qos mandatory local sendrecv",
			"a=des:qos optional remote sendrecv",
		)
	}
	return media.buildSDP(local, formats, attrs)
}

func (media *rtpMedia) buildSDP(local net.IP, formats string, attributes []string) []byte {
	if local == nil || local.IsUnspecified() {
		if udp, ok := media.conn.LocalAddr().(*net.UDPAddr); ok {
			local = udp.IP
		}
	}
	if local == nil || local.IsUnspecified() {
		local = net.IPv4zero
	}
	family := "IP4"
	if local.To4() == nil {
		family = "IP6"
	}
	port := media.conn.LocalAddr().(*net.UDPAddr).Port
	sessionID := time.Now().UnixNano()
	lines := []string{
		"v=0",
		fmt.Sprintf("o=- %d %d IN %s %s", sessionID, sessionID, family, local.String()),
		"s=VoCat",
		fmt.Sprintf("c=IN %s %s", family, local.String()),
		"t=0 0",
		fmt.Sprintf("m=audio %d RTP/AVP %s", port, formats),
	}
	if attributes == nil {
		lines = append(lines,
			"a=rtpmap:104 AMR-WB/16000",
			"a=fmtp:104 octet-aligned=1;mode-change-capability=2;max-red=220",
			"a=rtpmap:105 AMR-WB/16000",
			"a=fmtp:105 octet-aligned=0;mode-change-capability=2;max-red=220",
			"a=rtpmap:8 PCMA/8000",
			"a=rtpmap:0 PCMU/8000",
			"a=rtpmap:101 telephone-event/16000",
			"a=fmtp:101 0-15",
			"a=rtpmap:100 telephone-event/8000",
			"a=fmtp:100 0-15",
		)
	} else {
		lines = append(lines, attributes...)
	}
	lines = append(lines, "a=ptime:20", "a=sendrecv", "")
	return []byte(strings.Join(lines, "\r\n"))
}

func parseAMRWBFmtp(raw string) (amrwb.EncoderConfig, amrwb.DecoderConfig) {
	encCfg := amrwb.EncoderConfig{
		Mode: amrwb.Mode2385,
	}
	decCfg := amrwb.DecoderConfig{}
	for _, part := range strings.Split(raw, ";") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		key, val, ok := strings.Cut(part, "=")
		if !ok {
			continue
		}
		key = strings.ToLower(strings.TrimSpace(key))
		val = strings.TrimSpace(val)
		switch key {
		case "octet-aligned":
			if val == "1" {
				encCfg.OctetAligned = true
				decCfg.OctetAligned = true
			}
		case "crc":
			if val == "1" {
				encCfg.CRC = true
				encCfg.OctetAligned = true
				decCfg.CRC = true
				decCfg.OctetAligned = true
			}
		case "robust-sorting":
			if val == "1" {
				encCfg.RobustSorting = true
				encCfg.OctetAligned = true
				decCfg.RobustSorting = true
				decCfg.OctetAligned = true
			}
		case "mode-change-period":
			if n, err := strconv.Atoi(val); err == nil && n == 2 {
				encCfg.ModeChangePeriod = 2
			}
		case "mode-change-neighbor":
			if val == "1" {
				encCfg.ModeChangeNeighbor = true
			}
		case "mode-set":
			var modes []amrwb.Mode
			highest := amrwb.Mode(-1)
			for _, tok := range strings.Split(val, ",") {
				n, err := strconv.Atoi(strings.TrimSpace(tok))
				if err != nil {
					continue
				}
				m := amrwb.Mode(n)
				if m.Valid() {
					modes = append(modes, m)
					if m > highest {
						highest = m
					}
				}
			}
			if len(modes) > 0 {
				encCfg.ModeSet = modes
				encCfg.Mode = highest
			}
		}
	}
	return encCfg, decCfg
}

func (media *rtpMedia) configureRemote(body []byte) error {
	address, port, formats, mappings, fmtps, err := parseAudioSDP(body)
	if err != nil {
		return err
	}
	var amrwbPT byte
	var amrwbFound bool
	var g711Codec string
	var g711PT byte
	var fallbackCodec string
	var fallbackPayload byte
	var dtmf8kPT, dtmf16kPT byte

	for _, value := range formats {
		parsed, parseErr := strconv.Atoi(value)
		if parseErr != nil || parsed < 0 || parsed > 127 {
			continue
		}
		info := mappings[parsed]
		name := strings.ToUpper(info.name)
		clock := info.clockRate
		if name == "" {
			switch parsed {
			case 0:
				name, clock = "PCMU", 8000
			case 8:
				name, clock = "PCMA", 8000
			case 100:
				name, clock = "TELEPHONE-EVENT", 8000
			default:
				name = fmt.Sprintf("PAYLOAD-%d", parsed)
			}
		}
		if name == "TELEPHONE-EVENT" {
			if clock == 16000 {
				if dtmf16kPT == 0 {
					dtmf16kPT = byte(parsed)
				}
			} else if dtmf8kPT == 0 {
				dtmf8kPT = byte(parsed)
			}
			continue
		}
		if name == "AMR-WB" {
			if !amrwbFound {
				amrwbFound = true
				amrwbPT = byte(parsed)
			}
			continue
		}
		if name == "PCMA" || name == "PCMU" {
			if g711Codec == "" {
				g711Codec, g711PT = name, byte(parsed)
			}
			continue
		}
		if fallbackCodec == "" {
			fallbackCodec, fallbackPayload = name, byte(parsed)
		}
	}

	var codec string
	var payload byte
	var fmtp string
	sampleRate := rtpClockRate
	packetSamples := rtpPacketSamples
	var dtmfPT byte
	dtmfClockRate := rtpClockRate

	selectAMRWB := func() {
		codec = "AMR-WB"
		payload = amrwbPT
		fmtp = strings.TrimSpace(fmtps[int(amrwbPT)])
		sampleRate = amrwb.SampleRate
		packetSamples = amrwb.FrameSamples
		if dtmf16kPT > 0 {
			dtmfPT = dtmf16kPT
			dtmfClockRate = 16000
		} else if dtmf8kPT > 0 {
			dtmfPT = dtmf8kPT
			dtmfClockRate = 8000
		}
	}
	selectG711 := func() {
		codec = g711Codec
		payload = g711PT
		if dtmf8kPT > 0 {
			dtmfPT = dtmf8kPT
			dtmfClockRate = 8000
		} else if dtmf16kPT > 0 {
			dtmfPT = dtmf16kPT
			dtmfClockRate = 16000
		}
	}

	switch {
	case media.allowAMRWB && amrwbFound:
		selectAMRWB()
	case g711Codec != "":
		selectG711()
	case amrwbFound:
		selectAMRWB()
	case fallbackCodec != "":
		codec = fallbackCodec
		payload = fallbackPayload
		if dtmf8kPT > 0 {
			dtmfPT = dtmf8kPT
			dtmfClockRate = 8000
		}
	case len(formats) > 0:
		if parsed, parseErr := strconv.Atoi(formats[0]); parseErr == nil && parsed >= 0 && parsed <= 127 {
			codec, payload = fmt.Sprintf("PAYLOAD-%d", parsed), byte(parsed)
		}
	}
	if codec == "" {
		return errors.New("ims: remote SDP has no usable audio format")
	}

	media.mu.RLock()
	sameAMRWB := codec == "AMR-WB" && media.codec == "AMR-WB" && media.payloadType == payload && media.fmtp == fmtp
	media.mu.RUnlock()

	if codec == "AMR-WB" && !sameAMRWB {
		encCfg, decCfg := parseAMRWBFmtp(fmtp)
		enc, encErr := amrwb.NewEncoder(encCfg)
		if encErr != nil {
			return fmt.Errorf("ims: init AMR-WB encoder: %w", encErr)
		}
		dec := amrwb.NewDecoder(decCfg)
		media.writeMu.Lock()
		media.amrEnc = enc
		media.amrLastCMR = amrwb.NoModeRequest
		media.pending = nil
		media.writeMu.Unlock()

		media.decMu.Lock()
		media.amrDec = dec
		media.decMu.Unlock()
	} else if codec != "AMR-WB" {
		media.writeMu.Lock()
		media.amrEnc = nil
		media.amrLastCMR = amrwb.NoModeRequest
		media.writeMu.Unlock()

		media.decMu.Lock()
		media.amrDec = nil
		media.decMu.Unlock()
	}

	media.mu.Lock()
	media.remote = &net.UDPAddr{IP: address, Port: port}
	media.codec = codec
	media.payloadType = payload
	media.dtmfPayloadType = dtmfPT
	media.dtmfClockRate = dtmfClockRate
	media.sampleRate = sampleRate
	media.packetSamples = packetSamples
	media.fmtp = fmtp
	media.remoteHasQoS = strings.Contains(strings.ToLower(string(body)), "a=des:qos")
	media.mu.Unlock()
	return nil
}

func parseAudioSDP(body []byte) (net.IP, int, []string, map[int]sdpCodecInfo, map[int]string, error) {
	var sessionIP, mediaIP net.IP
	var port int
	var formats []string
	mappings := make(map[int]sdpCodecInfo)
	fmtps := make(map[int]string)
	inAudio := false
	for _, raw := range strings.Split(strings.ReplaceAll(string(body), "\r\n", "\n"), "\n") {
		line := strings.TrimSpace(raw)
		lower := strings.ToLower(line)
		switch {
		case strings.HasPrefix(line, "m="):
			fields := strings.Fields(strings.TrimPrefix(line, "m="))
			inAudio = len(fields) >= 4 && strings.EqualFold(fields[0], "audio") && strings.HasPrefix(strings.ToUpper(fields[2]), "RTP/AVP")
			if inAudio {
				port, _ = strconv.Atoi(strings.Split(fields[1], "/")[0])
				formats = append([]string(nil), fields[3:]...)
			}
		case strings.HasPrefix(line, "c="):
			fields := strings.Fields(strings.TrimPrefix(line, "c="))
			if len(fields) >= 3 {
				ip := net.ParseIP(strings.Split(fields[2], "/")[0])
				if inAudio {
					mediaIP = ip
				} else {
					sessionIP = ip
				}
			}
		case inAudio && strings.HasPrefix(lower, "a=rtpmap:"):
			rest := strings.TrimSpace(line[len("a=rtpmap:"):])
			fields := strings.Fields(rest)
			if len(fields) >= 2 {
				pt, parseErr := strconv.Atoi(fields[0])
				if parseErr == nil {
					parts := strings.Split(fields[1], "/")
					clock := 0
					if len(parts) >= 2 {
						clock, _ = strconv.Atoi(parts[1])
					}
					mappings[pt] = sdpCodecInfo{name: parts[0], clockRate: clock}
				}
			}
		case inAudio && strings.HasPrefix(lower, "a=fmtp:"):
			rest := strings.TrimSpace(line[len("a=fmtp:"):])
			ptStr, params, ok := strings.Cut(rest, " ")
			if ok {
				if pt, parseErr := strconv.Atoi(strings.TrimSpace(ptStr)); parseErr == nil {
					fmtps[pt] = strings.TrimSpace(params)
				}
			}
		}
	}
	if mediaIP == nil {
		mediaIP = sessionIP
	}
	if mediaIP == nil || port < 1 || port > 65535 || len(formats) == 0 {
		return nil, 0, nil, nil, nil, errors.New("ims: remote SDP has no usable audio endpoint")
	}
	return mediaIP, port, formats, mappings, fmtps, nil
}

func (media *rtpMedia) ReadPCM(ctx context.Context) ([]int16, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-media.closed:
		return nil, io.EOF
	case samples := <-media.downlink:
		return samples, nil
	}
}

func (media *rtpMedia) WritePCM(samples []int16) error {
	media.mu.RLock()
	var remote *net.UDPAddr
	if media.remote != nil {
		copyAddr := *media.remote
		remote = &copyAddr
	}
	codec, payload := media.codec, media.payloadType
	frameSamples := media.packetSamples
	media.mu.RUnlock()
	if remote == nil || codec == "" {
		return errors.New("ims: RTP media is not negotiated")
	}
	if frameSamples <= 0 {
		frameSamples = rtpPacketSamples
	}
	media.writeMu.Lock()
	defer media.writeMu.Unlock()
	media.pending = append(media.pending, samples...)
	for len(media.pending) >= frameSamples {
		frame := media.pending[:frameSamples]
		if codec == "AMR-WB" && media.amrEnc != nil {
			encoded, err := media.amrEnc.Encode(frame)
			if err != nil {
				return fmt.Errorf("ims: encode AMR-WB: %w", err)
			}
			if len(encoded) > 0 {
				packet := make([]byte, 12+len(encoded))
				packet[0] = 0x80
				packet[1] = payload & 0x7f
				if media.amrEnc.Talkspurt() {
					packet[1] |= 0x80
				}
				binary.BigEndian.PutUint16(packet[2:4], media.sequence)
				binary.BigEndian.PutUint32(packet[4:8], media.timestamp)
				binary.BigEndian.PutUint32(packet[8:12], media.ssrc)
				copy(packet[12:], encoded)
				if _, err := media.conn.WriteToUDP(packet, remote); err != nil {
					return fmt.Errorf("ims: send RTP: %w", err)
				}
				media.sequence++
			}
		} else {
			packet := make([]byte, 12+frameSamples)
			packet[0], packet[1] = 0x80, payload&0x7f
			binary.BigEndian.PutUint16(packet[2:4], media.sequence)
			binary.BigEndian.PutUint32(packet[4:8], media.timestamp)
			binary.BigEndian.PutUint32(packet[8:12], media.ssrc)
			for index, sample := range frame {
				if codec == "PCMA" {
					packet[12+index] = linearToALaw(sample)
				} else {
					packet[12+index] = linearToMuLaw(sample)
				}
			}
			if _, err := media.conn.WriteToUDP(packet, remote); err != nil {
				return fmt.Errorf("ims: send RTP: %w", err)
			}
			media.sequence++
		}
		media.pending = media.pending[frameSamples:]
		media.timestamp += uint32(frameSamples)
		media.lastWrite = time.Now()
	}
	return nil
}

func dtmfEventCode(digit rune) (byte, bool) {
	switch {
	case digit >= '0' && digit <= '9':
		return byte(digit - '0'), true
	case digit == '*':
		return 10, true
	case digit == '#':
		return 11, true
	case digit >= 'A' && digit <= 'D':
		return byte(12 + (digit - 'A')), true
	case digit >= 'a' && digit <= 'd':
		return byte(12 + (digit - 'a')), true
	default:
		return 0, false
	}
}

// SendDTMF transmits one RFC 4733 telephone-event digit over the active RTP stream.
func (media *rtpMedia) SendDTMF(digit rune) error {
	eventCode, ok := dtmfEventCode(digit)
	if !ok {
		return fmt.Errorf("ims: unsupported DTMF digit %q", digit)
	}
	media.mu.RLock()
	var remote *net.UDPAddr
	if media.remote != nil {
		copyAddr := *media.remote
		remote = &copyAddr
	}
	dtmfPT := media.dtmfPayloadType
	dtmfRate := media.dtmfClockRate
	media.mu.RUnlock()
	if remote == nil {
		return errors.New("ims: RTP media is not negotiated")
	}
	if dtmfPT == 0 {
		dtmfPT = 100
	}
	if dtmfRate <= 0 {
		dtmfRate = rtpClockRate
	}
	stepUnit := uint16(dtmfRate / 50) // 20 ms in clock units (160 @ 8kHz, 320 @ 16kHz)

	media.writeMu.Lock()
	defer media.writeMu.Unlock()

	eventTimestamp := media.timestamp
	steps := []struct {
		marker   bool
		end      bool
		duration uint16
	}{
		{marker: true, end: false, duration: stepUnit},
		{marker: false, end: false, duration: 2 * stepUnit},
		{marker: false, end: false, duration: 3 * stepUnit},
		{marker: false, end: true, duration: 4 * stepUnit},
		{marker: false, end: true, duration: 4 * stepUnit},
		{marker: false, end: true, duration: 4 * stepUnit},
	}
	for _, step := range steps {
		packet := make([]byte, 16)
		packet[0] = 0x80
		packet[1] = dtmfPT & 0x7f
		if step.marker {
			packet[1] |= 0x80
		}
		binary.BigEndian.PutUint16(packet[2:4], media.sequence)
		binary.BigEndian.PutUint32(packet[4:8], eventTimestamp)
		binary.BigEndian.PutUint32(packet[8:12], media.ssrc)
		packet[12] = eventCode
		packet[13] = 10 // volume -10 dBm0
		if step.end {
			packet[13] |= 0x80
		}
		binary.BigEndian.PutUint16(packet[14:16], step.duration)
		if _, err := media.conn.WriteToUDP(packet, remote); err != nil {
			return fmt.Errorf("ims: send DTMF RTP: %w", err)
		}
		media.sequence++
	}
	media.timestamp += uint32(4 * stepUnit)
	return nil
}

func (media *rtpMedia) receive() {
	packet := make([]byte, 2048)
	for {
		count, source, err := media.conn.ReadFromUDP(packet)
		if err != nil {
			return
		}
		media.mu.Lock()
		remote, codec, payload := media.remote, media.codec, media.payloadType
		if remote != nil && remote.IP.Equal(source.IP) && remote.Port != source.Port {
			remote.Port = source.Port // symmetric RTP/NAT port learning
		}
		media.mu.Unlock()
		if remote == nil || !remote.IP.Equal(source.IP) || count < 12 || packet[0]>>6 != 2 || packet[1]&0x7f != payload {
			continue
		}
		header := 12 + int(packet[0]&0x0f)*4
		if packet[0]&0x10 != 0 {
			if count < header+4 {
				continue
			}
			header += 4 + int(binary.BigEndian.Uint16(packet[header+2:header+4]))*4
		}
		if header >= count {
			continue
		}
		var samples []int16
		if codec == "AMR-WB" {
			media.decMu.Lock()
			var decErr error
			cmr := amrwb.NoModeRequest
			if media.amrDec != nil {
				samples, decErr = media.amrDec.Decode(packet[header:count])
				if decErr == nil {
					cmr = media.amrDec.ModeRequest()
				}
			}
			media.decMu.Unlock()
			if decErr != nil || len(samples) == 0 {
				continue
			}
			if cmr != amrwb.NoModeRequest {
				media.writeMu.Lock()
				if media.amrEnc != nil && cmr != media.amrLastCMR {
					media.amrEnc.SetMode(cmr)
					media.amrLastCMR = cmr
				}
				media.writeMu.Unlock()
			}
		} else {
			samples = make([]int16, count-header)
			for index, encoded := range packet[header:count] {
				if codec == "PCMA" {
					samples[index] = aLawToLinear(encoded)
				} else {
					samples[index] = muLawToLinear(encoded)
				}
			}
		}
		select {
		case media.downlink <- samples:
		default:
			// Keep real-time behavior by dropping the oldest queued packet.
			select {
			case <-media.downlink:
			default:
			}
			select {
			case media.downlink <- samples:
			default:
			}
		}
	}
}

func (media *rtpMedia) Close() error {
	media.close.Do(func() {
		close(media.closed)
		_ = media.conn.Close()
	})
	return nil
}

func linearToMuLaw(sample int16) byte {
	value := int(sample)
	sign := byte(0)
	if value < 0 {
		sign, value = 0x80, -value
		if value > 32767 {
			value = 32767
		}
	}
	value += 132
	if value > 32635 {
		value = 32635
	}
	exponent := 7
	for mask := 0x4000; exponent > 0 && value&mask == 0; mask >>= 1 {
		exponent--
	}
	mantissa := (value >> (exponent + 3)) & 0x0f
	return ^(sign | byte(exponent<<4) | byte(mantissa))
}

func muLawToLinear(value byte) int16 {
	value = ^value
	magnitude := ((int(value)&0x0f)<<3 + 132) << ((value & 0x70) >> 4)
	magnitude -= 132
	if value&0x80 != 0 {
		return int16(-magnitude)
	}
	return int16(magnitude)
}

func linearToALaw(sample int16) byte {
	value := int(sample)
	mask := byte(0xd5)
	if value < 0 {
		mask, value = 0x55, -value-1
	}
	if value > 32767 {
		value = 32767
	}
	var encoded byte
	if value < 256 {
		encoded = byte(value >> 4)
	} else {
		exponent := 1
		for threshold := 512; exponent < 7 && value >= threshold; threshold <<= 1 {
			exponent++
		}
		encoded = byte(exponent<<4) | byte((value>>(exponent+3))&0x0f)
	}
	return encoded ^ mask
}

func aLawToLinear(value byte) int16 {
	value ^= 0x55
	magnitude := int(value&0x0f)<<4 + 8
	exponent := int((value & 0x70) >> 4)
	if exponent != 0 {
		magnitude = (magnitude + 0x100) << (exponent - 1)
	}
	if value&0x80 == 0 {
		return int16(-magnitude)
	}
	return int16(magnitude)
}
