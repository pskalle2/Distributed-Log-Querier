package utils

import (
	"bytes"
	"encoding/gob"
	"g78-mp2/models"
	"net"
)

// GetOutboundIP finds the preferred outbound IP address of this machine.
func GetOutboundIP() string {
	conn, err := net.Dial("udp", "8.8.8.8:80")
	if err != nil {
		return "127.0.0.1"
	}
	defer conn.Close()
	return conn.LocalAddr().(*net.UDPAddr).IP.String()
}

// Encode serializes data into a byte slice using gob.
func Encode(data any) ([]byte, error) {
	var buf bytes.Buffer
	encoder := gob.NewEncoder(&buf)
	if err := encoder.Encode(data); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// Decode deserializes a byte slice into a Message struct
func Decode(data []byte) (models.Message, error) {
	var msg models.Message
	buf := bytes.NewBuffer(data)
	decoder := gob.NewDecoder(buf)
	err := decoder.Decode(&msg)
	return msg, err
}

// DecodeGossipPayload deserializes a byte slice into a GossipPayload.
func DecodeGossipPayload(data []byte) (models.GossipPayload, error) {
	var payload models.GossipPayload
	decoder := gob.NewDecoder(bytes.NewReader(data))
	if err := decoder.Decode(&payload); err != nil {
		return models.GossipPayload{}, err
	}
	return payload, nil
}

// DecodeProtocolSwitchPayload deserializes a byte slice into a ProtocolSwitchPayload.
func DecodeProtocolSwitchPayload(data []byte) (models.ProtocolSwitchPayload, error) {
	var payload models.ProtocolSwitchPayload
	decoder := gob.NewDecoder(bytes.NewReader(data))
	if err := decoder.Decode(&payload); err != nil {
		return models.ProtocolSwitchPayload{}, err
	}
	return payload, nil
}
