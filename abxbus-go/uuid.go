package abxbus

import "github.com/google/uuid"

func newUUIDv7String() string {
	return uuid.Must(uuid.NewV7()).String()
}

func handlerIDNamespace() uuid.UUID {
	// UUIDv5(DNS, "abxbus-handler"), the same protocol constant as Rust.
	return uuid.UUID{0x98, 0xdc, 0x1a, 0xae, 0x79, 0x8a, 0x59, 0x7c, 0x8b, 0x2e, 0x2c, 0x05, 0x11, 0xf4, 0xa8, 0x1a}
}

func ComputeHandlerID(eventbusID string, handlerName string, handlerFilePath *string, handlerRegisteredAt string, eventPattern string) string {
	filePath := "unknown"
	if handlerFilePath != nil {
		filePath = *handlerFilePath
	}
	seed := eventbusID + "|" + handlerName + "|" + filePath + "|" + handlerRegisteredAt + "|" + eventPattern
	return uuid.NewSHA1(handlerIDNamespace(), []byte(seed)).String()
}
