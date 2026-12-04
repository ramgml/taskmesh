package app

import (
	"crypto/rand"
	"encoding/hex"
)

func randRead(buf []byte) (int, error) { return rand.Read(buf) }

func hexEncode(buf []byte) string { return hex.EncodeToString(buf) }
