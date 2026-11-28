package v1

import (
	"bytes"
	"encoding/binary"
	"errors"
	"testing"
)

func TestRequestFrameRoundTripAndStrictVersioning(t *testing.T) {
	request := Request{Version: Version, RequestID: "r1", Operation: "economy-transfer", Namespace: "test",
		GuildID: "guild-1", UserID: "user-1", RecipientID: "user-2", Amount: 75, IdempotencyKey: "idem-1"}
	var frame bytes.Buffer
	if err := WriteRequest(&frame, request); err != nil {
		t.Fatal(err)
	}
	decoded, err := ReadRequest(&frame)
	if err != nil || decoded.RequestID != request.RequestID || decoded.Operation != request.Operation ||
		decoded.Namespace != request.Namespace || decoded.GuildID != request.GuildID || decoded.UserID != request.UserID ||
		decoded.RecipientID != request.RecipientID || decoded.Amount != request.Amount ||
		decoded.IdempotencyKey != request.IdempotencyKey {
		t.Fatalf("decoded=%+v err=%v", decoded, err)
	}
	request.Version++
	if err := WriteRequest(&bytes.Buffer{}, request); !errors.Is(err, ErrInvalidFrame) {
		t.Fatalf("unsupported version error=%v", err)
	}
}

func TestPurchaseItemIDIsRoundTrippedAndBounded(t *testing.T) {
	request := Request{Version: Version, RequestID: "purchase-1", Operation: "command-execute",
		Command: "buy", Namespace: "nekotori", GuildID: "guild-1", UserID: "user-1",
		ItemID: "tea-cup"}
	var frame bytes.Buffer
	if err := WriteRequest(&frame, request); err != nil {
		t.Fatal(err)
	}
	decoded, err := ReadRequest(&frame)
	if err != nil || decoded.ItemID != request.ItemID {
		t.Fatalf("decoded item=%q err=%v", decoded.ItemID, err)
	}
	request.ItemID = string(bytes.Repeat([]byte("x"), 33))
	if err := WriteRequest(&bytes.Buffer{}, request); !errors.Is(err, ErrInvalidFrame) {
		t.Fatalf("oversized item ID error=%v", err)
	}
}

func TestRequestReaderRejectsOversizedTruncatedAndUnknownFields(t *testing.T) {
	t.Run("oversized", func(t *testing.T) {
		var frame [4]byte
		binary.BigEndian.PutUint32(frame[:], MaxFrameBytes+1)
		if _, err := ReadRequest(bytes.NewReader(frame[:])); !errors.Is(err, ErrInvalidFrame) {
			t.Fatalf("oversized frame error=%v", err)
		}
	})
	t.Run("truncated", func(t *testing.T) {
		data := []byte{0, 0, 0, 4, '{', '"'}
		if _, err := ReadRequest(bytes.NewReader(data)); !errors.Is(err, ErrInvalidFrame) {
			t.Fatalf("truncated frame error=%v", err)
		}
	})
	t.Run("unknown field", func(t *testing.T) {
		payload := []byte(`{"version":1,"request_id":"r","operation":"health","unexpected":true}`)
		var frame bytes.Buffer
		var prefix [4]byte
		binary.BigEndian.PutUint32(prefix[:], uint32(len(payload)))
		frame.Write(prefix[:])
		frame.Write(payload)
		if _, err := ReadRequest(&frame); !errors.Is(err, ErrInvalidFrame) {
			t.Fatalf("unknown-field error=%v", err)
		}
	})
}
