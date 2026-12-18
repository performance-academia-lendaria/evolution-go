package whatsmeow_service

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/hkdf"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"
	"unsafe"

	"github.com/coder/websocket"
	"go.mau.fi/whatsmeow"
	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/socket"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/util/keys"
	waLog "go.mau.fi/whatsmeow/util/log"
	"google.golang.org/protobuf/proto"
)

// Recipient retry receipts reach the SDK after SendMessage returned, with the
// event context instead of the verified generation. The SDK answers from its
// in-memory cache, so this pins who can obtain a verified message that way:
// only the proved LID, or a phone the credential store still maps to it.
func TestVerifiedSendRetryReceiptStaysWithProvedRecipient(t *testing.T) {
	const id = "verified-fixture-id"
	proved := types.NewJID("123456789", types.HiddenUserServer)
	other := types.NewJID("987654321", types.HiddenUserServer)
	phone := types.NewJID("12025550123", types.DefaultUserServer)
	device := func(jid types.JID) types.JID { jid.Device = 3; return jid }

	for _, tc := range []struct {
		name      string
		mappedLID types.JID
		requester types.JID
		prepare   func(*testing.T, *clientRun)
		answered  bool
	}{
		{name: "proved LID", requester: device(proved), answered: true},
		{name: "another LID", requester: device(other)},
		{name: "unmapped phone", requester: device(phone)},
		{name: "phone mapped to the proved LID", mappedLID: proved, requester: device(phone), answered: true},
		{name: "phone mapped to another LID", mappedLID: other, requester: device(phone)},
		{name: "proved LID after the worker retired", requester: device(proved), prepare: func(_ *testing.T, run *clientRun) { run.cancel() }},
		{name: "proved LID on a replacement client", requester: device(proved), prepare: func(_ *testing.T, run *clientRun) {
			run.socket.Store(whatsmeow.NewClient(run.socket.Load().Store, nil))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w, run, instance, _ := savedSessionWorker(t, "MESSAGE")
			client := run.socket.Load()
			w.clientPointer.Set(instance.Id, client)
			client.Store.LID = types.JID{User: "555000183800", Device: 2, Server: types.HiddenUserServer}
			run.beginSocketGeneration()
			authenticateResumeFixture(t, client)
			_, generation, _ := w.SnapshotVerifiedSendSession(t.Context(), instance.Id, client)
			if generation == nil {
				t.Fatal("old socket did not qualify")
			}
			if !tc.mappedLID.IsEmpty() {
				if err := client.Store.LIDs.PutLIDMapping(t.Context(), tc.mappedLID, phone); err != nil {
					t.Fatal(err)
				}
			}

			// The SDK caches the message before its first write, so a send that
			// the retired generation refuses is still available to receipts.
			client.Disconnect()
			run.beginSocketGeneration()
			frames := attachDecodedWire(t, client)
			_, err := client.SendMessage(generation, proved, &waE2E.Message{Conversation: proto.String("fixture")}, whatsmeow.SendRequestExtra{ID: id})
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("send on the retired generation: %v", err)
			}
			if client.DangerousInternals().GetRecentMessage(proved, id).IsEmpty() {
				t.Fatal("the SDK did not cache the message, so this fixture proves nothing")
			}
			if tc.prepare != nil {
				tc.prepare(t, run)
			}
			if replacement := run.socket.Load(); replacement != client {
				client, frames = replacement, attachDecodedWire(t, replacement)
			}

			sdk := client.DangerousInternals()
			node := retryReceiptNode(tc.requester, id)
			receipt, _, err := sdk.ParseReceipt(node)
			if err != nil {
				t.Fatal(err)
			}
			err = sdk.HandleRetryReceipt(run.ctx, receipt, node)
			if (err == nil) != tc.answered {
				t.Fatalf("retry receipt result %v, want answered=%t", err, tc.answered)
			}
			// Writes are ordered, so the sentinel shows that nothing preceded it.
			if err := sdk.SendNode(t.Context(), waBinary.Node{Tag: "sentinel"}); err != nil {
				t.Fatal(err)
			}
			if tc.answered {
				got := nextFrame(t, frames)
				if got.Tag != "message" || got.Attrs["to"] != tc.requester || got.Attrs["id"] != id {
					t.Fatalf("retry was written as <%s to=%v id=%v>", got.Tag, got.Attrs["to"], got.Attrs["id"])
				}
				if _, fanout := got.Attrs["participant"]; fanout || len(got.GetChildrenByTag("participants")) != 0 {
					t.Fatal("retry reached more than the requesting device")
				}
			}
			if got := nextFrame(t, frames); got.Tag != "sentinel" {
				t.Fatalf("unexpected <%s to=%v> before the sentinel", got.Tag, got.Attrs["to"])
			}
		})
	}
}

func retryReceiptNode(from types.JID, id string) *waBinary.Node {
	identity, oneTime := keys.NewKeyPair(), keys.NewPreKey(7)
	signed := identity.CreateSignedPreKey(9)
	key := func(tag string, k *keys.PreKey) waBinary.Node {
		var raw [4]byte
		binary.BigEndian.PutUint32(raw[:], k.KeyID)
		content := []waBinary.Node{{Tag: "id", Content: raw[1:]}, {Tag: "value", Content: k.Pub[:]}}
		if k.Signature != nil {
			content = append(content, waBinary.Node{Tag: "signature", Content: k.Signature[:]})
		}
		return waBinary.Node{Tag: tag, Content: content}
	}
	return &waBinary.Node{
		Tag:   "receipt",
		Attrs: waBinary.Attrs{"from": from, "id": id, "type": "retry", "t": "1797600000"},
		Content: []waBinary.Node{
			{Tag: "retry", Attrs: waBinary.Attrs{"id": id, "count": "1", "t": "1797600000", "v": "1"}},
			{Tag: "registration", Content: []byte{0, 0, 0, 1}},
			{Tag: "keys", Content: []waBinary.Node{
				{Tag: "identity", Content: identity.Pub[:]}, key("key", oneTime), key("skey", signed),
			}},
		},
	}
}

func nextFrame(t *testing.T, frames <-chan *waBinary.Node) *waBinary.Node {
	t.Helper()
	select {
	case node := <-frames:
		return node
	case <-time.After(2 * time.Second):
		t.Fatal("the SDK did not write the expected frame")
		return nil
	}
}

// attachDecodedWire attaches a loopback Noise socket whose keys derive only
// from the public start pattern, so the test can read the nodes it carries.
func attachDecodedWire(t *testing.T, client *whatsmeow.Client) <-chan *waBinary.Node {
	t.Helper()
	salt := []byte(socket.NoiseStartPattern)
	if len(salt) != sha256.Size {
		sum := sha256.Sum256(salt)
		salt = sum[:]
	}
	secret, err := hkdf.Key(sha256.New, nil, salt, "", 64)
	if err != nil {
		t.Fatal(err)
	}
	block, err := aes.NewCipher(secret[:32])
	if err != nil {
		t.Fatal(err)
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		t.Fatal(err)
	}

	frames := make(chan *waBinary.Node, 8)
	var header []byte
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.CloseNow()
		for counter := uint32(0); ; counter++ {
			_, raw, err := conn.Read(r.Context())
			if err != nil {
				return
			}
			if counter == 0 {
				raw = bytes.TrimPrefix(raw, header)
			}
			iv := make([]byte, 12)
			binary.BigEndian.PutUint32(iv[8:], counter)
			plain, err := aead.Open(nil, iv, raw[socket.FrameLengthSize:], nil)
			if err != nil {
				t.Errorf("loopback could not read frame %d: %v", counter, err)
				return
			}
			data, err := waBinary.Unpack(plain)
			if err != nil {
				t.Errorf("loopback could not unpack frame %d: %v", counter, err)
				return
			}
			node, err := waBinary.Unmarshal(data)
			if err != nil {
				t.Errorf("loopback could not decode frame %d: %v", counter, err)
				return
			}
			frames <- node
		}
	}))
	t.Cleanup(server.Close)
	frame := socket.NewFrameSocket(waLog.Noop, server.Client())
	frame.URL = "ws" + strings.TrimPrefix(server.URL, "http")
	frame.HTTPHeaders.Del("Origin")
	header = bytes.Clone(frame.Header)
	if err := frame.Connect(t.Context()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { frame.Close(0) })
	noise := socket.NewNoiseHandshake()
	noise.Start(socket.NoiseStartPattern, frame.Header)
	sock, err := noise.Finish(frame, func(context.Context, []byte) {}, func(context.Context, *socket.NoiseSocket, bool) {})
	if err != nil {
		t.Fatal(err)
	}
	// Use the same test-only attachment as attachResumeFixtureSocket.
	slot := reflect.ValueOf(client).Elem().FieldByName("socket")
	*(**socket.NoiseSocket)(unsafe.Pointer(slot.UnsafeAddr())) = sock
	t.Cleanup(client.Disconnect)
	return frames
}
