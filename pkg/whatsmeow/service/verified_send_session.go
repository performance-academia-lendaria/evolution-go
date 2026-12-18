package whatsmeow_service

import (
	"context"

	"github.com/evolution-foundation/evolution-go/pkg/qrauth"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/types"
)

type verifiedSendGeneration struct {
	ctx    context.Context
	cancel context.CancelFunc
}

// The SDK serializes handshakes for this client. GetClientPayload runs with
// its socket lock held, before it publishes the new NoiseSocket. Both the
// initial send and retryFrame check the send context in NoiseSocket.SendFrame.
func (run *clientRun) beginSocketGeneration() {
	if previous := run.verifiedSendGeneration.Load(); previous != nil {
		previous.cancel()
	}
	ctx, cancel := context.WithCancel(run.ctx)
	run.socketEpoch.Add(1)
	run.verifiedSendGeneration.Store(&verifiedSendGeneration{ctx: ctx, cancel: cancel})
}

// SnapshotVerifiedSendSession binds verification to the published client, its
// worker and handshake generation, and the credential that authenticated it.
func (w *whatsmeowService) SnapshotVerifiedSendSession(ctx context.Context, id string, client *whatsmeow.Client) (types.JID, context.Context, func() bool) {
	value, found := w.starts.Load(id)
	if !found || client == nil {
		return types.EmptyJID, nil, nil
	}
	run := value.(*clientRun)
	generation := run.verifiedSendGeneration.Load()
	if generation == nil {
		return types.EmptyJID, nil, nil
	}
	paired := run.pairedJID.Load()
	terminalEvents := run.socketTerminalEvents.Load()
	sameGeneration := func() bool {
		worker, _ := w.starts.Load(id)
		return worker == run && run.socket.Load() == client && w.clientPointer.Get(id) == client &&
			run.pairedJID.Load() == paired && run.verifiedSendGeneration.Load() == generation && run.socketTerminalEvents.Load() == terminalEvents &&
			generation.ctx.Err() == nil && !run.qrEnding.Load() && !run.remoteLogout.Load() && ctx.Err() == nil
	}
	connected := func() bool {
		if !sameGeneration() {
			return false
		}
		live, observed := run.probeSocket(ctx, client)
		return observed && live && client.IsLoggedIn() && sameGeneration()
	}
	if !connected() {
		return types.EmptyJID, nil, nil
	}

	device := client.Store
	sender, fingerprint := device.GetJID(), qrauth.Fingerprint(device)
	if sender.IsEmpty() || fingerprint == "" || !client.IsLoggedIn() || !sameGeneration() {
		return types.EmptyJID, nil, nil
	}
	current := func() bool {
		return connected() && client.Store == device && device.GetJID() == sender &&
			qrauth.Fingerprint(device) == fingerprint && client.IsLoggedIn() && sameGeneration()
	}
	return sender, generation.ctx, current
}
