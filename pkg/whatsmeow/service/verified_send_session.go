package whatsmeow_service

import (
	"context"

	"github.com/evolution-foundation/evolution-go/pkg/qrauth"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/types"
)

// SnapshotVerifiedSendSession binds verification to the published client, its
// worker and handshake generation, and the credential that authenticated it.
func (w *whatsmeowService) SnapshotVerifiedSendSession(ctx context.Context, id string, client *whatsmeow.Client) (types.JID, func() bool) {
	value, found := w.starts.Load(id)
	if !found || client == nil {
		return types.EmptyJID, nil
	}
	run := value.(*clientRun)
	paired := run.pairedJID.Load()
	epoch := run.socketEpoch.Load()
	terminalEvents := run.socketTerminalEvents.Load()
	sameGeneration := func() bool {
		worker, _ := w.starts.Load(id)
		return worker == run && run.socket.Load() == client && w.clientPointer.Get(id) == client &&
			run.pairedJID.Load() == paired && run.socketEpoch.Load() == epoch && run.socketTerminalEvents.Load() == terminalEvents &&
			run.ctx.Err() == nil && !run.qrEnding.Load() && !run.remoteLogout.Load() && ctx.Err() == nil
	}
	connected := func() bool {
		if !sameGeneration() {
			return false
		}
		live, observed := run.probeSocket(ctx, client)
		return observed && live && client.IsLoggedIn() && sameGeneration()
	}
	if !connected() {
		return types.EmptyJID, nil
	}

	device := client.Store
	sender, fingerprint := device.GetJID(), qrauth.Fingerprint(device)
	if sender.IsEmpty() || fingerprint == "" || !client.IsLoggedIn() || !sameGeneration() {
		return types.EmptyJID, nil
	}
	current := func() bool {
		return connected() && client.Store == device && device.GetJID() == sender &&
			qrauth.Fingerprint(device) == fingerprint && client.IsLoggedIn() && sameGeneration()
	}
	return sender, current
}
