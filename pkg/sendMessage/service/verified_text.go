package send_service

import (
	"context"
	"errors"
	"strings"
	"time"

	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	"go.mau.fi/whatsmeow/types"
)

var (
	ErrInvalidVerifiedText  = errors.New("number, expectedLid and text are required and must be valid")
	ErrVerifiedTextMismatch = errors.New("recipient does not match expected phone and LID")
	ErrVerifiedTextUnproven = errors.New("recipient verification unavailable")
)

type VerifiedTextStruct struct {
	TextStruct
	ExpectedLID string `json:"expectedLid"`
}

type verifiedTextClient interface {
	messageClient
	IsOnWhatsApp(context.Context, []string) ([]types.IsOnWhatsAppResponse, error)
}

func (s *sendService) SendVerifiedText(ctx context.Context, data *VerifiedTextStruct, instance *instance_model.Instance) (*MessageSendStruct, error) {
	lidUser, isLID := strings.CutSuffix(data.ExpectedLID, "@"+types.HiddenUserServer)
	if !isLID || !isDigits(lidUser) || !isDigits(data.Number) || data.Text == "" {
		return nil, ErrInvalidVerifiedText
	}
	expected := types.NewJID(lidUser, types.HiddenUserServer)

	// Use the already authenticated session of the instance selected by Auth.
	// In particular, do not start/reconnect a session or substitute its client.
	client := s.clientPointer.Get(instance.Id)
	if client == nil {
		return nil, ErrVerifiedTextUnproven
	}
	sender, generation, isCurrent := s.whatsmeowService.SnapshotVerifiedSendSession(ctx, instance.Id, client)
	if isCurrent == nil {
		return nil, ErrVerifiedTextUnproven
	}
	return s.sendVerifiedText(ctx, generation, data, instance, client, sender, expected, isCurrent)
}

func verifiedTextContext(request, generation context.Context) (context.Context, context.CancelFunc) {
	// Generation cancellation must reach the SDK synchronously before it can
	// select the replacement socket. Only HTTP cancellation uses a callback.
	var ctx context.Context
	var cancel context.CancelFunc
	if deadline, ok := request.Deadline(); ok {
		ctx, cancel = context.WithDeadline(generation, deadline)
	} else {
		ctx, cancel = context.WithCancel(generation)
	}
	stop := context.AfterFunc(request, cancel)
	if request.Err() != nil {
		cancel()
	}
	return ctx, func() {
		stop()
		cancel()
	}
}

func (s *sendService) sendVerifiedText(request, generation context.Context, data *VerifiedTextStruct, instance *instance_model.Instance, client verifiedTextClient, sender, expected types.JID, isCurrent func() bool) (*MessageSendStruct, error) {
	ctx, cancel := verifiedTextContext(request, generation)
	defer cancel()
	checkSession := func() error {
		if request.Err() != nil || ctx.Err() != nil || !isCurrent() {
			return ErrVerifiedTextUnproven
		}
		return nil
	}
	verifyRecipient := func() error {
		if err := checkSession(); err != nil {
			return err
		}

		lookupCtx, cancel := context.WithTimeout(ctx, 4*time.Second)
		// The SDK expects an international number with a "+" prefix. Preserve
		// every submitted digit, and require direct evidence for both identities.
		rows, err := client.IsOnWhatsApp(lookupCtx, []string{"+" + data.Number})
		expired := lookupCtx.Err() != nil
		cancel()
		if err != nil || expired || len(rows) != 1 {
			return ErrVerifiedTextUnproven
		}
		if err := checkSession(); err != nil {
			return err
		}
		return compareVerifiedRecipient(rows[0], data.Number, expected)
	}

	// Qualify the pair before typing presence. The final dispatch hook performs
	// a new lookup after any caller delay, or the only lookup when there is none.
	if data.Delay > 0 {
		if err := verifyRecipient(); err != nil {
			return nil, err
		}
	}

	msg, args := textMessage(&data.TextStruct)
	return s.sendMessageTo(ctx, instance, msg, "ExtendedTextMessage", args, client, sender, expected, checkSession, verifyRecipient)
}

func compareVerifiedRecipient(row types.IsOnWhatsAppResponse, number string, expected types.JID) error {
	if !row.IsIn || !isCanonicalUserJID(row.PhoneNumber, types.DefaultUserServer) ||
		!isCanonicalUserJID(row.JID, types.HiddenUserServer) {
		return ErrVerifiedTextUnproven
	}
	if row.Query != "" && row.Query != number && row.Query != "+"+number {
		return ErrVerifiedTextUnproven
	}
	// Some positive results omit the echoed query. An exact PN still
	// correlates the result to this lookup, but a different PN does not.
	if row.Query == "" && row.PhoneNumber.User != number {
		return ErrVerifiedTextUnproven
	}
	if row.PhoneNumber.User != number || row.JID != expected {
		return ErrVerifiedTextMismatch
	}
	return nil
}

func isCanonicalUserJID(jid types.JID, server string) bool {
	return isDigits(jid.User) && jid == types.NewJID(jid.User, server)
}

func isDigits(value string) bool {
	for _, char := range value {
		if char < '0' || char > '9' {
			return false
		}
	}
	return value != ""
}
