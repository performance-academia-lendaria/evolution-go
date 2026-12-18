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
	if client == nil || !client.IsConnected() || !client.IsLoggedIn() || client.Store == nil {
		return nil, ErrVerifiedTextUnproven
	}
	sender := client.Store.GetJID()
	if sender.IsEmpty() {
		return nil, ErrVerifiedTextUnproven
	}
	isCurrent := func() bool {
		return s.clientPointer.Get(instance.Id) == client && client.IsConnected() && client.IsLoggedIn() && client.Store.GetJID() == sender
	}
	return s.sendVerifiedText(ctx, data, instance, client, sender, expected, isCurrent)
}

func (s *sendService) sendVerifiedText(ctx context.Context, data *VerifiedTextStruct, instance *instance_model.Instance, client verifiedTextClient, sender, expected types.JID, isCurrent func() bool) (*MessageSendStruct, error) {
	checkSession := func() error {
		if ctx.Err() != nil || !isCurrent() {
			return ErrVerifiedTextUnproven
		}
		return nil
	}
	if err := checkSession(); err != nil {
		return nil, err
	}

	lookupCtx, cancel := context.WithTimeout(ctx, 4*time.Second)
	// The SDK expects an international number with a "+" prefix. Preserve
	// every submitted digit, and require direct evidence for both identities.
	rows, err := client.IsOnWhatsApp(lookupCtx, []string{"+" + data.Number})
	expired := lookupCtx.Err() != nil
	cancel()
	if err != nil || expired || len(rows) != 1 {
		return nil, ErrVerifiedTextUnproven
	}
	if err := checkSession(); err != nil {
		return nil, err
	}
	if err := compareVerifiedRecipient(rows[0], data.Number, expected); err != nil {
		return nil, err
	}

	msg, args := textMessage(&data.TextStruct)
	return s.sendMessageTo(ctx, instance, msg, "ExtendedTextMessage", args, client, sender, expected, checkSession)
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
