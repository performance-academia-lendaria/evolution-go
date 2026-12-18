package send_service

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/evolution-foundation/evolution-go/pkg/config"
	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	logger_wrapper "github.com/evolution-foundation/evolution-go/pkg/logger"
	whatsmeow_service "github.com/evolution-foundation/evolution-go/pkg/whatsmeow/service"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
)

const fixturePhone = "5511987654321"

var fixtureLID = types.NewJID("123456789", types.HiddenUserServer)

type verifiedTextFixture struct {
	messageClient
	lookup   func(context.Context, []string) ([]types.IsOnWhatsAppResponse, error)
	send     func(types.JID, *waE2E.Message, whatsmeow.SendRequestExtra) (whatsmeow.SendResponse, error)
	presence func(types.JID, types.ChatPresence) error
	lookups  int
	sends    int
}

func (c *verifiedTextFixture) IsOnWhatsApp(ctx context.Context, numbers []string) ([]types.IsOnWhatsAppResponse, error) {
	c.lookups++
	return c.lookup(ctx, numbers)
}

func (c *verifiedTextFixture) GenerateMessageID() types.MessageID { return "generated-fixture-id" }

func (c *verifiedTextFixture) SendMessage(_ context.Context, jid types.JID, msg *waE2E.Message, args ...whatsmeow.SendRequestExtra) (whatsmeow.SendResponse, error) {
	c.sends++
	return c.send(jid, msg, args[0])
}

func (c *verifiedTextFixture) SendChatPresence(_ context.Context, jid types.JID, state types.ChatPresence, _ types.ChatPresenceMedia) error {
	return c.presence(jid, state)
}

type verifiedTextWebhook struct {
	whatsmeow_service.WhatsmeowService
	called chan string
}

func (w verifiedTextWebhook) CallWebhook(_ *instance_model.Instance, queue string, _ []byte) {
	w.called <- queue
}

func newVerifiedService(t *testing.T) (*sendService, *instance_model.Instance, chan string) {
	t.Helper()
	cfg := &config.Config{LogDirectory: t.TempDir(), CheckUserExists: false}
	webhooks := make(chan string, 1)
	return &sendService{
		config:           cfg,
		loggerWrapper:    logger_wrapper.NewLoggerManager(cfg),
		whatsmeowService: verifiedTextWebhook{called: webhooks},
	}, &instance_model.Instance{Id: "synthetic-instance"}, webhooks
}

func exactRecipientProof() types.IsOnWhatsAppResponse {
	return types.IsOnWhatsAppResponse{
		Query: "+" + fixturePhone, IsIn: true, JID: fixtureLID,
		PhoneNumber: types.NewJID(fixturePhone, types.DefaultUserServer),
	}
}

func TestVerifiedTextDispatchesOnlyToExactLID(t *testing.T) {
	s, instance, webhooks := newVerifiedService(t)
	row := exactRecipientProof()
	var states []types.ChatPresence
	client := &verifiedTextFixture{
		lookup: func(ctx context.Context, numbers []string) ([]types.IsOnWhatsAppResponse, error) {
			if !reflect.DeepEqual(numbers, []string{"+" + fixturePhone}) {
				t.Fatalf("lookup used wrong number: %q", numbers)
			}
			if _, hasDeadline := ctx.Deadline(); !hasDeadline {
				t.Fatal("lookup has no deadline")
			}
			return []types.IsOnWhatsAppResponse{row}, nil
		},
		presence: func(jid types.JID, state types.ChatPresence) error {
			if jid != fixtureLID {
				t.Fatalf("presence target %s, want %s", jid, fixtureLID)
			}
			states = append(states, state)
			return nil
		},
		send: func(jid types.JID, msg *waE2E.Message, args whatsmeow.SendRequestExtra) (whatsmeow.SendResponse, error) {
			if jid != fixtureLID || args.ID != "fixture-id" {
				t.Fatalf("send used unexpected target %s or ID %s", jid, args.ID)
			}
			text := msg.GetExtendedTextMessage()
			if quoted := text.GetContextInfo(); text.GetText() != "fixture" || quoted.GetStanzaID() != "quoted-id" ||
				quoted.GetParticipant() != fixtureLID.String() || !quoted.GetIsForwarded() || quoted.GetForwardingScore() != 2 {
				t.Fatalf("unexpected text or context: %v", text)
			}
			return whatsmeow.SendResponse{ServerID: 7}, nil
		},
	}
	format, score := true, uint32(2)
	data := &VerifiedTextStruct{
		TextStruct: TextStruct{Number: fixturePhone, Text: "fixture", Id: "fixture-id", Delay: 1,
			FormatJid: &format, ForwardingScore: &score, Quoted: QuotedStruct{MessageID: "quoted-id", Participant: fixtureLID.String()}},
		ExpectedLID: fixtureLID.String(),
	}
	sender := types.NewJID("12025550100", types.DefaultUserServer)
	result, err := s.sendVerifiedText(t.Context(), data, instance, client, sender, fixtureLID, func() bool { return true })
	if err != nil {
		t.Fatal(err)
	}
	if client.lookups != 1 || client.sends != 1 || result.Info.Chat != fixtureLID || result.Info.Sender != sender || result.Info.ServerID != 7 {
		t.Fatalf("send result %+v, %d lookups and %d sends", result.Info, client.lookups, client.sends)
	}
	if !reflect.DeepEqual(states, []types.ChatPresence{types.ChatPresenceComposing, types.ChatPresencePaused}) {
		t.Fatalf("unexpected typing presence: %v", states)
	}
	select {
	case queue := <-webhooks:
		if queue != "synthetic-instance.sendmessage" {
			t.Fatalf("unexpected webhook queue %q", queue)
		}
	case <-time.After(time.Second):
		t.Fatal("shared send pipeline did not publish webhook")
	}
}

func TestVerifiedTextRefusesUnprovenPairs(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*types.IsOnWhatsAppResponse)
		extra  bool
		empty  bool
		err    error
	}{
		{name: "different LID", change: func(r *types.IsOnWhatsAppResponse) { r.JID.User = "123" }, err: ErrVerifiedTextMismatch},
		{name: "normalized phone even with matching LID", change: func(r *types.IsOnWhatsAppResponse) {
			r.PhoneNumber.User = "551187654321"
		}, err: ErrVerifiedTextMismatch},
		{name: "unrelated echo", change: func(r *types.IsOnWhatsAppResponse) { r.Query = "+12025550104" }},
		{name: "different phone with no echo", change: func(r *types.IsOnWhatsAppResponse) {
			r.Query, r.PhoneNumber.User = "", "12025550104"
		}},
		{name: "missing phone", change: func(r *types.IsOnWhatsAppResponse) { r.PhoneNumber = types.EmptyJID }},
		{name: "phone-only evidence", change: func(r *types.IsOnWhatsAppResponse) { r.JID = r.PhoneNumber }},
		{name: "nonpositive evidence", change: func(r *types.IsOnWhatsAppResponse) { r.IsIn = false }},
		{name: "hosted LID evidence", change: func(r *types.IsOnWhatsAppResponse) { r.JID.Server = types.HostedLIDServer }},
		{name: "device-qualified LID", change: func(r *types.IsOnWhatsAppResponse) { r.JID.Device = 1 }},
		{name: "ambiguous rows", extra: true},
		{name: "empty result", empty: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, instance, _ := newVerifiedService(t)
			row := exactRecipientProof()
			if tc.change != nil {
				tc.change(&row)
			}
			client := &verifiedTextFixture{lookup: func(context.Context, []string) ([]types.IsOnWhatsAppResponse, error) {
				switch {
				case tc.empty:
					return nil, nil
				case tc.extra:
					return []types.IsOnWhatsAppResponse{row, row}, nil
				default:
					return []types.IsOnWhatsAppResponse{row}, nil
				}
			}}
			want := tc.err
			if want == nil {
				want = ErrVerifiedTextUnproven
			}
			data := &VerifiedTextStruct{TextStruct: TextStruct{Number: fixturePhone, Text: "fixture"}}
			_, err := s.sendVerifiedText(t.Context(), data, instance, client, types.EmptyJID, fixtureLID, func() bool { return true })
			if !errors.Is(err, want) || client.lookups != 1 || client.sends != 0 {
				t.Fatalf("got %v with %d lookups and %d sends, want %v with 1 lookup and no sends", err, client.lookups, client.sends, want)
			}
		})
	}
}

func TestVerifiedTextDoesNotRetryTransportUncertainty(t *testing.T) {
	for _, stage := range []string{"lookup", "presence", "cancel delay", "session switch", "send"} {
		t.Run(stage, func(t *testing.T) {
			s, instance, webhooks := newVerifiedService(t)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			active := true
			transportErr := errors.New("client disconnected before outcome was known")
			client := &verifiedTextFixture{
				lookup: func(context.Context, []string) ([]types.IsOnWhatsAppResponse, error) {
					if stage == "lookup" {
						return nil, transportErr
					}
					row := exactRecipientProof()
					row.Query = ""
					return []types.IsOnWhatsAppResponse{row}, nil
				},
				presence: func(types.JID, types.ChatPresence) error {
					switch stage {
					case "presence":
						return transportErr
					case "cancel delay":
						cancel()
					case "session switch":
						active = false
					}
					return nil
				},
				send: func(types.JID, *waE2E.Message, whatsmeow.SendRequestExtra) (whatsmeow.SendResponse, error) {
					return whatsmeow.SendResponse{}, transportErr
				},
			}
			data := &VerifiedTextStruct{TextStruct: TextStruct{Number: fixturePhone, Text: "fixture", Delay: 1}}
			result, err := s.sendVerifiedText(ctx, data, instance, client, types.EmptyJID, fixtureLID, func() bool { return active })
			wantErr, wantSends := ErrVerifiedTextUnproven, 0
			if stage == "send" {
				wantErr, wantSends = transportErr, 1
			}
			if result != nil || !errors.Is(err, wantErr) || client.lookups != 1 || client.sends != wantSends {
				t.Fatalf("got %v and %v with %d lookups and %d sends, want %v with 1 lookup and %d sends",
					result, err, client.lookups, client.sends, wantErr, wantSends)
			}
			select {
			case queue := <-webhooks:
				t.Fatalf("unexpected webhook for %q", queue)
			default:
			}
		})
	}
}
