package send_service

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"reflect"
	"testing"
	"time"

	"github.com/evolution-foundation/evolution-go/pkg/config"
	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	logger_wrapper "github.com/evolution-foundation/evolution-go/pkg/logger"
	runtime_registry "github.com/evolution-foundation/evolution-go/pkg/runtime"
	whatsmeow_service "github.com/evolution-foundation/evolution-go/pkg/whatsmeow/service"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
)

const fixturePhone = "5511987654321"

var fixtureLID = types.NewJID("123456789", types.HiddenUserServer)

type verifiedTextFixture struct {
	messageClient
	lookup   func(context.Context, []string) ([]types.IsOnWhatsAppResponse, error)
	send     func(context.Context, types.JID, *waE2E.Message, whatsmeow.SendRequestExtra) (whatsmeow.SendResponse, error)
	presence func(types.JID, types.ChatPresence) error
	lookups  int
	sends    int
}

func (c *verifiedTextFixture) IsOnWhatsApp(ctx context.Context, numbers []string) ([]types.IsOnWhatsAppResponse, error) {
	c.lookups++
	return c.lookup(ctx, numbers)
}

func (c *verifiedTextFixture) GenerateMessageID() types.MessageID { return "generated-fixture-id" }

func (c *verifiedTextFixture) SendMessage(ctx context.Context, jid types.JID, msg *waE2E.Message, args ...whatsmeow.SendRequestExtra) (whatsmeow.SendResponse, error) {
	c.sends++
	return c.send(ctx, jid, msg, args[0])
}

func (c *verifiedTextFixture) SendChatPresence(_ context.Context, jid types.JID, state types.ChatPresence, _ types.ChatPresenceMedia) error {
	return c.presence(jid, state)
}

type verifiedTextWebhook struct {
	whatsmeow_service.WhatsmeowService
	called   chan string
	snapshot func(context.Context, string, *whatsmeow.Client) (types.JID, context.Context, func() bool)
}

func (w verifiedTextWebhook) CallWebhook(_ *instance_model.Instance, queue string, _ []byte) {
	w.called <- queue
}

func (w verifiedTextWebhook) SnapshotVerifiedSendSession(ctx context.Context, id string, client *whatsmeow.Client) (types.JID, context.Context, func() bool) {
	return w.snapshot(ctx, id, client)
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
		send: func(_ context.Context, jid types.JID, msg *waE2E.Message, args whatsmeow.SendRequestExtra) (whatsmeow.SendResponse, error) {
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
	result, err := s.sendVerifiedText(t.Context(), t.Context(), data, instance, client, sender, fixtureLID, func() bool { return true })
	if err != nil {
		t.Fatal(err)
	}
	if client.lookups != 2 || client.sends != 1 || result.Info.Chat != fixtureLID || result.Info.Sender != sender || result.Info.ServerID != 7 {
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
			_, err := s.sendVerifiedText(t.Context(), t.Context(), data, instance, client, types.EmptyJID, fixtureLID, func() bool { return true })
			if !errors.Is(err, want) || client.lookups != 1 || client.sends != 0 {
				t.Fatalf("got %v with %d lookups and %d sends, want %v with 1 lookup and no sends", err, client.lookups, client.sends, want)
			}
		})
	}
}

func TestVerifiedTextDoesNotRetryTransportUncertainty(t *testing.T) {
	for _, stage := range []string{"lookup", "presence", "cancel delay", "session switch", "session switch during refresh", "send", "send without delay", "session switch inside SDK"} {
		t.Run(stage, func(t *testing.T) {
			s, instance, webhooks := newVerifiedService(t)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			generation, retire := context.WithCancel(t.Context())
			defer retire()
			active, paused := true, false
			transportErr := errors.New("client disconnected before outcome was known")
			client := &verifiedTextFixture{
				lookup: func(context.Context, []string) ([]types.IsOnWhatsAppResponse, error) {
					if stage == "lookup" {
						return nil, transportErr
					}
					if stage == "session switch during refresh" && paused {
						active = false
					}
					row := exactRecipientProof()
					row.Query = ""
					return []types.IsOnWhatsAppResponse{row}, nil
				},
				presence: func(_ types.JID, state types.ChatPresence) error {
					if state == types.ChatPresencePaused {
						paused = true
					}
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
				send: func(ctx context.Context, _ types.JID, _ *waE2E.Message, _ whatsmeow.SendRequestExtra) (whatsmeow.SendResponse, error) {
					if stage == "session switch inside SDK" {
						retire()
						return whatsmeow.SendResponse{}, ctx.Err()
					}
					return whatsmeow.SendResponse{}, transportErr
				},
			}
			data := &VerifiedTextStruct{TextStruct: TextStruct{Number: fixturePhone, Text: "fixture", Delay: 1}}
			if stage == "send without delay" {
				data.Delay = 0
			}
			result, err := s.sendVerifiedText(ctx, generation, data, instance, client, types.EmptyJID, fixtureLID, func() bool { return active })
			wantErr, wantLookups, wantSends := ErrVerifiedTextUnproven, 1, 0
			switch stage {
			case "session switch during refresh":
				wantLookups = 2
			case "send":
				wantErr, wantLookups, wantSends = transportErr, 2, 1
			case "send without delay":
				wantErr, wantSends = transportErr, 1
			case "session switch inside SDK":
				wantErr, wantLookups, wantSends = context.Canceled, 2, 1
			}
			if result != nil || !errors.Is(err, wantErr) || client.lookups != wantLookups || client.sends != wantSends {
				t.Fatalf("got %v and %v with %d lookups and %d sends, want %v with %d lookups and %d sends",
					result, err, client.lookups, client.sends, wantErr, wantLookups, wantSends)
			}
			select {
			case queue := <-webhooks:
				t.Fatalf("unexpected webhook for %q", queue)
			default:
			}
		})
	}
}

func TestVerifiedTextStalledSocketHonorsRequestCancellation(t *testing.T) {
	s, instance, _ := newVerifiedService(t)
	client := whatsmeow.NewClient(&store.Device{}, nil)
	client.EnableAutoReconnect = false
	s.clientPointer = runtime_registry.NewMap(map[string]*whatsmeow.Client{instance.Id: client})
	type snapshotCall struct {
		id     string
		client *whatsmeow.Client
	}
	snapshots := make(chan snapshotCall, 1)
	s.whatsmeowService = verifiedTextWebhook{snapshot: func(ctx context.Context, id string, selected *whatsmeow.Client) (types.JID, context.Context, func() bool) {
		snapshots <- snapshotCall{id, selected}
		<-ctx.Done()
		return types.EmptyJID, nil, nil
	}}

	workerCtx, stopWorker := context.WithCancel(t.Context())
	dialing, stopped := make(chan struct{}), make(chan struct{})
	client.SetProxy(func(*http.Request) (*url.URL, error) {
		close(dialing)
		<-workerCtx.Done()
		return nil, workerCtx.Err()
	})
	go func() {
		defer close(stopped)
		_ = client.ConnectContext(workerCtx)
	}()
	t.Cleanup(func() {
		stopWorker()
		<-stopped
	})
	select {
	case <-dialing:
	case <-time.After(time.Second):
		t.Fatal("SDK did not enter the stalled handshake")
	}

	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	result := make(chan error, 1)
	go func() {
		_, err := s.SendVerifiedText(ctx, &VerifiedTextStruct{
			TextStruct: TextStruct{Number: fixturePhone, Text: "fixture"}, ExpectedLID: fixtureLID.String(),
		}, instance)
		result <- err
	}()
	select {
	case err := <-result:
		if !errors.Is(err, ErrVerifiedTextUnproven) {
			t.Fatalf("got %v, want retryable verification refusal", err)
		}
	case <-time.After(300 * time.Millisecond):
		t.Fatal("verified text waited on the socket even after its request expired")
	}
	if workerCtx.Err() != nil {
		t.Fatal("the verification request canceled the socket worker")
	}
	select {
	case call := <-snapshots:
		if call.id != instance.Id || call.client != client {
			t.Fatal("verification probed a different instance or client")
		}
	default:
		t.Fatal("verification bypassed the session probe")
	}
}

func TestVerifiedTextContextCancellation(t *testing.T) {
	t.Run("generation cancels synchronously", func(t *testing.T) {
		generation, retire := context.WithCancel(t.Context())
		defer retire()
		request, abort := context.WithCancel(t.Context())
		defer abort()
		ctx, cancel := verifiedTextContext(request, generation)
		defer cancel()
		retire()
		if ctx.Err() != context.Canceled || request.Err() != nil {
			t.Fatal("verified send was not canceled synchronously and independently of HTTP")
		}
	})
	t.Run("HTTP abort leaves generation active", func(t *testing.T) {
		generation, retire := context.WithCancel(t.Context())
		defer retire()
		request, abort := context.WithCancel(t.Context())
		defer abort()
		ctx, cancel := verifiedTextContext(request, generation)
		defer cancel()
		abort()
		select {
		case <-ctx.Done():
		case <-time.After(time.Second):
			t.Fatal("HTTP cancellation did not reach the SDK context")
		}
		if generation.Err() != nil {
			t.Fatal("HTTP cancellation retired the generation")
		}
	})
	t.Run("already canceled HTTP request", func(t *testing.T) {
		request, abort := context.WithCancel(t.Context())
		abort()
		ctx, cancel := verifiedTextContext(request, t.Context())
		defer cancel()
		if ctx.Err() != context.Canceled {
			t.Fatal("already canceled HTTP request was eligible for dispatch")
		}
	})
	t.Run("HTTP deadline is preserved", func(t *testing.T) {
		request, abort := context.WithTimeout(t.Context(), time.Second)
		defer abort()
		ctx, cancel := verifiedTextContext(request, t.Context())
		defer cancel()
		want, _ := request.Deadline()
		if got, ok := ctx.Deadline(); !ok || !got.Equal(want) {
			t.Fatalf("verified send deadline %v, want %v", got, want)
		}
	})
}

func TestVerifiedTextRefreshesProofAfterTyping(t *testing.T) {
	for _, tc := range []struct {
		name      string
		newProof  func() ([]types.IsOnWhatsAppResponse, error)
		wantErr   error
		wantSends int
	}{
		{"changed pair", func() ([]types.IsOnWhatsAppResponse, error) {
			row := exactRecipientProof()
			row.JID = types.NewJID("987654321", types.HiddenUserServer)
			return []types.IsOnWhatsAppResponse{row}, nil
		}, ErrVerifiedTextMismatch, 0},
		{"unavailable proof", func() ([]types.IsOnWhatsAppResponse, error) {
			return nil, errors.New("fixture lookup unavailable")
		}, ErrVerifiedTextUnproven, 0},
		{"same pair", func() ([]types.IsOnWhatsAppResponse, error) {
			return []types.IsOnWhatsAppResponse{exactRecipientProof()}, nil
		}, nil, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, instance, _ := newVerifiedService(t)
			paused := false
			var phases []bool
			client := &verifiedTextFixture{
				lookup: func(ctx context.Context, numbers []string) ([]types.IsOnWhatsAppResponse, error) {
					if !reflect.DeepEqual(numbers, []string{"+" + fixturePhone}) {
						t.Fatalf("refresh looked up %q", numbers)
					}
					until, ok := ctx.Deadline()
					if !ok || time.Until(until) > 4*time.Second {
						t.Fatal("recipient proof did not have a bounded lookup")
					}
					phases = append(phases, paused)
					if paused {
						return tc.newProof()
					}
					return []types.IsOnWhatsAppResponse{exactRecipientProof()}, nil
				},
				presence: func(jid types.JID, state types.ChatPresence) error {
					if jid != fixtureLID {
						t.Fatalf("typing was routed to %s, want %s", jid, fixtureLID)
					}
					if state == types.ChatPresencePaused {
						paused = true
					}
					return nil
				},
				send: func(_ context.Context, jid types.JID, _ *waE2E.Message, _ whatsmeow.SendRequestExtra) (whatsmeow.SendResponse, error) {
					if jid != fixtureLID {
						t.Fatalf("send was routed to %s, want %s", jid, fixtureLID)
					}
					return whatsmeow.SendResponse{}, nil
				},
			}
			data := &VerifiedTextStruct{TextStruct: TextStruct{Number: fixturePhone, Text: "fixture", Delay: 10}}
			result, err := s.sendVerifiedText(t.Context(), t.Context(), data, instance, client, types.EmptyJID, fixtureLID, func() bool { return true })
			if !errors.Is(err, tc.wantErr) || (result != nil) != (tc.wantErr == nil) ||
				client.sends != tc.wantSends || !reflect.DeepEqual(phases, []bool{false, true}) {
				t.Fatalf("err=%v sends=%d lookup-after-pause=%v, want err=%v sends=%d and both proofs",
					err, client.sends, phases, tc.wantErr, tc.wantSends)
			}
		})
	}
}
