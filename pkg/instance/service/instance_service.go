package instance_service

import (
	"bufio"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/evolution-foundation/evolution-go/pkg/config"
	webhook_producer "github.com/evolution-foundation/evolution-go/pkg/events/webhook"
	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	instance_repository "github.com/evolution-foundation/evolution-go/pkg/instance/repository"
	event_types "github.com/evolution-foundation/evolution-go/pkg/internal/event_types"
	logger_wrapper "github.com/evolution-foundation/evolution-go/pkg/logger"
	"github.com/evolution-foundation/evolution-go/pkg/runtime"
	"github.com/evolution-foundation/evolution-go/pkg/utils"
	whatsmeow_service "github.com/evolution-foundation/evolution-go/pkg/whatsmeow/service"
	"github.com/google/uuid"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/types"
	"gorm.io/gorm"
)

type InstanceService interface {
	CreateQR(context.Context, *CreateStruct, string) error
	ReadQRCreate(context.Context, string) (*instance_model.Instance, error)
	DeleteQR(context.Context, string, string, QRDeleteBody) (string, error)
	ReadQRDelete(context.Context, string, string) (instance_model.QRDeleteReceipt, error)
	Create(data *CreateStruct) (*instance_model.Instance, error)
	Connect(data *ConnectStruct, instance *instance_model.Instance) (*instance_model.Instance, string, string, error)
	ConnectByID(data *ConnectStruct, instanceID string) (*instance_model.Instance, string, string, error)
	Reconnect(instance *instance_model.Instance) error
	ResumeQRSession(ctx context.Context, instanceID, webhook, jid, expectedProxy string) error
	CheckQRSession(ctx context.Context, instanceID, expectedTarget, expectedProxy string) (bool, error)
	Disconnect(instance *instance_model.Instance) (*instance_model.Instance, error)
	Logout(instance *instance_model.Instance) (*instance_model.Instance, error)
	ResetRejectedPairing(context.Context, string) error
	Status(instance *instance_model.Instance) (*StatusStruct, error)
	GetQr(instance *instance_model.Instance) (*QrcodeStruct, error)
	Pair(data *PairStruct, instance *instance_model.Instance) (*PairReturnStruct, error)
	GetAll() ([]*instance_model.Instance, error)
	Info(instanceId string) (*instance_model.Instance, error)
	Delete(ctx context.Context, id string) (instance_model.QRDeleteReceipt, error)
	SetProxy(id string, proxyConfig *ProxyConfig) error
	SetProxyFromStruct(id string, data *SetProxyStruct) error
	RemoveProxy(id string) error
	ForceReconnect(instanceId string, number string) error
	GetInstanceByToken(token string) (*instance_model.Instance, error)
	GetLogs(instanceId string, startDate, endDate time.Time, level string, limit int) ([]logger_wrapper.LogEntry, error)
	GetAdvancedSettings(instanceId string) (*instance_model.AdvancedSettings, error)
	UpdateAdvancedSettings(instanceId string, settings *instance_model.AdvancedSettings) error
}

var ErrInstanceWebhookConflict = instance_repository.ErrInstanceWebhookConflict
var ErrQRHostIdentityRequired = errors.New("exact QR provisioning requires a configured host identity")

type instances struct {
	instanceRepository instance_repository.InstanceRepository
	config             *config.Config
	killChannel        *runtime_registry.Map[chan bool]
	clientPointer      *runtime_registry.Map[*whatsmeow.Client]
	whatsmeowService   whatsmeow_service.WhatsmeowService
	loggerWrapper      *logger_wrapper.LoggerManager
}

type ProxyConfig struct {
	Required bool   `json:"required,omitempty"`
	Protocol string `json:"protocol,omitempty"`
	Port     string `json:"port"`
	Password string `json:"password"`
	Username string `json:"username"`
	Host     string `json:"host"`
}

type CreateStruct struct {
	InstanceId       string                           `json:"instanceId"`
	Name             string                           `json:"name"`
	Token            string                           `json:"token"`
	Proxy            *ProxyConfig                     `json:"proxy"`
	AdvancedSettings *instance_model.AdvancedSettings `json:"advancedSettings"`
}

type ConnectStruct struct {
	WebhookUrl                string   `json:"webhookUrl"`
	Subscribe                 []string `json:"subscribe"`
	Immediate                 bool     `json:"immediate"`
	Phone                     string   `json:"phone"`
	RabbitmqEnable            string   `json:"rabbitmqEnable"`
	WebSocketEnable           string   `json:"websocketEnable"`
	NatsEnable                string   `json:"natsEnable"`
	RenewWebhookAuthorization bool     `json:"renewWebhookAuthorization"`
}

type StatusStruct struct {
	Connected bool
	LoggedIn  bool
	myJid     *types.JID
	Name      string
}

type QrcodeStruct struct {
	Qrcode string `json:"qrcode"`
	Code   string `json:"code"`
	// Passkey ceremony fields. Populated when the account requires a WebAuthn
	// passkey to finish linking (no QR to scan at that point). The manager uses
	// PasskeyStage to switch its UI and PasskeyOpenUrl for the
	// "Abrir WhatsApp Web" button that launches the passkey ceremony.
	PasskeyStage       string `json:"passkeyStage,omitempty"`
	PasskeyOpenURL     string `json:"passkeyOpenUrl,omitempty"`
	PasskeyCode        string `json:"passkeyCode,omitempty"`
	PasskeyExpiresInMs *int64 `json:"passkeyExpiresInMs,omitempty"`
}

type PairStruct struct {
	Subscribe []string `json:"subscribe"`
	Phone     string   `json:"phone"`
}

type PairReturnStruct struct {
	PairingCode string
}

type SetProxyStruct struct {
	Protocol string `json:"protocol,omitempty"`
	Host     string `json:"host" validate:"required"`
	Port     string `json:"port" validate:"required"`
	Username string `json:"username"`
	Password string `json:"password"`
}

type ForceReconnectStruct struct {
	Number string `json:"number"`
}

func (i *instances) ensureLifecycleClient(instanceId string) (*whatsmeow.Client, error) {
	logger := i.loggerWrapper.GetLogger(instanceId)
	client := i.whatsmeowService.PairingClient(instanceId)
	logger.LogInfo("[%s] Checking client connection status - Client exists: %v", instanceId, client != nil)

	if client == nil {
		logger.LogInfo("[%s] No client found, attempting to start new instance", instanceId)
		err := i.whatsmeowService.StartInstance(instanceId)
		if err != nil {
			logger.LogError("[%s] Failed to start instance: %v", instanceId, err)
			return nil, fmt.Errorf("failed to start instance: %w", err)
		}

		logger.LogInfo("[%s] Instance started, waiting 2 seconds...", instanceId)
		time.Sleep(2 * time.Second)

		client = i.whatsmeowService.PairingClient(instanceId)
		logger.LogInfo("[%s] Checking new client - Exists: %v, Connected: %v",
			instanceId,
			client != nil,
			client != nil && client.IsConnected())

		if client == nil || !client.IsConnected() {
			logger.LogError("[%s] New client validation failed - Exists: %v, Connected: %v",
				instanceId,
				client != nil,
				client != nil && client.IsConnected())
			return nil, errors.New("no active session found")
		}
	} else if !client.IsConnected() {
		logger.LogError("[%s] Existing client is disconnected - Connected status: %v",
			instanceId,
			client.IsConnected())
		return nil, errors.New("client disconnected")
	}

	logger.LogInfo("[%s] Client successfully validated - Connected: %v", instanceId, client.IsConnected())
	return client, nil
}

func (i instances) newInstance(data *CreateStruct) (instance_model.Instance, error) {
	proxy := data.Proxy
	if proxy == nil && i.config.ProxyHost != "" && i.config.ProxyPort != "" && i.config.ProxyUsername != "" && i.config.ProxyPassword != "" {
		proxy = &ProxyConfig{
			Protocol: i.config.ProxyProtocol, Host: i.config.ProxyHost, Port: i.config.ProxyPort,
			Username: i.config.ProxyUsername, Password: i.config.ProxyPassword,
		}
	}
	if proxy != nil {
		normalized := *proxy
		normalized.Protocol = utils.NormalizeProxyProtocol(proxy.Protocol, proxy.Port)
		proxy = &normalized
	}

	proxyJson, err := json.Marshal(proxy)
	if err != nil {
		return instance_model.Instance{}, err
	}

	instance := instance_model.Instance{
		Id:         data.InstanceId,
		Name:       data.Name,
		Token:      data.Token,
		OsName:     i.config.OsName,
		Proxy:      string(proxyJson),
		Connected:  false,
		ClientName: i.config.ClientName,
	}

	// Set advanced settings if provided
	if data.AdvancedSettings != nil {
		instance.AlwaysOnline = data.AdvancedSettings.AlwaysOnline
		instance.RejectCall = data.AdvancedSettings.RejectCall
		instance.MsgRejectCall = data.AdvancedSettings.MsgRejectCall
		instance.ReadMessages = data.AdvancedSettings.ReadMessages
		instance.IgnoreGroups = data.AdvancedSettings.IgnoreGroups
		instance.IgnoreStatus = data.AdvancedSettings.IgnoreStatus
	}

	return instance, nil
}

func (i instances) Create(data *CreateStruct) (*instance_model.Instance, error) {
	instance, err := i.newInstance(data)
	if err != nil {
		return nil, err
	}
	created, err := i.instanceRepository.Create(instance)
	if err != nil || created == nil || data.Proxy != nil {
		return created, err
	}
	response := *created
	response.Proxy = "null"
	return &response, nil
}

func (i instances) ConnectByID(data *ConnectStruct, instanceID string) (*instance_model.Instance, string, string, error) {
	if strings.TrimSpace(i.config.ClientName) == "" {
		return nil, "", "", ErrQRHostIdentityRequired
	}
	instance, err := i.instanceRepository.GetInstanceByID(instanceID)
	if err != nil {
		return nil, "", "", err
	}
	if instance.ClientName != i.config.ClientName {
		return nil, "", "", gorm.ErrRecordNotFound
	}
	if data.RenewWebhookAuthorization {
		if !instance.Connected || instance.Jid == "" || !webhook_producer.CanRenewWebhookAuthorization(i.config.WebhookSigningOrigin,
			i.config.WebhookSigningSecret, instance.Id, instance.Webhook, data.WebhookUrl) {
			return nil, "", "", ErrInstanceWebhookConflict
		}
		ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
		defer cancel()
		if err := i.instanceRepository.RenewWebhookAuthorization(
			ctx, instance.Id, instance.ClientName, instance.Webhook, data.WebhookUrl,
		); err != nil {
			return nil, "", "", err
		}
		if err := i.whatsmeowService.UpdateInstanceSettings(instance.Id); err != nil &&
			!errors.Is(err, whatsmeow_service.ErrInstanceRuntimeUnavailable) {
			return nil, "", "", err
		}
		instance.Webhook = data.WebhookUrl
		return instance, instance.Jid, instance.Events, nil
	}
	if instance.Webhook != "" && instance.Webhook != "disabled" && instance.Webhook != data.WebhookUrl {
		return nil, "", "", ErrInstanceWebhookConflict
	}
	return i.connect(data, instance, true)
}

func (i instances) Connect(data *ConnectStruct, instance *instance_model.Instance) (*instance_model.Instance, string, string, error) {
	if data.RenewWebhookAuthorization {
		return nil, "", "", ErrInstanceWebhookConflict
	}
	return i.connect(data, instance, false)
}

func (i instances) connect(data *ConnectStruct, instance *instance_model.Instance, preserveWebhook bool) (*instance_model.Instance, string, string, error) {
	if !instance.AllowsLegacyHost(i.legacyHost()) {
		return nil, "", "", gorm.ErrRecordNotFound
	}
	if !whatsmeow_service.WAVersionReady() {
		return nil, "", "", whatsmeow_service.ErrWAVersionNotReady
	}
	var subscribedEvents []string

	i.loggerWrapper.GetLogger(instance.Id).LogInfo("[%s] Processing subscribe events: %v", instance.Id, data.Subscribe)

	if len(data.Subscribe) == 0 {
		subscribedEvents = append(subscribedEvents, event_types.MESSAGE)
	} else if len(data.Subscribe) > 0 && data.Subscribe[0] == "ALL" {
		for _, event := range event_types.AllEventTypes {
			subscribedEvents = append(subscribedEvents, event)
		}
	} else {
		for _, arg := range data.Subscribe {
			if !event_types.IsEventType(arg) {
				i.loggerWrapper.GetLogger(instance.Id).LogWarn("[%s] Message type discarded '%s'", instance.Id, arg)
				continue
			}
			subscribedEvents = append(subscribedEvents, arg)
		}
	}

	eventString := strings.Join(subscribedEvents, ",")

	requested := *instance
	requested.Events = eventString
	requested.Webhook = data.WebhookUrl
	requested.RabbitmqEnable = data.RabbitmqEnable
	requested.NatsEnable = data.NatsEnable
	requested.WebSocketEnable = data.WebSocketEnable

	var err error
	if !instance.PendingPairingCheckpoint.IsLegacyWrite() &&
		(instance.HasQRAuthProof() || (i.config.QRPairingReceipts && instance.Jid == "")) {
		ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
		err = i.whatsmeowService.ConfigureReceiptHistory(ctx, &requested, preserveWebhook)
		cancel()
	} else {
		err = i.instanceRepository.UpdateConnectionSettings(context.Background(), &requested, preserveWebhook)
	}
	if err != nil {
		i.loggerWrapper.GetLogger(instance.Id).LogError("[%s] Error updating instance: %s", instance.Id, err)
		return nil, "", "", err
	}
	*instance = requested

	if preserveWebhook {
		if err := i.whatsmeowService.StartQrInstance(instance.Id, instance.Webhook); err != nil {
			return nil, "", "", err
		}
		return instance, instance.Jid, eventString, nil
	}

	if err := i.whatsmeowService.StartConfiguredInstance(instance.Id); err != nil {
		return nil, "", "", err
	}

	return instance, instance.Jid, eventString, nil
}

func (i instances) CheckQRSession(ctx context.Context, instanceID, expectedTarget, expectedProxy string) (bool, error) {
	return i.whatsmeowService.CheckQRSession(ctx, instanceID, expectedTarget, expectedProxy)
}

func (i instances) ResumeQRSession(ctx context.Context, instanceID, webhook, jid, expectedProxy string) error {
	return i.whatsmeowService.ResumeQRSession(ctx, instanceID, webhook, jid, expectedProxy)
}

func (i instances) Reconnect(instance *instance_model.Instance) error {
	_, err := i.ensureLifecycleClient(instance.Id)
	if err != nil {
		return err
	}

	return i.whatsmeowService.ReconnectClient(instance.Id)
}

func (i instances) Disconnect(instance *instance_model.Instance) (*instance_model.Instance, error) {
	client, err := i.ensureLifecycleClient(instance.Id)
	if err != nil {
		return instance, err
	}

	if client.IsConnected() {
		if client.IsLoggedIn() {
			if runtime, ok := i.whatsmeowService.(interface{ QRPairingPending(string) bool }); ok &&
				runtime.QRPairingPending(instance.Id) {
				return instance, whatsmeow_service.ErrQRPairingPending
			}
			i.loggerWrapper.GetLogger(instance.Id).LogInfo("[%s] Disconnection successful", instance.Id)
			if err := i.stopAndWait(instance); err != nil {
				return instance, err
			}

			instance.Connected = false

			err := i.instanceRepository.UpdateDisconnected(instance.Id, false)
			if err != nil {
				return instance, err
			}

			return instance, nil
		}
	}

	i.loggerWrapper.GetLogger(instance.Id).LogWarn("[%s] Ignoring disconnect as it was not connected", instance.Id)
	return instance, nil
}

func (i instances) stopAndWait(instance *instance_model.Instance) error {
	select {
	case i.killChannel.Get(instance.Id) <- true:
	case <-time.After(5 * time.Second):
		// A concurrently canceled worker may already have stopped receiving.
	}
	return i.whatsmeowService.ClearInstanceCache(instance.Id, instance.Token)
}

func (i instances) Logout(instance *instance_model.Instance) (*instance_model.Instance, error) {
	if instance.HasQRAuthProof() {
		return instance, instance_repository.ErrQRPairingCredentialUncertain
	}
	client, err := i.ensureLifecycleClient(instance.Id)
	if err != nil {
		return instance, err
	}

	if i.clientPointer.Get(instance.Id) != client {
		return instance, i.whatsmeowService.CancelProvisionalQR(instance.Id, client)
	}

	stop := i.killChannel.Get(instance.Id)
	if client.IsLoggedIn() && client.IsConnected() {
		err := i.whatsmeowService.LogoutClient(context.Background(), instance.Id, client)
		if err != nil {
			return instance, err
		}

		instance.Connected = false
		instance.Jid = ""

		select {
		case stop <- true:
		case <-time.After(5 * time.Second):
		}

		i.clientPointer.DeleteIf(instance.Id, client)
		i.killChannel.DeleteIf(instance.Id, stop)

		i.loggerWrapper.GetLogger(instance.Id).LogInfo("[%s] Logout successful", instance.Id)
		return instance, nil
	}

	if client.IsConnected() {
		client.Disconnect()

		select {
		case stop <- true:
		case <-time.After(5 * time.Second):
		}

		i.clientPointer.DeleteIf(instance.Id, client)
		i.killChannel.DeleteIf(instance.Id, stop)

		i.loggerWrapper.GetLogger(instance.Id).LogInfo("[%s] Disconnection successful", instance.Id)
		return instance, nil
	}

	i.loggerWrapper.GetLogger(instance.Id).LogWarn("[%s] Ignoring logout as it was not connected", instance.Id)
	return instance, fmt.Errorf("ignoring logout as it was not connected")
}

func (i instances) ResetRejectedPairing(ctx context.Context, id string) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	return i.whatsmeowService.ResetRejectedPairing(ctx, id)
}

func (i instances) Status(instance *instance_model.Instance) (*StatusStruct, error) {
	client := i.clientPointer.Get(instance.Id)

	if client == nil {
		return &StatusStruct{
			Connected: false,
			LoggedIn:  false,
		}, nil
	}

	isConnected := client.IsConnected()
	isLoggedIn := client.IsLoggedIn()

	var myJid *types.JID
	var name string
	if isLoggedIn {
		myJid = client.Store.ID
		name = client.Store.PushName
	}

	return &StatusStruct{
		Connected: isConnected,
		LoggedIn:  isLoggedIn,
		myJid:     myJid,
		Name:      name,
	}, nil
}

func (i instances) GetQr(instance *instance_model.Instance) (*QrcodeStruct, error) {
	logger := i.loggerWrapper.GetLogger(instance.Id)
	client := i.whatsmeowService.PairingClient(instance.Id)

	// Se não há cliente ou o cliente está logado, precisamos iniciar um novo cliente
	if client == nil || client.IsLoggedIn() {
		if client != nil && client.IsLoggedIn() {
			logger.LogInfo("[%s] Client is logged in, starting new instance for QR code", instance.Id)
		} else {
			logger.LogInfo("[%s] No client found, starting new instance for QR code", instance.Id)
		}

		// Iniciar nova instância para gerar QR code
		err := i.whatsmeowService.StartInstance(instance.Id)
		if err != nil {
			logger.LogError("[%s] Failed to start instance: %v", instance.Id, err)
			return nil, fmt.Errorf("failed to start instance: %w", err)
		}

		// Aguardar um pouco para o cliente iniciar e gerar QR code
		logger.LogInfo("[%s] Waiting for QR code generation...", instance.Id)
		time.Sleep(3 * time.Second)

		// Verificar novamente se há cliente
		client = i.whatsmeowService.PairingClient(instance.Id)
		if client != nil && client.IsLoggedIn() {
			return nil, fmt.Errorf("session already logged in")
		}
	} else if !client.IsConnected() {
		// Se o cliente existe mas não está conectado, pode estar aguardando QR code
		logger.LogInfo("[%s] Client exists but not connected, checking for existing QR code", instance.Id)
	}

	// Buscar instância atualizada do banco para pegar o QR code mais recente
	code, err := i.readCurrentQR(instance.Id)
	if err != nil {
		return nil, err
	}

	// If a passkey ceremony is in progress, there is no QR to scan — return the
	// passkey stage + the #wapk openUrl so the manager can render the
	// "Abrir WhatsApp Web" button. Checked before the empty-QR branch because
	// during a passkey ceremony instance.Qrcode is empty.
	if store := i.whatsmeowService.PasskeyCeremonyStore(); store != nil {
		if token, state, ok := store.StateByInstance(instance.Id); ok {
			logger.LogInfo("[%s] Passkey ceremony active (stage=%s) — returning passkey info instead of QR", instance.Id, state.Stage)
			remaining := max(int64(0), time.Until(state.ExpiresAt).Milliseconds())
			return &QrcodeStruct{
				PasskeyStage:       state.Stage,
				PasskeyCode:        state.Code,
				PasskeyOpenURL:     buildPasskeyOpenURL(token),
				PasskeyExpiresInMs: &remaining,
			}, nil
		}
	}

	if code == "" {
		// Se não há QR code ainda, aguardar um pouco mais e tentar novamente
		logger.LogInfo("[%s] No QR code available yet, waiting a bit more...", instance.Id)
		time.Sleep(2 * time.Second)

		code, err = i.readCurrentQR(instance.Id)
		if err != nil {
			return nil, err
		}

		if code == "" {
			return nil, fmt.Errorf("no QR code available. Please wait a moment and try again")
		}
	}

	parts := strings.Split(code, "|")
	if len(parts) < 2 {
		return nil, fmt.Errorf("invalid QR code format")
	}

	qr := &QrcodeStruct{
		Qrcode: parts[0],
		Code:   parts[1],
	}

	return qr, nil
}

func (i instances) readCurrentQR(id string) (string, error) {
	client := i.whatsmeowService.PairingClient(id)
	instance, err := i.instanceRepository.GetInstanceByID(id)
	if err != nil {
		return "", err
	}
	if instance.Qrcode == "" || client == nil || !i.whatsmeowService.HasQRWorker(id) ||
		i.whatsmeowService.PairingClient(id) != client {
		return "", nil
	}
	return instance.Qrcode, nil
}

// buildPasskeyOpenURL builds the URL the manager opens to start the passkey
// ceremony: https://web.whatsapp.com/#wapk=<base64url({t:token,b:publicBase})>.
// publicBase must be the PUBLICLY reachable API base the browser can hit; set it
// via PASSKEY_PUBLIC_URL. Kept in sync with the event handler in whatsmeow.go.
func buildPasskeyOpenURL(token string) string {
	publicBase := os.Getenv("PASSKEY_PUBLIC_URL")
	if publicBase == "" {
		publicBase = "<SET_PASSKEY_PUBLIC_URL>"
	}
	payload := fmt.Sprintf(`{"t":%q,"b":%q}`, token, publicBase)
	wapk := base64.RawURLEncoding.EncodeToString([]byte(payload))
	return "https://web.whatsapp.com/#wapk=" + wapk
}

func (i instances) Pair(data *PairStruct, instance *instance_model.Instance) (*PairReturnStruct, error) {
	logger := i.loggerWrapper.GetLogger(instance.Id)
	client := i.whatsmeowService.PairingClient(instance.Id)

	if client == nil || !client.IsConnected() {
		if client != nil && client.IsLoggedIn() {
			return nil, fmt.Errorf("instance is already authenticated")
		}
		logger.LogInfo("[%s] No active connection, starting instance for phone pairing", instance.Id)
		if err := i.whatsmeowService.StartInstance(instance.Id); err != nil {
			logger.LogError("[%s] Failed to start instance for pairing: %v", instance.Id, err)
			return nil, fmt.Errorf("failed to start instance: %w", err)
		}
		// Wait for the WA websocket connection and initial QR generation to establish.
		// PairPhone must be called after the QR event is received per whatsmeow docs.
		time.Sleep(3 * time.Second)
		client = i.whatsmeowService.PairingClient(instance.Id)
		if client == nil {
			return nil, fmt.Errorf("failed to initialize client for pairing")
		}
	}

	if client.IsLoggedIn() {
		return nil, fmt.Errorf("instance is already authenticated")
	}

	code, err := client.PairPhone(context.Background(), data.Phone, true, whatsmeow.PairClientChrome, "Chrome (Linux)")
	if err != nil {
		logger.LogError("[%s] PairPhone failed: %v", instance.Id, err)
		return nil, fmt.Errorf("pairing failed: %w", err)
	}

	return &PairReturnStruct{PairingCode: code}, nil
}

func (i instances) GetAll() ([]*instance_model.Instance, error) {
	instances, err := i.instanceRepository.GetAll(i.config.ClientName)
	if err != nil {
		return nil, err
	}

	for _, instance := range instances {
		if client := i.clientPointer.Get(instance.Id); client != nil {
			instance.Connected = client.IsLoggedIn()
		} else {
			instance.Connected = false
		}

		instance.Proxy = ""
		i.hideExpiredQR(instance)
	}
	return instances, nil
}

func (i instances) Info(instanceId string) (*instance_model.Instance, error) {
	instance, err := i.instanceRepository.GetInstanceByID(instanceId)
	if err != nil {
		return nil, err
	}

	// Atualiza o status connected com base no estado real do cliente
	if client := i.clientPointer.Get(instance.Id); client != nil {
		instance.Connected = client.IsLoggedIn()
	} else {
		instance.Connected = false
	}

	instance.Proxy = ""

	i.hideExpiredQR(instance)
	return instance, nil
}

func (i instances) hideExpiredQR(instance *instance_model.Instance) {
	if instance.Qrcode != "" && instance.ClientName == i.config.ClientName &&
		!i.whatsmeowService.HasQRWorker(instance.Id) {
		instance.Qrcode = ""
	}
}

func (i instances) Delete(ctx context.Context, id string) (instance_model.QRDeleteReceipt, error) {
	host := i.legacyHost()
	instance, err := i.instanceRepository.GetInstanceByIDContext(ctx, id)
	if errors.Is(err, gorm.ErrRecordNotFound) {
		if instanceID, parseErr := uuid.Parse(id); parseErr == nil {
			return i.readLegacyDeleteReceipt(ctx, instanceID.String(), host)
		}
	}
	if err != nil {
		return instance_model.QRDeleteReceipt{}, err
	}

	if !instance.AllowsLegacyHost(host) {
		return instance_model.QRDeleteReceipt{}, gorm.ErrRecordNotFound
	}
	var authenticatedFingerprint string
	var verifySession func() bool
	loggedOut := instance.Jid == "" && !instance.Connected && instance.LegacyLogoutReceiptID != nil
	if host == "" && instance.ClientName != "" && !loggedOut {
		authenticatedFingerprint, verifySession = i.whatsmeowService.SnapshotAuthenticatedSession(ctx, instance.Id, instance.Jid)
		if authenticatedFingerprint == "" || verifySession == nil {
			return instance_model.QRDeleteReceipt{}, gorm.ErrRecordNotFound
		}
	}
	lookup := func(ctx context.Context, jid string) (instance_model.QRUnlinkCredential, error) {
		ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		credential, err := i.whatsmeowService.QRUnlinkCredential(ctx, jid)
		if err == nil && verifySession != nil && (credential.Fingerprint != authenticatedFingerprint || !verifySession()) {
			return instance_model.QRUnlinkCredential{}, gorm.ErrRecordNotFound
		}
		return credential, err
	}
	err = i.whatsmeowService.RemoveQRInstance(ctx, instance.Id, true, func(func() bool) (string, *instance_model.Instance, error) {
		if verifySession != nil && !verifySession() {
			return "", nil, gorm.ErrRecordNotFound
		}
		return i.instanceRepository.Delete(ctx, instance, host, lookup)
	})
	if err != nil {
		return instance_model.QRDeleteReceipt{}, err
	}
	receipt, err := i.readLegacyDeleteReceipt(ctx, instance.Id, host)
	if err != nil {
		// Relational removal committed. Let callers check the durable
		// receipt if its current unlink state could not be read.
		receipt = instance_model.QRDeleteReceipt{Outcome: instance_repository.QRDeleted, UnlinkPending: true,
			OperationID: instance_repository.LegacyQRDeleteOperationID(instance.Id)}
	}
	return receipt, nil
}

func (i instances) legacyHost() string {
	if i.config == nil {
		return ""
	}
	return i.config.ClientName
}

func (i instances) readLegacyDeleteReceipt(ctx context.Context, instanceID, owner string) (instance_model.QRDeleteReceipt, error) {
	operationID := instance_repository.LegacyQRDeleteOperationID(instanceID)
	readCtx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	receipt, err := i.instanceRepository.ReadQRDeleteReceipt(readCtx, instanceID, operationID, owner, "")
	if err != nil {
		return instance_model.QRDeleteReceipt{}, err
	}
	receipt.OperationID = operationID
	return receipt, nil
}

func (i instances) SetProxy(id string, proxyConfig *ProxyConfig) error {
	instance, err := i.instanceRepository.GetInstanceByID(id)
	if err != nil {
		return err
	}

	// Validate proxy configuration
	if proxyConfig == nil {
		return fmt.Errorf("proxy configuration cannot be nil")
	}

	if proxyConfig.Host == "" {
		return fmt.Errorf("proxy host is required")
	}

	if proxyConfig.Port == "" {
		return fmt.Errorf("proxy port is required")
	}

	proxyConfig.Protocol = utils.NormalizeProxyProtocol(proxyConfig.Protocol, proxyConfig.Port)

	// Convert proxy config to JSON
	proxyJSON, err := json.Marshal(proxyConfig)
	if err != nil {
		i.loggerWrapper.GetLogger(id).LogError("[%s] Failed to marshal proxy config: %v", id, err)
		return fmt.Errorf("failed to marshal proxy configuration: %v", err)
	}

	instance.Proxy = string(proxyJSON)

	// Update instance in database
	err = i.instanceRepository.UpdateProxy(id, instance.Proxy)
	if err != nil {
		i.loggerWrapper.GetLogger(id).LogError("[%s] Failed to update instance with proxy: %v", id, err)
		return err
	}

	i.loggerWrapper.GetLogger(id).LogInfo("[%s] Proxy configuration updated: %s://%s:%s", id, proxyConfig.Protocol, proxyConfig.Host, proxyConfig.Port)

	// Reconnect to apply proxy changes
	go i.Reconnect(instance)

	return nil
}

func (i instances) SetProxyFromStruct(id string, data *SetProxyStruct) error {
	if data == nil {
		return fmt.Errorf("proxy data cannot be nil")
	}

	proxyConfig := &ProxyConfig{
		Protocol: data.Protocol,
		Host:     data.Host,
		Port:     data.Port,
		Username: data.Username,
		Password: data.Password,
	}

	return i.SetProxy(id, proxyConfig)
}

func (i instances) RemoveProxy(id string) error {
	instance, err := i.instanceRepository.GetInstanceByID(id)
	if err != nil {
		return err
	}

	instance.Proxy = ""

	err = i.instanceRepository.UpdateProxy(id, instance.Proxy)
	if err != nil {
		return err
	}

	i.loggerWrapper.GetLogger(id).LogInfo("[%s] Proxy configuration removed", id)

	go i.Reconnect(instance)

	return nil
}

func (i instances) ForceReconnect(instanceId string, number string) error {
	if id, err := uuid.Parse(instanceId); err == nil {
		instanceId = id.String()
	}
	if !whatsmeow_service.WAVersionReady() {
		return whatsmeow_service.ErrWAVersionNotReady
	}
	if client := i.clientPointer.Get(instanceId); client != nil && client.IsConnected() && client.IsLoggedIn() {
		return fmt.Errorf("client already connected")
	}

	err := i.whatsmeowService.ForceUpdateJid(instanceId, number)
	if err != nil {
		return err
	}

	if err := i.whatsmeowService.ReconnectClient(instanceId); err != nil {
		return err
	}

	time.Sleep(2 * time.Second)

	client := i.clientPointer.Get(instanceId)
	if client == nil || !client.IsConnected() {
		return fmt.Errorf("failed to connect")
	}
	if !client.IsLoggedIn() {
		return fmt.Errorf("failed to login")
	}

	return nil
}

func (i instances) GetInstanceByToken(token string) (*instance_model.Instance, error) {
	return i.instanceRepository.GetInstanceByToken(token)
}

func (i instances) GetLogs(instanceId string, startDate, endDate time.Time, level string, limit int) ([]logger_wrapper.LogEntry, error) {
	// Inicializa o slice vazio para garantir que nunca retorne null
	logs := make([]logger_wrapper.LogEntry, 0)

	// Define valores padrão
	if limit <= 0 {
		limit = 100 // Limite padrão de 100 registros
	}

	// Se não foi fornecida data inicial, usa 7 dias atrás
	if startDate.IsZero() {
		startDate = time.Now().AddDate(0, 0, -7)
	}

	// Se não foi fornecida data final, usa data atual
	if endDate.IsZero() {
		endDate = time.Now()
	}

	// Ajusta as datas para início e fim do dia
	startDate = time.Date(startDate.Year(), startDate.Month(), startDate.Day(), 0, 0, 0, 0, time.UTC)
	endDate = time.Date(endDate.Year(), endDate.Month(), endDate.Day(), 23, 59, 59, 999999999, time.UTC)

	// Garante que a data inicial não seja posterior à data final
	if startDate.After(endDate) {
		return logs, fmt.Errorf("data inicial não pode ser posterior à data final")
	}

	// Níveis de log válidos
	validLevels := map[string]bool{
		"INFO":  true,
		"ERROR": true,
		"WARN":  true,
		"DEBUG": true,
	}

	var levelArray []string
	if level == "" {
		// Se nenhum nível foi especificado, usa todos
		levelArray = []string{"INFO", "ERROR", "WARN", "DEBUG"}
	} else {
		// Divide e normaliza os níveis fornecidos
		for _, l := range strings.Split(level, ",") {
			l = strings.TrimSpace(strings.ToUpper(l))
			if !validLevels[l] {
				return logs, fmt.Errorf("nível de log inválido: %s", l)
			}
			levelArray = append(levelArray, l)
		}
	}

	// Lê os logs do arquivo
	logPath := filepath.Join(i.config.LogDirectory, instanceId, "instance.log")
	file, err := os.Open(logPath)
	if err != nil {
		if os.IsNotExist(err) {
			return logs, nil // Retorna array vazio se arquivo não existir
		}
		return logs, fmt.Errorf("erro ao abrir arquivo de log: %v", err)
	}
	defer file.Close()

	scanner := bufio.NewScanner(file)

	// Aumenta o buffer do scanner para lidar com linhas grandes
	const maxCapacity = 1024 * 1024 // 1MB
	buf := make([]byte, maxCapacity)
	scanner.Buffer(buf, maxCapacity)

	for scanner.Scan() {
		var entry logger_wrapper.LogEntry
		if err := json.Unmarshal(scanner.Bytes(), &entry); err != nil {
			continue // Ignora linhas inválidas
		}

		// Ajusta o timestamp da entrada para UTC para comparação correta
		entry.Timestamp = entry.Timestamp.UTC()

		// Aplica os filtros
		if entry.Timestamp.Before(startDate) || entry.Timestamp.After(endDate) {
			continue
		}

		if !slices.Contains(levelArray, entry.Level) {
			continue
		}

		logs = append(logs, entry)

		// Verifica o limite
		if len(logs) >= limit {
			break
		}
	}

	if err := scanner.Err(); err != nil {
		return logs, fmt.Errorf("erro ao ler arquivo de log: %v", err)
	}

	// Ordena os logs por timestamp em ordem decrescente
	sort.Slice(logs, func(i, j int) bool {
		return logs[i].Timestamp.After(logs[j].Timestamp)
	})

	return logs, nil
}

func (i instances) GetAdvancedSettings(instanceId string) (*instance_model.AdvancedSettings, error) {
	i.loggerWrapper.GetLogger(instanceId).LogInfo("[%s] Getting advanced settings", instanceId)

	settings, err := i.instanceRepository.GetAdvancedSettings(instanceId)
	if err != nil {
		i.loggerWrapper.GetLogger(instanceId).LogError("[%s] Error getting advanced settings: %v", instanceId, err)
		return nil, err
	}

	return settings, nil
}

func (i instances) UpdateAdvancedSettings(instanceId string, settings *instance_model.AdvancedSettings) error {
	i.loggerWrapper.GetLogger(instanceId).LogInfo("[%s] Updating advanced settings", instanceId)

	err := i.instanceRepository.UpdateAdvancedSettings(instanceId, settings)
	if err != nil {
		i.loggerWrapper.GetLogger(instanceId).LogError("[%s] Error updating advanced settings: %v", instanceId, err)
		return err
	}

	// Sincroniza as configurações na instância em execução
	err = i.whatsmeowService.UpdateInstanceAdvancedSettings(instanceId)
	if err != nil {
		i.loggerWrapper.GetLogger(instanceId).LogWarn("[%s] Error syncing advanced settings to runtime: %v", instanceId, err)
		// Não falha a operação, apenas loga o warning
	}

	i.loggerWrapper.GetLogger(instanceId).LogInfo("[%s] Advanced settings updated successfully", instanceId)
	return nil
}

func NewInstanceService(
	instanceRepository instance_repository.InstanceRepository,
	killChannel *runtime_registry.Map[chan bool],
	clientPointer *runtime_registry.Map[*whatsmeow.Client],
	whatsmeowService whatsmeow_service.WhatsmeowService,
	config *config.Config,
	loggerWrapper *logger_wrapper.LoggerManager,
) InstanceService {
	return &instances{
		instanceRepository: instanceRepository,
		killChannel:        killChannel,
		clientPointer:      clientPointer,
		whatsmeowService:   whatsmeowService,
		config:             config,
		loggerWrapper:      loggerWrapper,
	}
}
