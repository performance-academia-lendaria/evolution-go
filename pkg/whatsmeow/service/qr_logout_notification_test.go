package whatsmeow_service

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/evolution-foundation/evolution-go/pkg/config"
	producer_interfaces "github.com/evolution-foundation/evolution-go/pkg/events/interfaces"
	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	instance_repository "github.com/evolution-foundation/evolution-go/pkg/instance/repository"
	logger_wrapper "github.com/evolution-foundation/evolution-go/pkg/logger"
	"github.com/google/uuid"
)

type logoutRetryRepository struct {
	instance_repository.InstanceRepository
	job      *instance_model.QRLogoutNotification
	instance *instance_model.Instance
}

func (r logoutRetryRepository) ClaimQRLogoutNotification(_ context.Context, _ string, _ time.Duration) (*instance_model.QRLogoutNotification, error) {
	return r.job, nil
}

func (r logoutRetryRepository) WithQRLogoutAssignment(ctx context.Context, _ *instance_model.QRLogoutNotification, use func(*instance_model.Instance) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return use(r.instance)
}

func (logoutRetryRepository) SaveQRLogoutProgress(context.Context, *instance_model.QRLogoutNotification, string) error {
	return nil
}

type timeoutLogoutWebhook struct{ producer_interfaces.Producer }

func (timeoutLogoutWebhook) HistoryDestinations(local string) []string {
	return []string{"https://global.fixture.invalid", local}
}

func (timeoutLogoutWebhook) DeliverLogout(ctx context.Context, _ []byte, _, _ string, authorize func(func() error) error) error {
	return authorize(func() error {
		<-ctx.Done()
		return ctx.Err()
	})
}

func TestLogoutReachesLastDestinationAfterEarlierTimeouts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		instanceID := uuid.New()
		cfg := &config.Config{
			LogDirectory: t.TempDir(), AmqpGlobalEnabled: true, NatsGlobalEnabled: true,
			AmqpGlobalEvents: []string{"CONNECTION"}, NatsGlobalEvents: []string{"CONNECTION"},
		}
		inst := &instance_model.Instance{
			Id: instanceID.String(), Events: "CONNECTION", Webhook: "https://local.fixture.invalid",
			RabbitmqEnable: "enabled", NatsEnable: "enabled", WebSocketEnable: "enabled",
		}
		repo := logoutRetryRepository{instance: inst, job: &instance_model.QRLogoutNotification{
			QRHistoryRevocation:               instance_model.QRHistoryRevocation{InstanceID: instanceID},
			NotificationConfirmedDestinations: "{}",
		}}
		slow := logoutFixtureBroker{publish: func(ctx context.Context, _, _ string) error {
			<-ctx.Done()
			return ctx.Err()
		}}
		delivered := false
		w := &whatsmeowService{
			instanceRepository: repo, config: cfg, loggerWrapper: logger_wrapper.NewLoggerManager(cfg),
			rabbitmqProducer: slow, websocketProducer: slow, webhookProducer: timeoutLogoutWebhook{},
			natsProducer: logoutFixtureBroker{publish: func(ctx context.Context, subject, key string) error {
				if subject != "loggedout" {
					return slow.publish(ctx, subject, key)
				}
				if err := ctx.Err(); err != nil {
					return err
				}
				delivered = true
				return nil
			}},
		}
		if err := w.deliverNextQRLogout(t.Context(), receiptTestOwner); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("the timed-out destinations were treated as confirmed: %v", err)
		}
		if !delivered {
			t.Fatal("the healthy last destination was starved by earlier timeouts")
		}
	})
}
