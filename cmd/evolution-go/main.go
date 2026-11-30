package main

import (
	"context"
	"database/sql"
	_ "embed"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/evolution-foundation/evolution-go/pkg/runtime"
	"github.com/gin-gonic/gin"
	"github.com/gomessguii/logger"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/joho/godotenv"
	"go.mau.fi/whatsmeow"
	"gorm.io/gorm"
	_ "modernc.org/sqlite"

	call_handler "github.com/evolution-foundation/evolution-go/pkg/call/handler"
	call_service "github.com/evolution-foundation/evolution-go/pkg/call/service"
	chat_handler "github.com/evolution-foundation/evolution-go/pkg/chat/handler"
	chat_service "github.com/evolution-foundation/evolution-go/pkg/chat/service"
	community_handler "github.com/evolution-foundation/evolution-go/pkg/community/handler"
	community_service "github.com/evolution-foundation/evolution-go/pkg/community/service"
	config "github.com/evolution-foundation/evolution-go/pkg/config"
	config_env "github.com/evolution-foundation/evolution-go/pkg/config/env"
	"github.com/evolution-foundation/evolution-go/pkg/core"
	producer_interfaces "github.com/evolution-foundation/evolution-go/pkg/events/interfaces"
	nats_producer "github.com/evolution-foundation/evolution-go/pkg/events/nats"
	rabbitmq_producer "github.com/evolution-foundation/evolution-go/pkg/events/rabbitmq"
	webhook_producer "github.com/evolution-foundation/evolution-go/pkg/events/webhook"
	websocket_producer "github.com/evolution-foundation/evolution-go/pkg/events/websocket"
	group_handler "github.com/evolution-foundation/evolution-go/pkg/group/handler"
	group_service "github.com/evolution-foundation/evolution-go/pkg/group/service"
	instance_handler "github.com/evolution-foundation/evolution-go/pkg/instance/handler"
	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	instance_repository "github.com/evolution-foundation/evolution-go/pkg/instance/repository"
	instance_service "github.com/evolution-foundation/evolution-go/pkg/instance/service"
	label_handler "github.com/evolution-foundation/evolution-go/pkg/label/handler"
	label_model "github.com/evolution-foundation/evolution-go/pkg/label/model"
	label_repository "github.com/evolution-foundation/evolution-go/pkg/label/repository"
	label_service "github.com/evolution-foundation/evolution-go/pkg/label/service"
	logger_wrapper "github.com/evolution-foundation/evolution-go/pkg/logger"
	message_handler "github.com/evolution-foundation/evolution-go/pkg/message/handler"
	message_model "github.com/evolution-foundation/evolution-go/pkg/message/model"
	message_repository "github.com/evolution-foundation/evolution-go/pkg/message/repository"
	message_service "github.com/evolution-foundation/evolution-go/pkg/message/service"
	auth_middleware "github.com/evolution-foundation/evolution-go/pkg/middleware"
	newsletter_handler "github.com/evolution-foundation/evolution-go/pkg/newsletter/handler"
	newsletter_service "github.com/evolution-foundation/evolution-go/pkg/newsletter/service"
	passkey_handler "github.com/evolution-foundation/evolution-go/pkg/passkey/handler"
	poll_handler "github.com/evolution-foundation/evolution-go/pkg/poll/handler"
	"github.com/evolution-foundation/evolution-go/pkg/qrauth"
	routes "github.com/evolution-foundation/evolution-go/pkg/routes"
	send_handler "github.com/evolution-foundation/evolution-go/pkg/sendMessage/handler"
	send_service "github.com/evolution-foundation/evolution-go/pkg/sendMessage/service"
	server_handler "github.com/evolution-foundation/evolution-go/pkg/server/handler"
	storage_interfaces "github.com/evolution-foundation/evolution-go/pkg/storage/interfaces"
	minio_storage "github.com/evolution-foundation/evolution-go/pkg/storage/minio"
	user_handler "github.com/evolution-foundation/evolution-go/pkg/user/handler"
	user_service "github.com/evolution-foundation/evolution-go/pkg/user/service"
	whatsmeow_service "github.com/evolution-foundation/evolution-go/pkg/whatsmeow/service"
	amqp "github.com/rabbitmq/amqp091-go"
	"gorm.io/driver/postgres"
	gormLogger "gorm.io/gorm/logger"
)

var devMode = flag.Bool("dev", false, "Enable development mode")
var migrateQRAuthSchema = flag.Bool("migrate-qr-auth-schema", false, "Install the QR proof tables in the configured device store and exit (SQLite requires offline maintenance)")
var migrateQRInstanceSchema = flag.Bool("migrate-qr-instance-schema", false, "Install the QR proof schema on an initialized instance database after all serving pools are drained, then exit")
var qrStoreOffline = flag.Bool("qr-store-offline", false, "Confirm that all Evolution Go processes using the target instance database or SQLite file have stopped")
var initializeQRAuthSQLite = flag.Bool("initialize-qr-auth-sqlite", false, "Allow the QR auth migration to create a fresh SQLite device store")
var checkQRHost = flag.Bool("check-qr-cutover", false, "Check the configured QR instance and auth schemas without starting the server")

//go:embed qr_instance.sql
var qrInstanceSchema string

//go:embed qr_instance_write_guards.sql
var qrInstanceWriteGuardsDDL string

var version = "0.0.0"

func init() {
	// ldflags -X main.version= sets this at compile time.
	// If not set (or still default), try reading from VERSION file.
	if version == "0.0.0" {
		if v, err := os.ReadFile("VERSION"); err == nil {
			if trimmed := strings.TrimSpace(string(v)); trimmed != "" {
				version = trimmed
			}
		}
	}
}

type eventProducers struct {
	rabbitmq       producer_interfaces.Producer
	webhook        producer_interfaces.Producer
	websocket      producer_interfaces.Producer
	nats           producer_interfaces.Producer
	logger         *logger_wrapper.LoggerManager
	serveWebsocket func(http.ResponseWriter, *http.Request, string)
}

func newEventProducers(config *config.Config, conn *amqp.Connection, recovering bool) eventProducers {
	loggerWrapper := logger_wrapper.NewLoggerManager(config)

	var rabbitmqProducer producer_interfaces.Producer
	if conn != nil {
		logger.LogInfo("RabbitMQ enabled")
		rabbitmqProducer = rabbitmq_producer.NewRabbitMQProducer(
			conn,
			config.AmqpGlobalEnabled,
			config.AmqpGlobalEvents,
			config.AmqpSpecificEvents,
			config.AmqpUrl,
			loggerWrapper,
		)
	} else {
		// Even if initial connection failed, pass the URL so reconnection can work
		rabbitmqProducer = rabbitmq_producer.NewRabbitMQProducer(
			nil,
			config.AmqpGlobalEnabled,
			config.AmqpGlobalEvents,
			config.AmqpSpecificEvents,
			config.AmqpUrl, // Keep the URL for reconnection attempts
			loggerWrapper,
		)
	}

	var natsProducer producer_interfaces.Producer
	if recovering {
		natsProducer = nats_producer.NewNatsLogoutPublisher(config.NatsUrl)
	} else if config.NatsUrl != "" {
		logger.LogInfo("NATS enabled")
		natsProducer = nats_producer.NewNatsProducer(
			config.NatsUrl,
			config.NatsGlobalEnabled,
			config.NatsGlobalEvents,
			loggerWrapper,
		)
	} else {
		natsProducer = nats_producer.NewNatsProducer(
			"",
			false,
			nil,
			loggerWrapper,
		)
	}

	webhookProducer := webhook_producer.NewWebhookProducer(config.WebhookUrl, loggerWrapper)
	websocketProducer := websocket_producer.NewWebsocketProducer(loggerWrapper)

	// Cria filas globais se o RabbitMQ global estiver habilitado
	if config.AmqpGlobalEnabled && conn != nil {
		logger.LogInfo("Creating global RabbitMQ queues...")
		if err := rabbitmqProducer.CreateGlobalQueues(); err != nil {
			logger.LogError("Failed to create global RabbitMQ queues: %v", err)
		} else {
			logger.LogInfo("Global RabbitMQ queues created successfully")
		}
	}

	return eventProducers{
		rabbitmq: rabbitmqProducer, webhook: webhookProducer, websocket: websocketProducer, nats: natsProducer,
		logger: loggerWrapper, serveWebsocket: func(w http.ResponseWriter, r *http.Request, instanceID string) {
			websocket_producer.ServeWs(w, r, instanceID, websocketProducer)
		},
	}
}

func setupRouter(ctx context.Context, db *gorm.DB, authDB *sql.DB, sqliteDB *sql.DB, config *config.Config, producers eventProducers, exPath string, runtimeCtx *core.RuntimeContext) *gin.Engine {
	killChannel := new(runtime_registry.Map[chan bool])
	clientPointer := new(runtime_registry.Map[*whatsmeow.Client])
	loggerWrapper := producers.logger

	var mediaStorage storage_interfaces.MediaStorage
	var err error
	if config.MinioEnabled {
		mediaStorage, err = minio_storage.NewMinioMediaStorage(
			config.MinioEndpoint,
			config.MinioAccessKey,
			config.MinioSecretKey,
			config.MinioBucket,
			config.MinioRegion,
			config.MinioUseSSL,
		)
		if err != nil {
			log.Fatal(err)
		}
	}

	instanceRepository := instance_repository.NewInstanceRepository(db)
	messageRepository := message_repository.NewMessageRepository(db)
	labelRepository := label_repository.NewLabelRepository(db)

	whatsmeowService := whatsmeow_service.NewWhatsmeowService(
		instanceRepository,
		authDB,
		message_repository.NewMessageRepository(db),
		labelRepository,
		config,
		killChannel,
		clientPointer,
		producers.rabbitmq,
		producers.webhook,
		producers.websocket,
		sqliteDB,
		exPath,
		mediaStorage,
		producers.nats,
		loggerWrapper,
	)
	instanceService := instance_service.NewInstanceService(
		instanceRepository,
		killChannel,
		clientPointer,
		whatsmeowService,
		config,
		loggerWrapper,
	)
	sendMessageService := send_service.NewSendService(clientPointer, whatsmeowService, config, loggerWrapper)
	userService := user_service.NewUserService(clientPointer, whatsmeowService, loggerWrapper)
	messageService := message_service.NewMessageService(clientPointer, messageRepository, whatsmeowService, loggerWrapper)
	chatService := chat_service.NewChatService(clientPointer, whatsmeowService, loggerWrapper)
	groupService := group_service.NewGroupService(clientPointer, whatsmeowService, loggerWrapper)
	callService := call_service.NewCallService(clientPointer, whatsmeowService, loggerWrapper)
	communityService := community_service.NewCommunityService(clientPointer, whatsmeowService, loggerWrapper)
	labelService := label_service.NewLabelService(clientPointer, whatsmeowService, labelRepository, loggerWrapper)
	newsletterService := newsletter_service.NewNewsletterService(clientPointer, whatsmeowService, loggerWrapper)

	// NOVO: PollHandler usando PollService já inicializado no whatsmeowService (evita dupla inicialização)
	pollHandler := poll_handler.NewPollHandler(whatsmeowService.GetPollService(), loggerWrapper)

	r := gin.Default()

	r.Use(routes.CORS)
	r.Use(core.GateMiddleware(runtimeCtx))

	// License routes (always accessible, even without license)
	core.LicenseRoutes(r, runtimeCtx)

	// Passkey ceremony routes — PUBLIC (called by the browser extension from the
	// web.whatsapp.com origin, gated only by an opaque ephemeral token).
	passkey_handler.RegisterRoutes(r, whatsmeowService)

	routes.NewRouter(
		auth_middleware.NewMiddleware(config, instanceService),
		instance_handler.NewInstanceHandler(instanceService, config),
		user_handler.NewUserHandler(userService),
		send_handler.NewSendHandler(sendMessageService),
		message_handler.NewMessageHandler(messageService),
		chat_handler.NewChatHandler(chatService),
		group_handler.NewGroupHandler(groupService),
		call_handler.NewCallHandler(callService),
		community_handler.NewCommunityHandler(communityService),
		label_handler.NewLabelHandler(labelService),
		newsletter_handler.NewNewsletterHandler(newsletterService),
		pollHandler,
		server_handler.NewServerHandler(),
	).AssignRoutes(r)

	go whatsmeowService.ResumeQRUnlinks(ctx, config.ClientName)
	go whatsmeowService.ResumeQRPairingRollbacks(ctx)
	go whatsmeowService.ResumeQRHistoryRevocations(ctx)
	if config.ConnectOnStartup {
		go whatsmeowService.ConnectOnStartup(config.ClientName)
	}

	r.GET("/ws", func(c *gin.Context) {
		token := c.Query("token")
		instanceId := c.Query("instanceId")

		if token != config.GlobalApiKey {
			logger.LogError("Token inválido: %s", token)
			c.JSON(http.StatusUnauthorized, gin.H{"error": "Token inválido"})
			return
		}

		producers.serveWebsocket(c.Writer, c.Request, instanceId)
	})

	return r
}

func migrate(db *gorm.DB) error {
	// Multiple hosts can share the Evolution Go database and start together.
	if err := db.Transaction(func(tx *gorm.DB) error {
		if err := tx.Exec("SELECT pg_advisory_xact_lock(hashtextextended('qr_instance_commands:migration', 0))").Error; err != nil {
			return err
		}
		if err := tx.AutoMigrate(&instance_model.Instance{}, &instance_model.QRCommand{}); err != nil {
			return err
		}
		if err := instance_repository.EnsureQRLogoutFallbackTable(tx); err != nil {
			return err
		}
		return installPairingCheckpointGuard(tx)
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted}); err != nil {
		return err
	}
	return db.AutoMigrate(&message_model.Message{}, &label_model.Label{})
}

func checkPendingLegacyQRUnlinks(ctx context.Context, db *gorm.DB, clientName string) error {
	var pending bool
	err := db.WithContext(ctx).Raw(`SELECT EXISTS (SELECT 1 FROM qr_instance_commands
		WHERE client_name = ? AND unlink_due_at IS NOT NULL AND unlink_credential_fingerprint IS NULL
		AND NOT unlink_reconciliation_required)`, clientName).Scan(&pending).Error
	if err == nil && pending {
		return errors.New("pending device unlinks without credential proof must be reconciled before upgrading")
	}
	return err
}

// Old producers write only the JID and cannot verify the saved pairing proof.
const pairingCheckpointGuardDDL = `CREATE OR REPLACE FUNCTION clear_stale_pairing_checkpoint() RETURNS trigger
		LANGUAGE plpgsql AS $$
		BEGIN
			IF TG_OP = 'DELETE' THEN
				IF OLD.pending_pairing_jid IS NOT NULL AND OLD.pending_pairing_checkpoint IS NOT NULL THEN
					RAISE EXCEPTION 'resolve pending pairing before deleting the instance' USING ERRCODE = '23514';
				END IF;
				RETURN OLD;
			END IF;
			IF (NEW.pending_pairing_jid IS DISTINCT FROM OLD.pending_pairing_jid OR NEW.jid IS DISTINCT FROM OLD.jid)
			   AND NEW.pending_pairing_checkpoint IS NOT DISTINCT FROM OLD.pending_pairing_checkpoint THEN
				IF OLD.pending_pairing_jid IS NOT NULL AND OLD.pending_pairing_checkpoint IS NOT NULL THEN
					RAISE EXCEPTION 'resolve pending pairing before changing the device' USING ERRCODE = '23514';
				END IF;
				NEW.pending_pairing_checkpoint := NULL;
			END IF;
			RETURN NEW;
		END;
		$$;
		DROP TRIGGER IF EXISTS instances_clear_stale_pairing_checkpoint ON instances;
		CREATE TRIGGER instances_clear_stale_pairing_checkpoint
		BEFORE UPDATE OF pending_pairing_jid, jid, client_name OR DELETE ON instances
		FOR EACH ROW EXECUTE FUNCTION clear_stale_pairing_checkpoint();`

// Keep this independent so an older producer can replace its checkpoint guard.
const legacyLogoutReceiptGuardDDL = `CREATE OR REPLACE FUNCTION clear_stale_legacy_logout_receipt() RETURNS trigger
		LANGUAGE plpgsql AS $$
		BEGIN
			IF (NEW.client_name IS DISTINCT FROM OLD.client_name OR NEW.jid IS DISTINCT FROM OLD.jid
				OR NEW.pending_pairing_jid IS DISTINCT FROM OLD.pending_pairing_jid)
				AND NEW.legacy_logout_receipt_id IS NOT DISTINCT FROM OLD.legacy_logout_receipt_id THEN
				NEW.legacy_logout_receipt_id := NULL;
			END IF;
			RETURN NEW;
		END;
		$$;
		DROP TRIGGER IF EXISTS instances_clear_stale_legacy_logout_receipt ON instances;
		CREATE TRIGGER instances_clear_stale_legacy_logout_receipt
		BEFORE UPDATE OF pending_pairing_jid, jid, client_name ON instances
		FOR EACH ROW EXECUTE FUNCTION clear_stale_legacy_logout_receipt();`

func pairingCheckpointGuardInstalled(db *gorm.DB) (bool, error) {
	var installed bool
	err := db.Raw(`WITH guards AS (
		SELECT t.tgname, t.tgtype, p.proname, ARRAY(
			SELECT a.attname::text FROM pg_catalog.pg_attribute a
			WHERE a.attrelid = t.tgrelid AND a.attnum = ANY(t.tgattr::smallint[]) ORDER BY a.attname::text
		) AS columns
		FROM pg_catalog.pg_trigger t
		JOIN pg_catalog.pg_class c ON c.oid = t.tgrelid
		JOIN pg_catalog.pg_proc p ON p.oid = t.tgfoid
		WHERE t.tgrelid = 'instances'::regclass AND NOT t.tgisinternal
		AND t.tgenabled IN ('O', 'A') AND p.pronamespace = c.relnamespace AND t.tgqual IS NULL
	)
	SELECT EXISTS (SELECT FROM guards WHERE tgname = 'instances_clear_stale_pairing_checkpoint'
		AND proname = 'clear_stale_pairing_checkpoint' AND tgtype = 27
		AND columns IN (ARRAY['jid', 'pending_pairing_jid'], ARRAY['client_name', 'jid', 'pending_pairing_jid']))
	AND EXISTS (SELECT FROM guards WHERE tgname = 'instances_clear_stale_legacy_logout_receipt'
		AND proname = 'clear_stale_legacy_logout_receipt' AND tgtype = 19 AND columns = ARRAY['client_name', 'jid', 'pending_pairing_jid'])
	AND EXISTS (SELECT FROM pg_catalog.pg_attribute a WHERE a.attrelid = 'instances'::regclass
			AND a.attname = 'legacy_logout_receipt_id' AND NOT a.attisdropped AND a.atttypid = 'uuid'::regtype)
	`).Scan(&installed).Error
	return installed, err
}

func installPairingCheckpointGuard(tx *gorm.DB) error {
	if installed, err := pairingCheckpointGuardInstalled(tx); err != nil || installed {
		return err
	}
	return tx.Exec(pairingCheckpointGuardDDL + legacyLogoutReceiptGuardDDL).Error
}

func installQRAuthSchema(ctx context.Context, postgresDSN string, createSQLite bool) error {
	if postgresDSN != "" {
		if createSQLite {
			return fmt.Errorf("SQLite initialization requires POSTGRES_AUTH_DB to be unset")
		}
		db, err := qrauth.OpenPostgresMigration(ctx, postgresDSN)
		if err != nil {
			return err
		}
		defer db.Close()
		err = applyQRAuthPostgresSchema(ctx, db)
		if err != nil && ctx.Err() != nil {
			return ctx.Err()
		}
		return err
	}
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	basePath := filepath.Dir(exe)
	dsn, err := qrauth.SQLiteMigrationDSN(basePath, createSQLite)
	if err != nil {
		return err
	}
	if createSQLite {
		if err := os.MkdirAll(filepath.Join(basePath, "dbdata"), 0751); err != nil {
			return err
		}
	}
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return err
	}
	defer db.Close()
	var sequence int
	var name, path string
	if err := db.QueryRowContext(ctx, "PRAGMA database_list").Scan(&sequence, &name, &path); err != nil {
		return fmt.Errorf("open SQLite device store next to %q: %w", basePath, err)
	}
	log.Printf("SQLite device store: %s", path)
	return qrauth.Migrate(ctx, db, "sqlite")
}

func applyQRAuthPostgresSchema(ctx context.Context, db *sql.DB) error {
	if err := qrauth.Migrate(ctx, db, "postgres"); err != nil {
		return err
	}
	var empty bool
	if err := db.QueryRowContext(ctx, `SELECT to_regclass('whatsmeow_device') IS NULL
		AND to_regclass('whatsmeow_identity_keys') IS NULL`).Scan(&empty); err != nil || !empty {
		return err
	}
	// The SDK searches the catalog across schemas for this table. Create it
	// in the active schema and allow retry after an interrupted bootstrap.
	if _, err := db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS whatsmeow_version (version integer, compat integer)`); err != nil {
		return err
	}
	var initialized bool
	if err := db.QueryRowContext(ctx, "SELECT EXISTS (SELECT FROM whatsmeow_version WHERE version > 0)").Scan(&initialized); err != nil {
		return err
	}
	if initialized {
		return errors.New("the initialized WhatsApp SDK schema is missing its credential tables")
	}
	_, err := qrauth.NewDeviceStore(ctx, db, "postgres", nil)
	return err
}

func installQRInstanceSchema(ctx context.Context, dsn string) error {
	target, err := pgx.ParseConfig(dsn)
	if err != nil {
		return fmt.Errorf("invalid PostgreSQL instance database configuration")
	}
	connection := stdlib.OpenDB(*target)
	defer connection.Close()
	return applyQRInstanceSchema(ctx, connection)
}

func applyQRInstanceSchema(ctx context.Context, connection *sql.DB) error {
	return qrauth.MigratePostgres(ctx, connection, qrInstanceSchema+instance_repository.QRHistoryRevocationSchema+
		pairingCheckpointGuardDDL+legacyLogoutReceiptGuardDDL+qrInstanceWriteGuardsDDL)
}

func qrInstanceWriteGuardsInstalled(db *gorm.DB) (bool, error) {
	var installed bool
	err := db.Raw(`WITH tables AS (
		SELECT to_regclass(format('%I.instances', current_schema())) AS instances,
		       to_regclass(format('%I.labels', current_schema())) AS labels,
		       to_regclass(format('%I.qr_instance_commands', current_schema())) AS commands,
		       to_regclass(format('%I.qr_instance_id_guard', current_schema())) AS id_guard
	), guards AS (
		SELECT t.tgrelid, t.tgname, t.tgtype, p.proname,
		       cardinality(t.tgattr::smallint[]) = 0 AS all_columns FROM pg_catalog.pg_trigger t
		JOIN pg_catalog.pg_proc p ON p.oid = t.tgfoid
		JOIN pg_catalog.pg_class c ON c.oid = t.tgrelid
		WHERE NOT t.tgisinternal AND t.tgenabled IN ('O', 'A')
		  AND p.pronamespace = c.relnamespace AND p.prosecdef
	)
	SELECT tables.id_guard IS NOT NULL
	AND EXISTS (SELECT FROM guards WHERE tgrelid = tables.instances AND tgname = 'instances_reject_retired_qr_id'
		AND proname = 'reject_retired_qr_instance_id' AND tgtype = 7)
	AND EXISTS (SELECT FROM guards WHERE tgrelid = tables.commands AND tgname = 'qr_commands_record_retired_id'
		AND proname = 'record_retired_qr_instance_id' AND tgtype = 21)
	AND EXISTS (SELECT FROM guards WHERE tgrelid = tables.labels AND tgname = 'labels_require_instance_on_update'
		AND proname = 'require_qr_label_parent' AND tgtype = 19 AND all_columns)
	AND EXISTS (
		SELECT FROM pg_catalog.pg_constraint fk
		JOIN pg_catalog.pg_attribute source ON source.attrelid = fk.conrelid AND source.attname = 'instance_id'
		JOIN pg_catalog.pg_attribute target ON target.attrelid = fk.confrelid AND target.attname = 'id'
		WHERE fk.conrelid = tables.labels AND fk.confrelid = tables.instances
		  AND fk.conname = 'labels_qr_instance_fk' AND fk.contype = 'f' AND fk.confdeltype = 'c'
		  AND fk.conkey = ARRAY[source.attnum] AND fk.confkey = ARRAY[target.attnum]
		  AND (SELECT count(*) = 4 AND bool_and(t.tgenabled IN ('O', 'A'))
		       FROM pg_catalog.pg_trigger t WHERE t.tgconstraint = fk.oid AND t.tgisinternal)
	) FROM tables`).Scan(&installed).Error
	return installed, err
}

type qrSavedAuthStore struct {
	StoreID     string
	Generation  string
	LegacyWrite bool
}

func readSavedQRAuthStores(ctx context.Context, db *gorm.DB, clientName string) ([]qrSavedAuthStore, error) {
	// The proof columns may be absent until the explicit QR migration.
	var stores []qrSavedAuthStore
	err := db.WithContext(ctx).Raw(`SELECT DISTINCT
		COALESCE(CASE WHEN i.pending_pairing_jid IS NULL THEN to_jsonb(i)->>'qr_auth_store_id'
			ELSE i.pending_pairing_checkpoint->>'auth_store_id' END, '') AS store_id,
		COALESCE(CASE WHEN i.pending_pairing_jid IS NULL THEN to_jsonb(i)->>'qr_auth_generation'
			ELSE i.pending_pairing_checkpoint->>'auth_generation' END, '') AS generation,
		i.pending_pairing_jid IS NOT NULL AND COALESCE(i.pending_pairing_checkpoint->>'legacy_write' = 'true', false) AS legacy_write
		FROM instances i WHERE i.client_name = ? AND (
			to_jsonb(i)->>'qr_auth_store_id' IS NOT NULL OR
			to_jsonb(i)->>'qr_auth_generation' IS NOT NULL OR
			to_jsonb(i)->>'qr_credential_fingerprint' IS NOT NULL OR
			i.pending_pairing_checkpoint->>'auth_store_id' IS NOT NULL OR
			i.pending_pairing_checkpoint->>'auth_generation' IS NOT NULL)`, clientName).Scan(&stores).Error
	if err != nil {
		return nil, fmt.Errorf("check whether this host has existing QR receipt sessions: %w", err)
	}
	return stores, nil
}

var errQRCutoverAuth = errors.New("QR cutover authentication database check")

type qrCutoverAuthError struct {
	stage string
	cause error
}

func (err qrCutoverAuthError) Error() string {
	return fmt.Sprintf("%s: %s: %v", errQRCutoverAuth, err.stage, err.cause)
}

func (err qrCutoverAuthError) Is(target error) bool { return target == errQRCutoverAuth }
func (err qrCutoverAuthError) Unwrap() error        { return err.cause }

func checkQRCutover(ctx context.Context, db *gorm.DB, postgresAuthDSN, exPath string, stores []qrSavedAuthStore) error {
	instances := instance_repository.NewInstanceRepository(db)
	if err := instance_repository.CheckQRLogoutFallbackTable(ctx, db); err != nil {
		return fmt.Errorf("QR cutover instance database check: %w", err)
	}
	if err := instances.CheckQRHistoryRevocations(ctx); err != nil {
		if errors.Is(err, instance_repository.ErrQRLogoutIntentSchema) {
			return qrCutoverAuthError{stage: "logout intent store check failed", cause: err}
		}
		return fmt.Errorf("QR cutover instance database check: %w", err)
	}
	if err := instance_repository.CheckQRPairingReceiptSchema(ctx, db); err != nil {
		return fmt.Errorf("QR cutover instance database check: %w", err)
	}
	if installed, err := pairingCheckpointGuardInstalled(db.WithContext(ctx)); err != nil {
		return fmt.Errorf("QR cutover pairing checkpoint guard check: %w", err)
	} else if !installed {
		return errors.New("QR cutover requires the pairing checkpoint guard")
	}
	if installed, err := qrInstanceWriteGuardsInstalled(db.WithContext(ctx)); err != nil {
		return fmt.Errorf("QR cutover instance write guards check: %w", err)
	} else if !installed {
		return errors.New("QR cutover requires the retired instance and label write guards")
	}
	devices, err := qrauth.OpenDeviceStoreForRevocation(postgresAuthDSN, exPath)
	if err != nil {
		return qrCutoverAuthError{stage: "could not open the configured store", cause: err}
	}
	defer devices.Close()
	if err := devices.CheckPairingReceiptSchema(ctx); err != nil {
		return qrCutoverAuthError{stage: "pairing credential schema check failed", cause: err}
	}
	if err := devices.HistoryQueueReady(ctx); err != nil {
		return qrCutoverAuthError{stage: "history and notification schema check failed", cause: err}
	}
	if len(stores) == 0 {
		return nil
	}
	identity, err := devices.CutoverIdentity(ctx)
	if err != nil {
		return qrCutoverAuthError{stage: "could not verify the device store identity", cause: err}
	}
	for _, saved := range stores {
		if saved.StoreID != identity.StoreID.String() || saved.Generation != identity.Generation.String() {
			return qrCutoverAuthError{stage: "device store identity check failed", cause: errors.New("saved receipts belong to a different authentication store or generation")}
		}
	}
	if hasSavedReceiptSessions(stores) {
		if err := instances.CheckQRAuthStore(ctx, identity.StoreID, identity.Generation); err != nil {
			return fmt.Errorf("QR cutover instance database check: %w", err)
		}
	}
	return nil
}

func hasSavedReceiptSessions(stores []qrSavedAuthStore) bool {
	return slices.ContainsFunc(stores, func(store qrSavedAuthStore) bool { return !store.LegacyWrite })
}

func preflightQRCutover(ctx context.Context, instanceDSN, postgresAuthDSN, clientName string) error {
	if strings.TrimSpace(clientName) == "" {
		return fmt.Errorf("QR cutover requires CLIENT_NAME")
	}
	target, err := pgx.ParseConfig(instanceDSN)
	if err != nil {
		return fmt.Errorf("invalid PostgreSQL instance database configuration")
	}
	connection := stdlib.OpenDB(*target)
	defer connection.Close()
	db, err := gorm.Open(postgres.New(postgres.Config{Conn: connection}), &gorm.Config{
		DisableAutomaticPing: true, Logger: gormLogger.Discard,
	})
	if err != nil {
		return err
	}
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	if err := checkPendingLegacyQRUnlinks(ctx, db, clientName); err != nil {
		return fmt.Errorf("QR cutover instance database check: %w", err)
	}
	stores, err := readSavedQRAuthStores(ctx, db, clientName)
	if err != nil {
		return err
	}
	return checkQRCutover(ctx, db, postgresAuthDSN, filepath.Dir(exe), stores)
}

func configureQRHost(ctx context.Context, db *gorm.DB, cfg *config.Config, exPath string) error {
	cfg.QRReceiptSchemasUnavailable = true
	if err := checkPendingLegacyQRUnlinks(ctx, db, cfg.ClientName); err != nil {
		return fmt.Errorf("QR cutover instance database check: %w", err)
	}
	if strings.TrimSpace(cfg.ClientName) == "" {
		if cfg.QRPairingReceipts {
			return fmt.Errorf("QR cutover requires CLIENT_NAME")
		}
		return nil
	}
	stores, err := readSavedQRAuthStores(ctx, db, cfg.ClientName)
	if err != nil {
		return err
	}
	if err := checkQRCutover(ctx, db, cfg.PostgresAuthDB, exPath, stores); err != nil {
		if cfg.QRPairingReceipts || hasSavedReceiptSessions(stores) {
			return err
		}
		return nil
	}
	cfg.QRReceiptSchemasUnavailable = false
	return nil
}

func waitForQRAuth(ctx context.Context, initial error, validate func(context.Context) error, resume func(context.Context, <-chan struct{})) error {
	// Only committed notices run here. Recheck the original store again
	// after draining in-flight sends, before starting auth or the router.
	var lastStage string
	logStage := func(err error) {
		var failure qrCutoverAuthError
		if errors.As(err, &failure) && failure.stage != lastStage {
			lastStage = failure.stage
			logger.LogWarn("QR auth recovery is waiting: %s", lastStage)
		}
	}
	logStage(initial)
	check := func() error {
		operation, stop := context.WithTimeout(ctx, 5*time.Second)
		defer stop()
		return validate(operation)
	}
	tick := time.NewTicker(5 * time.Second)
	defer tick.Stop()
	for ctx.Err() == nil {
		stopClaims, done := make(chan struct{}), make(chan struct{})
		go func() {
			defer close(done)
			resume(ctx, stopClaims)
		}()
		var err error
	waitingForStore:
		for {
			select {
			case <-ctx.Done():
				break waitingForStore
			case <-tick.C:
				err = check()
				if !errors.Is(err, errQRCutoverAuth) {
					break waitingForStore
				}
				logStage(err)
			}
		}
		close(stopClaims)
		<-done
		if err := ctx.Err(); err != nil {
			return err
		}
		if err != nil {
			return err
		}
		err = check()
		if !errors.Is(err, errQRCutoverAuth) {
			return err
		}
		logStage(err)
	}
	return ctx.Err()
}

// startupQRCheck handles signals while the preflight can run the logout relay.
// The dependency initialization that follows uses the OS termination behavior.
func startupQRCheck(check func(context.Context) error) error {
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGINT, syscall.SIGTERM)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	finished, stopped := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(stopped)
		select {
		case <-signals:
			cancel()
		case <-finished:
		}
	}()
	err := check(ctx)
	signal.Stop(signals)
	close(finished)
	<-stopped
	// A signal queued during the handoff still terminates this startup.
	select {
	case <-signals:
		cancel()
	default:
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return err
}

func checkQRStartup(ctx context.Context, db *gorm.DB, cfg *config.Config, exPath string) error {
	qrCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	qrErr := configureQRHost(qrCtx, db, cfg, exPath)
	cancel()
	if !errors.Is(qrErr, errQRCutoverAuth) {
		return qrErr
	}

	logger.LogWarn("QR cutover is waiting for storage. Resuming committed logout notices while checking the configured stores.")
	recovery := newEventProducers(cfg, nil, true)
	validate := func(ctx context.Context) error { return configureQRHost(ctx, db, cfg, exPath) }
	return waitForQRAuth(ctx, qrErr, validate, func(ctx context.Context, stopClaims <-chan struct{}) {
		whatsmeow_service.RecoverQRLogoutNotifications(ctx, stopClaims, cfg, instance_repository.NewInstanceRepository(db),
			recovery.rabbitmq, recovery.webhook, recovery.websocket, recovery.nats, recovery.logger)
	})
}

func initAuthDB(config *config.Config, exPath string) (*sql.DB, error) {
	if config.PostgresAuthDB != "" {
		return nil, nil
	}

	dbDirectory := filepath.Join(exPath, "dbdata")
	if err := os.MkdirAll(dbDirectory, 0751); err != nil {
		return nil, err
	}
	return sql.Open("sqlite", filepath.Join(dbDirectory, "users.db")+"?_pragma=foreign_keys(1)&_busy_timeout=3000")
}

func initPostgresAuthDB(config *config.Config) (*sql.DB, error) {
	if config.PostgresAuthDB == "" {
		return nil, nil
	}

	if err := config.EnsureDBExists(config.PostgresAuthDB); err != nil {
		logger.LogWarn("Auto-setup auth DB failed (will try connecting anyway): %v", err)
	}

	db, err := sql.Open("postgres", config.PostgresAuthDB)
	if err != nil {
		return nil, fmt.Errorf("erro ao conectar ao banco AUTH PostgreSQL: %v", err)
	}

	// Configurar pool de conexões para evitar conexões ociosas não fechadas
	db.SetMaxOpenConns(25)                 // Máximo de 25 conexões abertas simultaneamente
	db.SetMaxIdleConns(5)                  // Máximo de 5 conexões ociosas no pool
	db.SetConnMaxLifetime(5 * time.Minute) // Reconectar após 5 minutos para evitar timeouts
	db.SetConnMaxIdleTime(1 * time.Minute) // Fechar conexões ociosas após 1 minuto

	err = db.Ping()
	if err != nil {
		return nil, fmt.Errorf("erro ao pingar banco AUTH PostgreSQL: %v", err)
	}

	logger.LogInfo("Conectado ao banco AUTH PostgreSQL com pool configurado")
	return db, nil
}

// loadInstanceProxies reads the proxies already configured for WhatsApp clients.
func loadInstanceProxies(ctx context.Context, db *gorm.DB, owner string) ([]string, error) {
	var proxies []string
	if err := db.WithContext(ctx).Model(&instance_model.Instance{}).Distinct("proxy").
		Where("proxy <> ? AND proxy <> ?", "", "null").Pluck("proxy", &proxies).Error; err != nil {
		return nil, err
	}
	var pending []string
	err := db.WithContext(ctx).Model(&instance_model.QRCommand{}).Distinct("unlink_proxy").
		Where("client_name = ? AND unlink_due_at IS NOT NULL AND unlink_proxy IS NOT NULL", owner).
		Pluck("unlink_proxy", &pending).Error
	return append(proxies, pending...), err
}

// @title Evolution GO
// @version 1.0
// @description Evolution GO - whatsmeow
func main() {
	flag.Parse()
	if *checkQRHost && (*migrateQRAuthSchema || *migrateQRInstanceSchema) {
		log.Fatal("-check-qr-cutover must run separately from migrations")
	}
	if *migrateQRAuthSchema && *migrateQRInstanceSchema {
		log.Fatal("run the QR schema migrations separately")
	}
	if *initializeQRAuthSQLite && !*migrateQRAuthSchema {
		log.Fatal("-initialize-qr-auth-sqlite requires -migrate-qr-auth-schema")
	}
	if *devMode {
		err := godotenv.Load(".env")
		if err != nil {
			log.Fatal(err)
		}
	}

	postgresAuthDSN := os.Getenv(config_env.POSTGRES_AUTH_DB)
	needsOffline := *migrateQRInstanceSchema || (*migrateQRAuthSchema && postgresAuthDSN == "")
	if needsOffline && !*qrStoreOffline {
		log.Fatal("stop all Evolution Go processes using the target instance database or SQLite file before using -qr-store-offline")
	}
	if *qrStoreOffline && !*migrateQRInstanceSchema && !*migrateQRAuthSchema {
		log.Fatal("-qr-store-offline requires a QR schema migration")
	}

	if *checkQRHost {
		dsn, err := config.UsersDBDSNFromEnv()
		if err != nil {
			log.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := preflightQRCutover(ctx, dsn, postgresAuthDSN, os.Getenv(config_env.CLIENT_NAME)); err != nil {
			log.Fatal(err)
		}
		log.Print("QR cutover database checks passed")
		return
	}

	if *migrateQRAuthSchema {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if err := installQRAuthSchema(ctx, postgresAuthDSN, *initializeQRAuthSQLite); err != nil {
			log.Fatal(err)
		}
		return
	}

	if *migrateQRInstanceSchema {
		dsn, err := config.UsersDBDSNFromEnv()
		if err != nil {
			log.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if err := installQRInstanceSchema(ctx, dsn); err != nil {
			log.Fatal(err)
		}
		return
	}

	cfg := config.Load()
	logger.LogInfo("Starting Evolution GO version %s", version)

	// Retry independently of API requests; no client starts before this succeeds.
	versionCtx, versionCancel := context.WithCancel(context.Background())
	defer versionCancel()

	startTime := time.Now()

	db, err := cfg.CreateUsersDB()
	if err != nil {
		log.Fatal(err)
	}
	exe, err := os.Executable()
	if err != nil {
		log.Fatal(err)
	}
	exPath := filepath.Dir(exe)
	if err := migrate(db); err != nil {
		log.Fatal(err)
	}

	if err := startupQRCheck(func(ctx context.Context) error { return checkQRStartup(ctx, db, cfg, exPath) }); err != nil {
		if errors.Is(err, context.Canceled) {
			return
		}
		log.Fatal(err)
	}

	var conn *amqp.Connection

	if cfg.AmqpUrl != "" {
		logger.LogInfo("Attempting to connect to RabbitMQ...")

		// Create connection with heartbeat to prevent timeouts
		amqpConfig := amqp.Config{
			Heartbeat: 30 * time.Second, // Send heartbeat every 30 seconds
			Locale:    "en_US",
		}

		conn, err = amqp.DialConfig(cfg.AmqpUrl, amqpConfig)
		if err != nil {
			logger.LogError("Failed to connect to RabbitMQ, err: %v", err)
			logger.LogInfo("RabbitMQ producer will be created with reconnection capability")
		} else {
			logger.LogInfo("Successfully connected to RabbitMQ with heartbeat enabled")
			defer func(conn *amqp.Connection) {
				err := conn.Close()
				if err != nil {
					logger.LogError("Failed to close RabbitMQ connection, err: %v", err)
				}
			}(conn)
		}
	} else {
		logger.LogInfo("RabbitMQ URL not configured, skipping RabbitMQ connection")
	}

	authDB, err := initPostgresAuthDB(cfg)
	if err != nil {
		log.Fatal(err)
	}
	if authDB != nil {
		defer authDB.Close()
	}
	sqliteDB, err := initAuthDB(cfg, exPath)
	if err != nil {
		log.Fatal(err)
	}
	if sqliteDB != nil {
		defer sqliteDB.Close()
	}

	// Include instance-specific proxies without exposing their credentials in logs.
	go whatsmeow_service.RetryWAVersionInitialization(versionCtx, cfg, func(ctx context.Context) ([]string, error) {
		return loadInstanceProxies(ctx, db, cfg.ClientName)
	})

	// Initialize core DB + license runtime
	core.SetDB(db)
	if err := core.MigrateDB(); err != nil {
		log.Fatal("Failed to migrate runtime_configs: ", err)
	}
	tier := "evolution-go"
	runtimeCtx := core.InitializeRuntime(tier, version, cfg.GlobalApiKey)

	producers := newEventProducers(cfg, conn, false)
	processCtx, stopProcess := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stopProcess()
	r := setupRouter(processCtx, db, authDB, sqliteDB, cfg, producers, exPath, runtimeCtx)

	core.StartHeartbeat(processCtx, runtimeCtx, startTime)

	srv := &http.Server{
		Addr:    ":" + os.Getenv("SERVER_PORT"),
		Handler: r,
	}

	go func() {
		logger.LogInfo("Iniciando servidor na porta %s", os.Getenv("SERVER_PORT"))
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("server error: %v", err)
		}
	}()

	<-processCtx.Done()
	logger.LogInfo("[SHUTDOWN] Signal received, shutting down...")

	// Stop heartbeat loop
	stopProcess()

	core.Shutdown(runtimeCtx)

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer shutdownCancel()

	if err := srv.Shutdown(shutdownCtx); err != nil {
		logger.LogError("[SHUTDOWN] Server forced to shutdown: %v", err)
	}

	logger.LogInfo("[SHUTDOWN] Server exited")
}
