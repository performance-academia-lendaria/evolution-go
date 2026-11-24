package main

import (
	"context"
	"database/sql"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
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
	"gorm.io/driver/postgres"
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
)

var devMode = flag.Bool("dev", false, "Enable development mode")
var migrateQRAuthSchema = flag.Bool("migrate-qr-auth-schema", false, "Install the QR proof tables in the configured device store and exit")
var migrateQRInstanceSchema = flag.Bool("migrate-qr-instance-schema", false, "Install the QR proof schema and exit after all serving pools on the instance database are drained")
var qrInstancePoolsDrained = flag.Bool("qr-instance-pools-drained", false, "Confirm that all serving pools on the instance database have been drained")
var initializeQRAuthSQLite = flag.Bool("initialize-qr-auth-sqlite", false, "Allow the QR auth migration to create a fresh SQLite device store")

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

func setupRouter(ctx context.Context, db *gorm.DB, authDB *sql.DB, sqliteDB *sql.DB, config *config.Config, conn *amqp.Connection, exPath string, runtimeCtx *core.RuntimeContext) *gin.Engine {
	killChannel := new(runtime_registry.Map[chan bool])
	clientPointer := new(runtime_registry.Map[*whatsmeow.Client])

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
	if config.NatsUrl != "" {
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
		rabbitmqProducer,
		webhookProducer,
		websocketProducer,
		sqliteDB,
		exPath,
		mediaStorage,
		natsProducer,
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

	// CORS middleware — must be before everything else
	r.Use(func(c *gin.Context) {
		c.Writer.Header().Set("Access-Control-Allow-Origin", "*")
		c.Writer.Header().Set("Access-Control-Allow-Credentials", "true")
		c.Writer.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, PATCH, DELETE, OPTIONS")
		c.Writer.Header().Set("Access-Control-Allow-Headers", "Origin, Content-Type, Content-Length, Accept-Encoding, X-CSRF-Token, Authorization, Accept, Cache-Control, X-Requested-With, apikey, ApiKey")
		c.Writer.Header().Set("Access-Control-Expose-Headers", "Content-Length")
		if c.Request.Method == "OPTIONS" {
			c.AbortWithStatus(200)
			return
		}
		c.Next()
	})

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

		websocket_producer.ServeWs(c.Writer, c.Request, instanceId, websocketProducer)
	})

	return r
}

func migrate(db *gorm.DB) error {
	if err := migrateInstanceTables(db, false); err != nil {
		return err
	}
	return db.AutoMigrate(&message_model.Message{}, &label_model.Label{})
}

func migrateInstanceTables(db *gorm.DB, installQRSchema bool) error {
	// Multiple hosts can share the Evolution Go database and start together.
	return db.Transaction(func(tx *gorm.DB) error {
		if installQRSchema {
			timeout := qrauth.PostgresMigrationTimeout(tx.Statement.Context)
			if err := tx.Exec(`SELECT set_config('lock_timeout', ?, true),
				set_config('statement_timeout', ?, true)`, timeout, timeout).Error; err != nil {
				return err
			}
		}
		if err := tx.Exec("SELECT pg_advisory_xact_lock(hashtextextended('qr_instance_commands:migration', 0))").Error; err != nil {
			return err
		}
		if err := tx.AutoMigrate(&instance_model.Instance{}, &instance_model.QRCommand{}); err != nil {
			return err
		}
		if installQRSchema {
			// Older pools cache SELECT * against instances. Apply this only
			// after stopping and draining the replicas that use that layout.
			if err := tx.AutoMigrate(&instance_model.QRInstanceState{}, &instance_model.QRAuthStoreBinding{}, &instance_model.QRDeviceUnlinkJob{}); err != nil {
				return err
			}
		}
		return installPairingCheckpointGuard(tx)
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
}

func installPairingCheckpointGuard(tx *gorm.DB) error {
	var exists bool
	if err := tx.Raw(`SELECT EXISTS (
		SELECT 1 FROM pg_trigger WHERE tgrelid = 'instances'::regclass
		AND tgname = 'instances_clear_stale_pairing_checkpoint' AND (tgtype & 8) = 8 AND NOT tgisinternal)`).Scan(&exists).Error; err != nil || exists {
		return err
	}
	// Old producers write only the JID and cannot verify this proof.
	if err := tx.Exec(`CREATE OR REPLACE FUNCTION clear_stale_pairing_checkpoint() RETURNS trigger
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
		$$`).Error; err != nil {
		return err
	}
	if err := tx.Exec("DROP TRIGGER IF EXISTS instances_clear_stale_pairing_checkpoint ON instances").Error; err != nil {
		return err
	}
	return tx.Exec(`CREATE TRIGGER instances_clear_stale_pairing_checkpoint
		BEFORE UPDATE OF pending_pairing_jid, jid OR DELETE ON instances
		FOR EACH ROW EXECUTE FUNCTION clear_stale_pairing_checkpoint()`).Error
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
		err = qrauth.Migrate(ctx, db, "postgres")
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

func installQRInstanceSchema(ctx context.Context, dsn string) error {
	target, err := pgx.ParseConfig(dsn)
	if err != nil {
		return fmt.Errorf("invalid PostgreSQL instance database configuration")
	}
	connection := stdlib.OpenDB(*target)
	defer connection.Close()
	db, err := gorm.Open(postgres.New(postgres.Config{Conn: connection}), &gorm.Config{DisableAutomaticPing: true})
	if err != nil {
		return err
	}
	return migrateInstanceTables(db.WithContext(ctx), true)
}

func initAuthDB(config *config.Config) (*sql.DB, string, error) {
	if config.PostgresAuthDB != "" {
		return nil, "", nil
	}

	ex, err := os.Executable()
	if err != nil {
		panic(err)
	}
	exPath := filepath.Dir(ex)

	dbDirectory := exPath + "/dbdata"
	_, err = os.Stat(dbDirectory)
	if os.IsNotExist(err) {
		errDir := os.MkdirAll(dbDirectory, 0751)
		if errDir != nil {
			panic("Could not create dbdata directory")
		}
	}

	db, err := sql.Open("sqlite", exPath+"/dbdata/users.db?_pragma=foreign_keys(1)&_busy_timeout=3000")
	if err != nil {
		return nil, "", err
	}

	return db, exPath, nil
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
	if *migrateQRAuthSchema && *migrateQRInstanceSchema {
		log.Fatal("run the QR schema migrations separately")
	}
	if *migrateQRInstanceSchema && !*qrInstancePoolsDrained {
		log.Fatal("drain all serving pools on the instance database before using -migrate-qr-instance-schema with -qr-instance-pools-drained")
	}
	if *qrInstancePoolsDrained && !*migrateQRInstanceSchema {
		log.Fatal("-qr-instance-pools-drained requires -migrate-qr-instance-schema")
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

	if *migrateQRAuthSchema {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if err := installQRAuthSchema(ctx, os.Getenv(config_env.POSTGRES_AUTH_DB), *initializeQRAuthSQLite); err != nil {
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
	// Inicializar PostgreSQL AUTH
	authDB, err := initPostgresAuthDB(cfg)
	if err != nil {
		log.Fatal(err)
	}
	if authDB != nil {
		defer authDB.Close()
	}

	// Manter inicialização do SQLite
	sqliteDB, exPath, err := initAuthDB(cfg)
	if err != nil {
		log.Fatal(err)
	}
	if sqliteDB != nil {
		defer sqliteDB.Close()
	}

	if err := migrate(db); err != nil {
		log.Fatal(err)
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

	// Graceful shutdown with heartbeat and pending device unlink work.
	processCtx, stopProcess := context.WithCancel(context.Background())
	defer stopProcess()
	r := setupRouter(processCtx, db, authDB, sqliteDB, cfg, conn, exPath, runtimeCtx)

	core.StartHeartbeat(processCtx, runtimeCtx, startTime)

	srv := &http.Server{
		Addr:    ":" + os.Getenv("SERVER_PORT"),
		Handler: r,
	}

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		logger.LogInfo("Iniciando servidor na porta %s", os.Getenv("SERVER_PORT"))
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("server error: %v", err)
		}
	}()

	<-quit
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
