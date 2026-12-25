package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"slices"
	"strconv"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/OrisunLabs/go-orisun-datastar/internal/auth"
	"github.com/OrisunLabs/go-orisun-datastar/internal/commandclock"
	"github.com/OrisunLabs/go-orisun-datastar/internal/config"
	"github.com/OrisunLabs/go-orisun-datastar/internal/dbsql"
	"github.com/OrisunLabs/go-orisun-datastar/internal/developmentseed"
	"github.com/OrisunLabs/go-orisun-datastar/internal/email"
	"github.com/OrisunLabs/go-orisun-datastar/internal/eventcatalog"
	"github.com/OrisunLabs/go-orisun-datastar/internal/eventstore"
	"github.com/OrisunLabs/go-orisun-datastar/internal/features/announcement"
	"github.com/OrisunLabs/go-orisun-datastar/internal/features/announcementchange"
	"github.com/OrisunLabs/go-orisun-datastar/internal/features/profile"
	"github.com/OrisunLabs/go-orisun-datastar/internal/features/todo"
	"github.com/OrisunLabs/go-orisun-datastar/internal/httpui"
	"github.com/OrisunLabs/go-orisun-datastar/internal/natsbus"
	"github.com/OrisunLabs/go-orisun-datastar/internal/postgres"
	"github.com/OrisunLabs/go-orisun-datastar/internal/protectedpii"
	"github.com/OrisunLabs/go-orisun-datastar/internal/storage"
	"github.com/OrisunLabs/go-orisun-datastar/internal/viewstore"
)

type runOptions struct {
	migrateOnly     bool
	seedOnly        bool
	resetReadModels bool
	reseed          bool
}

// seeds reports whether the run fills the database with demo data and exits.
func (o runOptions) seeds() bool { return o.seedOnly || o.reseed }

type appComponents struct {
	sessionManager      *auth.SessionManager
	authUsers           *auth.AuthUserStore
	authProjection      *auth.PostgreSQLProjectionRepository
	verifications       *auth.VerificationStore
	todoReadModel       *todo.ReadModel
	todoProjection      *todo.PostgreSQLProjectionRepository
	profileReadModel    *profile.ReadModel
	announcements       *announcement.ReadModel
	announcementChanges *announcementchange.ReadModel
	profileProjection   *profile.PostgreSQLProjectionRepository
	emailSender         email.Sender
	profileStorage      profile.ObjectStore
	piiKeys             *auth.SubjectPiiKeyStore
	accountDeletion     *auth.AccountDataDeletionStore
}

type eventHandler interface {
	StartSubscribing(context.Context) error
	StopSubscribing()
}

type eventHandlerFactory struct {
	projection bool
	name       string
	create     func() (eventHandler, error)
}

func main() {
	opts := parseOptions()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	logger := slog.New(slog.NewTextHandler(os.Stdout, nil))
	if err := run(ctx, stop, config.Load(), opts, logger); err != nil {
		logger.Error("run app", "err", err)
		os.Exit(1)
	}
}

func parseOptions() runOptions {
	migrateOnly := flag.Bool("migrate-only", false, "run database migrations and exit")
	seedOnly := flag.Bool("seed-only", false, "run seed tasks and exit")
	resetReadModels := flag.Bool("reset-read-models", false, "reset PostgreSQL read models and event-handler checkpoints")
	reseed := flag.Bool("reseed-development", false, "DELETE all data in the local development database, then migrate and seed it")
	flag.Parse()
	return runOptions{migrateOnly: *migrateOnly, seedOnly: *seedOnly, resetReadModels: *resetReadModels, reseed: *reseed}
}

func run(ctx context.Context, stop context.CancelFunc, cfg config.Config, opts runOptions, logger *slog.Logger) error {
	if err := validateRun(cfg, opts); err != nil {
		return err
	}
	if cfg.DevelopmentCookie {
		release, err := postgres.HoldApplicationLock(ctx, cfg.PostgresURL, opts.reseed)
		if err != nil {
			return fmt.Errorf("lock database: %w", err)
		}
		defer release()
	}
	db, err := postgres.Open(ctx, cfg.PostgresURL)
	if err != nil {
		return fmt.Errorf("open postgres: %w", err)
	}
	defer db.Close()

	if opts.reseed {
		if err := postgres.Reset(ctx, db, os.DirFS("migrations")); err != nil {
			return fmt.Errorf("delete development data: %w", err)
		}
		logger.Info("development data deleted", "database", cfg.PostgresDatabase)
	}
	if err := postgres.Migrate(ctx, db); err != nil {
		return fmt.Errorf("migrate postgres: %w", err)
	}
	if opts.migrateOnly {
		logger.Info("postgres migrations complete")
		return nil
	}
	if opts.resetReadModels {
		if err := resetReadModels(ctx, db); err != nil {
			return fmt.Errorf("reset read models: %w", err)
		}
		logger.Info("read models and event-handler checkpoints reset", "database", cfg.PostgresDatabase)
		return nil
	}

	orisun, err := startEventStore(ctx, cfg)
	if err != nil {
		return err
	}
	defer orisun.Close(context.Background())
	manifest := eventcatalog.Application(cfg.OrisunBoundary)
	events, err := orisun.OpenBoundary(ctx, manifest)
	if err != nil {
		return err
	}
	if _, err := dbsql.New(db).AssignCheckpointsWithoutBoundary(ctx, manifest.Boundary); err != nil {
		return fmt.Errorf("assign event-handler checkpoints to boundary %q: %w", manifest.Boundary, err)
	}

	bus, err := natsbus.FromConn(orisun.NATSConnection())
	if err != nil {
		return fmt.Errorf("borrow embedded orisun nats: %w", err)
	}
	defer bus.Close()

	viewStore := newViewStore(bus, logger)
	components := newAppComponents(db, cfg, logger)
	var seeded developmentseed.Result
	if opts.seeds() {
		seedCtx := ctx
		if opts.reseed {
			seedCtx = commandclock.WithClock(ctx, developmentseed.NewClock(commandclock.Now(ctx)))
		}
		seeded, err = developmentseed.Seed(seedCtx, events, components.piiKeys)
		if err != nil {
			return fmt.Errorf("seed development data: %w", err)
		}
	}
	factories := applicationHandlers(events, eventstore.NewPostgresCheckpointer(db, manifest.Boundary), bus, cfg, components, logger)
	if err := requireDeclaredHandlers(manifest, factories); err != nil {
		return err
	}
	if opts.seeds() {
		factories = projectionFactories(factories)
	}
	handlers, err := startEventHandlers(ctx, factories)
	if err != nil {
		return err
	}
	defer stopEventHandlers(handlers)
	if opts.seeds() {
		readyCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		if err := developmentseed.WaitForProjections(readyCtx, seeded, developmentseed.Readers{Auth: components.authUsers, Profiles: components.profileReadModel, Todos: components.todoReadModel}); err != nil {
			return err
		}
		logger.Info("development seed ready", "version", seeded.Version, "users", len(seeded.Users))
		for _, u := range seeded.Users {
			logger.Info("demo login ready", "email", u.Email)
		}
		return nil
	}

	app := httpui.Server{
		Sessions:               components.sessionManager,
		Accounts:               components.authUsers,
		RegistrationReadiness:  components.authUsers,
		PasswordResetReadiness: components.authUsers,
		PIIKeys:                components.piiKeys,
		Verifications:          components.verifications,
		Todos:                  components.todoReadModel,
		Profiles:               components.profileReadModel,
		Announcements:          components.announcements,
		AnnouncementChanges:    components.announcementChanges,
		EventSaver:             events,
		EventRetriever:         events,
		ProfileStorage:         components.profileStorage,
		Subscriber:             bus,
		ViewStore:              viewStore,
		Development:            cfg.DevelopmentCookie,
		Logger:                 logger,
	}
	return serveHTTP(ctx, stop, cfg.Port, app.Routes(), logger)
}

// validateRun rejects unsafe options before anything connects to a database.
func validateRun(cfg config.Config, opts runOptions) error {
	if opts.seeds() && !cfg.DevelopmentCookie {
		return errors.New("development seeding is disabled in production")
	}
	selected := 0
	for _, option := range []bool{opts.migrateOnly, opts.seedOnly, opts.resetReadModels, opts.reseed} {
		if option {
			selected++
		}
	}
	if selected > 1 {
		return errors.New("choose only one of the maintenance flags")
	}
	if opts.reseed {
		return requireReseedTarget(cfg)
	}
	return nil
}

// requireReseedTarget allows deletion only on this machine, and only when read
// models and events are configured to live in the same database.
func requireReseedTarget(cfg config.Config) error {
	database, err := postgres.RequireLocalDatabase(cfg.PostgresURL)
	if err != nil {
		return fmt.Errorf("refusing to reseed: %w", err)
	}
	if !postgres.IsLocalHost(cfg.PostgresHost) || cfg.PostgresPort != strconv.Itoa(int(database.Port)) || cfg.PostgresDatabase != database.Database {
		return errors.New("refusing to reseed: DATABASE_URL and the POSTGRES_* settings name different databases")
	}
	return nil
}

func resetReadModels(ctx context.Context, db *pgxpool.Pool) error {
	tx, err := db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	queries := dbsql.New(tx)
	if err := queries.ResetReadModelAuthSessions(ctx); err != nil {
		return err
	}
	if err := queries.ResetReadModelAuthAccounts(ctx); err != nil {
		return err
	}
	if err := queries.ResetReadModelAuthVerifications(ctx); err != nil {
		return err
	}
	if err := queries.ResetReadModelProfiles(ctx); err != nil {
		return err
	}
	if err := queries.ResetReadModelTodos(ctx); err != nil {
		return err
	}
	if err := queries.ResetReadModelAnnouncements(ctx); err != nil {
		return err
	}
	if err := queries.ResetReadModelAnnouncementChanges(ctx); err != nil {
		return err
	}
	if err := queries.ResetReadModelAuthUsers(ctx); err != nil {
		return err
	}
	if err := queries.ResetReadModelAuthEventPositions(ctx); err != nil {
		return err
	}
	if err := queries.ResetEventHandlerCheckpoints(ctx); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func startEventStore(ctx context.Context, cfg config.Config) (*eventstore.EmbeddedOrisun, error) {
	store, err := eventstore.StartEmbeddedOrisun(ctx, eventstore.EmbeddedConfig{
		PostgresHost:     cfg.PostgresHost,
		PostgresPort:     cfg.PostgresPort,
		PostgresUser:     cfg.PostgresUser,
		PostgresPassword: cfg.PostgresPassword,
		PostgresDatabase: cfg.PostgresDatabase,
		PostgresSSLMode:  cfg.PostgresSSLMode,
		NATSStoreDir:     eventstore.PollingStoreDir(),
		LogLevel:         "info",
	})
	if err != nil {
		return nil, fmt.Errorf("start embedded orisun: %w", err)
	}
	return store, nil
}

func newViewStore(bus *natsbus.Bus, logger *slog.Logger) viewstore.Store {
	store, err := viewstore.NewNATSStore(bus.Conn(), "go-starter-view-state", 5*time.Minute)
	if err != nil {
		logger.Warn("using in-memory view store fallback", "err", err)
		return viewstore.NewMemoryStore()
	}
	return store
}

func newAppComponents(db *pgxpool.Pool, cfg config.Config, logger *slog.Logger) appComponents {
	authUsers := auth.NewAuthUserStore(db)
	sessionManager := auth.NewSessionManager(db, authUsers, !cfg.DevelopmentCookie)
	verifications := auth.NewVerificationStore(db)
	todoReadModel := todo.NewReadModel(db)
	profileReadModel := profile.NewReadModel(db)
	profileStorage := storage.NewLocalProvider(cfg.UploadDir, cfg.UploadBaseURL)
	piiKeys := auth.NewSubjectPiiKeyStore(db, protectedpii.FromEnv())
	accountDeletion := auth.NewAccountDataDeletionStore(db, profileStorage)

	return appComponents{
		sessionManager:      sessionManager,
		authUsers:           authUsers,
		authProjection:      auth.NewPostgreSQLProjectionRepository(db),
		verifications:       verifications,
		todoReadModel:       todoReadModel,
		todoProjection:      todo.NewPostgreSQLProjectionRepository(db),
		profileReadModel:    profileReadModel,
		announcements:       announcement.NewReadModel(db),
		announcementChanges: announcementchange.NewReadModel(db),
		profileProjection:   profile.NewPostgreSQLProjectionRepository(db),
		emailSender:         email.LogSender{Logger: logger},
		profileStorage:      profileStorage,
		piiKeys:             piiKeys,
		accountDeletion:     accountDeletion,
	}
}

func applicationHandlers(store *eventstore.BoundaryStore, checkpointer eventstore.Checkpointer, bus *natsbus.Bus, cfg config.Config, components appComponents, logger *slog.Logger) []eventHandlerFactory {
	return []eventHandlerFactory{
		{
			name: auth.RegistrationOTPToBeGeneratedEventHandlerName,
			create: func() (eventHandler, error) {
				return auth.NewRegistrationOTPToBeGeneratedEventHandler(store, checkpointer, store, store, logger)
			},
		},
		{name: auth.RegistrationExecutionEventHandlerName, create: func() (eventHandler, error) {
			return auth.NewRegistrationExecutionEventHandler(store, checkpointer, store, store, components.piiKeys, logger)
		}},
		{name: auth.PasswordResetExecutionEventHandlerName, create: func() (eventHandler, error) {
			return auth.NewPasswordResetExecutionEventHandler(store, checkpointer, store, store, logger)
		}},
		{
			name: auth.PasswordResetCompletionEventHandlerName,
			create: func() (eventHandler, error) {
				return auth.NewPasswordResetCompletionEventHandler(store, checkpointer, store, store, logger)
			},
		},
		{
			name: auth.RegistrationCompletionEventHandlerName,
			create: func() (eventHandler, error) {
				return auth.NewRegistrationCompletionEventHandler(store, checkpointer, store, store, logger)
			},
		},
		{
			name: auth.EmailValidationOTPToBeSentEventHandlerName,
			create: func() (eventHandler, error) {
				return auth.NewEmailValidationOTPToBeSentEventHandler(store, checkpointer, store, store, components.emailSender, components.piiKeys, logger)
			},
		},
		{
			name: auth.PasswordResetEmailToBeSentEventHandlerName,
			create: func() (eventHandler, error) {
				return auth.NewPasswordResetEmailToBeSentEventHandler(store, checkpointer, store, store, components.emailSender, cfg.AppURL, components.piiKeys, logger)
			},
		},
		{
			name:       auth.AuthUserProjectionEventHandlerName,
			projection: true,
			create: func() (eventHandler, error) {
				return auth.NewAuthUserProjectionEventHandler(store, checkpointer, components.authProjection, components.piiKeys, authProfileSource(), authUserInvalidator{publisher: bus}, logger)
			},
		},
		{name: auth.AccountDeletionCompletionEventHandlerName, create: func() (eventHandler, error) {
			return auth.NewAccountDeletionCompletionEventHandler(store, checkpointer, store, store, logger)
		}},

		{
			name: auth.AccountDeletionEventHandlerName,
			create: func() (eventHandler, error) {
				return auth.NewAccountDeletionEventHandler(store, checkpointer, store, store, components.accountDeletion, components.piiKeys, logger)
			},
		},
		{
			name:       profile.ProfileReadModelEventHandlerName,
			projection: true,
			create: func() (eventHandler, error) {
				return profile.NewReadModelEventHandler(store, checkpointer, components.profileProjection, bus, components.piiKeys, logger)
			},
		},
		{
			name:       todo.TodoReadModelEventHandlerName,
			projection: true,
			create: func() (eventHandler, error) {
				return todo.NewTodoReadModelEventHandler(store, checkpointer, components.todoProjection, bus, logger)
			},
		},
		{name: announcement.ReadModelEventHandlerName, projection: true, create: func() (eventHandler, error) {
			return announcement.NewReadModelEventHandler(store, checkpointer, components.announcements, bus, logger)
		}},
		{name: announcementchange.ReadModelEventHandlerName, projection: true, create: func() (eventHandler, error) {
			return announcementchange.NewReadModelEventHandler(store, checkpointer, components.announcementChanges, bus, logger)
		}},
		{name: announcementchange.ExecutionEventHandlerName, create: func() (eventHandler, error) {
			return announcementchange.NewExecutionEventHandler(store, checkpointer, store, store, logger)
		}},
		{name: announcementchange.CompletionEventHandlerName, create: func() (eventHandler, error) {
			return announcementchange.NewCompletionEventHandler(store, checkpointer, store, store, logger)
		}},
	}
}

// requireDeclaredHandlers keeps a boundary's manifest and its wiring in step.
func requireDeclaredHandlers(manifest eventstore.Manifest, factories []eventHandlerFactory) error {
	wired := make(map[string]struct{}, len(factories))
	for _, factory := range factories {
		if _, duplicate := wired[factory.name]; duplicate {
			return fmt.Errorf("event handler %q is wired twice", factory.name)
		}
		if !slices.Contains(manifest.EventHandlers, factory.name) {
			return fmt.Errorf("event handler %q is not declared by boundary %q", factory.name, manifest.Boundary)
		}
		wired[factory.name] = struct{}{}
	}
	for _, name := range manifest.EventHandlers {
		if _, ok := wired[name]; !ok {
			return fmt.Errorf("boundary %q declares event handler %q, but nothing starts it", manifest.Boundary, name)
		}
	}
	return nil
}

func startEventHandlers(ctx context.Context, factories []eventHandlerFactory) ([]eventHandler, error) {
	handlers := make([]eventHandler, 0, len(factories))
	for _, factory := range factories {
		handler, err := factory.create()
		if err != nil {
			stopEventHandlers(handlers)
			return nil, fmt.Errorf("create event handler %q: %w", factory.name, err)
		}
		if err := handler.StartSubscribing(ctx); err != nil {
			stopEventHandlers(append(handlers, handler))
			return nil, fmt.Errorf("start event handler %q: %w", factory.name, err)
		}
		handlers = append(handlers, handler)
	}
	return handlers, nil
}

func stopEventHandlers(handlers []eventHandler) {
	for i := len(handlers) - 1; i >= 0; i-- {
		handlers[i].StopSubscribing()
	}
}

func serveHTTP(ctx context.Context, stop context.CancelFunc, port string, handler http.Handler, logger *slog.Logger) error {
	clock := commandclock.ClockOf(ctx)
	server := &http.Server{Addr: ":" + port, Handler: handler, ReadHeaderTimeout: 5 * time.Second,
		BaseContext: func(net.Listener) context.Context { return commandclock.WithClock(context.Background(), clock) }}
	go func() {
		logger.Info("starting server", "addr", "http://localhost:"+port)
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Error("server failed", "err", err)
			stop()
		}
	}()

	<-ctx.Done()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := server.Shutdown(shutdownCtx); err != nil {
		return fmt.Errorf("shutdown server: %w", err)
	}
	return nil
}

// Seed-only runs projections after composing complete public-command histories.
// It does not execute unrelated pending workflows or start an HTTP listener.
func projectionFactories(factories []eventHandlerFactory) []eventHandlerFactory {
	var selected []eventHandlerFactory
	for _, factory := range factories {
		if factory.projection {
			selected = append(selected, factory)
		}
	}
	return selected
}
