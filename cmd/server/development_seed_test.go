package main

import (
	"io"
	"log/slog"
	"slices"
	"testing"

	"github.com/OrisunLabs/go-orisun-datastar/internal/auth"
	"github.com/OrisunLabs/go-orisun-datastar/internal/config"
	"github.com/OrisunLabs/go-orisun-datastar/internal/eventcatalog"
	"github.com/OrisunLabs/go-orisun-datastar/internal/features/announcement"
	"github.com/OrisunLabs/go-orisun-datastar/internal/features/announcementchange"
	"github.com/OrisunLabs/go-orisun-datastar/internal/features/profile"
	"github.com/OrisunLabs/go-orisun-datastar/internal/features/todo"
)

func TestSeedProductionAndMixedFlagsRejectedBeforeDatabaseAccess(t *testing.T) {
	for _, tc := range []struct {
		name    string
		dev     bool
		options runOptions
	}{{"production", false, runOptions{seedOnly: true}}, {"migrate", true, runOptions{seedOnly: true, migrateOnly: true}}, {"reset", true, runOptions{seedOnly: true, resetReadModels: true}},
		{"production reseed", false, runOptions{reseed: true}}, {"reseed and seed", true, runOptions{reseed: true, seedOnly: true}}} {
		t.Run(tc.name, func(t *testing.T) {
			err := run(t.Context(), func() {}, config.Config{DevelopmentCookie: tc.dev}, tc.options, slog.New(slog.NewTextHandler(io.Discard, nil)))
			if err == nil {
				t.Fatal("unsafe seeding flags accepted")
			}
			if !tc.dev && err.Error() != "development seeding is disabled in production" {
				t.Fatal("production guard ran after database access", err)
			}
		})
	}
}
func TestSeedStartsOnlyProjectionFactories(t *testing.T) {
	all := applicationHandlers(nil, nil, nil, config.Config{}, appComponents{}, nil)
	selected := projectionFactories(all)
	if len(selected) != 5 {
		t.Fatal("seed projection inventory changed", len(selected))
	}
	want := map[string]bool{auth.AuthUserProjectionEventHandlerName: true, profile.ProfileReadModelEventHandlerName: true, todo.TodoReadModelEventHandlerName: true, announcement.ReadModelEventHandlerName: true, announcementchange.ReadModelEventHandlerName: true}
	for _, f := range selected {
		if !want[f.name] {
			t.Fatal("seed enabled unrelated workflow", f.name)
		}
	}
	// Normal startup still includes every workflow factory.
	if len(all) <= len(selected) {
		t.Fatal("normal workflow handlers missing")
	}
}

func TestApplicationManifestDeclaresExactlyTheWiredHandlers(t *testing.T) {
	manifest := eventcatalog.Application("app")
	wired := applicationHandlers(nil, nil, nil, config.Config{}, appComponents{}, nil)
	if err := requireDeclaredHandlers(manifest, wired); err != nil {
		t.Fatal(err)
	}
	for name, factories := range map[string][]eventHandlerFactory{
		"missing":    wired[1:],
		"twice":      append(slices.Clone(wired), wired[0]),
		"undeclared": append(slices.Clone(wired), eventHandlerFactory{name: "stray"}),
	} {
		if err := requireDeclaredHandlers(manifest, factories); err == nil {
			t.Errorf("%s handler was accepted", name)
		}
	}
}
