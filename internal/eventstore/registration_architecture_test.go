package eventstore

import (
	"go/ast"
	"go/parser"
	"go/token"
	"maps"
	"path/filepath"
	"strings"
	"testing"
)

func TestAcceptedRegistrationHasNoWorkflowDependencies(t *testing.T) {
	forbidden := map[string]bool{
		"UserRegistrationStarted": true, "UserRegistrationCompleted": true, "UserRegistrationFailed": true, "UserRegistrationStartedIDField": true, "ScopeUserRegistrationStartedIDField": true,
		"EmailVerificationOTPGenerated": true, "EmailVerificationOTPValidated": true, "EmailVerificationOTPSent": true,
		"StartUserRegistrationCommand": true, "CompleteUserRegistrationCommand": true, "FinalizeUserRegistration": true,
	}
	for _, path := range []string{"../auth/register_user_command_handler.go", "../auth/project.go", "../auth/auth_user_projection_event_handler.go"} {
		file, err := parser.ParseFile(token.NewFileSet(), path, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		ast.Inspect(file, func(node ast.Node) bool {
			if name, ok := node.(*ast.Ident); ok && forbidden[name.Name] {
				t.Errorf("%s depends on workflow symbol %s", path, name.Name)
			}
			return true
		})
	}
}

func TestPasswordDomainHasNoResetWorkflowDependencies(t *testing.T) {
	forbidden := map[string]bool{"PasswordResetAuthorized": true, "PasswordResetCompleted": true, "PasswordResetRequested": true, "DecodePasswordResetAuthorizedEvent": true, "DecodePasswordResetCompletedEvent": true, "DecodePasswordResetRequestedEvent": true}
	for _, path := range []string{"../auth/set_password_command_handler.go", "../auth/change_password_command_handler.go", "../auth/request_account_deletion_command_handler.go"} {
		file, err := parser.ParseFile(token.NewFileSet(), path, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		ast.Inspect(file, func(node ast.Node) bool {
			if name, ok := node.(*ast.Ident); ok && forbidden[name.Name] {
				t.Errorf("%s depends on workflow symbol %s", path, name.Name)
			}
			return true
		})
	}
}

func TestWorkflowReactionsInvokeOnlyTheirOwnCommand(t *testing.T) {
	expected := map[string]string{
		"../auth/registration_execution_event_handler.go":            "RegisterUserCommandHandler",
		"../auth/registration_completion_event_handler.go":           "CompleteUserRegistrationCommandHandler",
		"../auth/password_reset_execution_event_handler.go":          "SetPasswordCommandHandler",
		"../auth/password_reset_completion_event_handler.go":         "CompletePasswordResetCommandHandler",
		"../auth/account_deletion_event_handler.go":                  "DeleteAccountCommandHandler",
		"../auth/account_deletion_completion_event_handler.go":       "CompleteAccountDeletionCommandHandler",
		"../features/announcementchange/completion_event_handler.go": "CompleteAnnouncementChangeCommandHandler",
	}
	for path, command := range expected {
		file, err := parser.ParseFile(token.NewFileSet(), path, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		calls := 0
		ast.Inspect(file, func(node ast.Node) bool {
			if call, ok := node.(*ast.CallExpr); ok {
				if name, ok := call.Fun.(*ast.Ident); ok && strings.HasSuffix(name.Name, "CommandHandler") {
					calls++
					if name.Name != command {
						t.Errorf("%s dispatches %s instead of %s", path, name.Name, command)
					}
				}
			}
			return true
		})
		if calls != 1 {
			t.Errorf("%s has %d command calls; expected exactly one", path, calls)
		}
	}
}

// The record package must not learn how a change was proposed or approved.
func TestAnnouncementRecordHasNoProcessDependencies(t *testing.T) {
	paths, err := filepath.Glob("../features/announcement/*.go")
	if err != nil || len(paths) == 0 {
		t.Fatalf("no announcement files: %v", err)
	}
	for _, path := range paths {
		file, err := parser.ParseFile(token.NewFileSet(), path, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		ast.Inspect(file, func(node ast.Node) bool {
			switch node := node.(type) {
			case *ast.Ident:
				if strings.Contains(node.Name, "AnnouncementChange") {
					t.Errorf("%s depends on process symbol %s", path, node.Name)
				}
			case *ast.BasicLit:
				if strings.Contains(strings.ToLower(node.Value), "announcementchange") {
					t.Errorf("%s names the process layer: %s", path, node.Value)
				}
			}
			return true
		})
	}
}

// Only the completion reaction may report success, because it holds the stored
// record fact. The execution reaction may only report that it was overtaken.
func TestAnnouncementExecutionNeverCompletes(t *testing.T) {
	path := "../features/announcementchange/execution_event_handler.go"
	file, err := parser.ParseFile(token.NewFileSet(), path, nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	calls := map[string]int{}
	ast.Inspect(file, func(node ast.Node) bool {
		if call, ok := node.(*ast.CallExpr); ok {
			name := ""
			switch function := call.Fun.(type) {
			case *ast.Ident:
				name = function.Name
			case *ast.SelectorExpr:
				name = function.Sel.Name
			}
			if strings.HasSuffix(name, "CommandHandler") {
				calls[name]++
			}
		}
		return true
	})
	expected := map[string]int{"DefineAnnouncementCommandHandler": 1, "ReviseAnnouncementCommandHandler": 1, "RetireAnnouncementCommandHandler": 1, "FailAnnouncementChangeCommandHandler": 1}
	if !maps.Equal(calls, expected) {
		t.Fatalf("%s calls %v, want %v", path, calls, expected)
	}
}

func TestDeleteAccountHasNoRequestWorkflowDependencies(t *testing.T) {
	file, err := parser.ParseFile(token.NewFileSet(), "../auth/delete_account_command_handler.go", nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	forbidden := map[string]bool{"AccountDeletionRequested": true, "AccountDeletionCompleted": true, "DecodeAccountDeletionRequestedEvent": true, "DecodeAccountDeletionCompletedEvent": true}
	ast.Inspect(file, func(node ast.Node) bool {
		if name, ok := node.(*ast.Ident); ok && forbidden[name.Name] {
			t.Errorf("domain deletion depends on workflow symbol %s", name.Name)
		}
		return true
	})
}

func TestAuthCommandsDoNotDependOnReadModels(t *testing.T) {
	for _, path := range []string{"../auth/change_password_command_handler.go", "../auth/update_user_name_command_handler.go", "../auth/request_account_deletion_command_handler.go", "../auth/request_password_reset_command_handler.go", "../auth/reset_password_command_handler.go"} {
		file, err := parser.ParseFile(token.NewFileSet(), path, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		forbidden := map[string]bool{"PasswordCredentialReader": true, "AuthUserByIDReader": true, "SubjectPiiKeyPort": true}
		for _, imp := range file.Imports {
			if strings.Contains(imp.Path.Value, "/internal/views") || strings.Contains(imp.Path.Value, "/internal/dbsql") {
				t.Errorf("%s imports read-model dependency %s", path, imp.Path.Value)
			}
		}
		ast.Inspect(file, func(node ast.Node) bool {
			if name, ok := node.(*ast.Ident); ok && forbidden[name.Name] {
				t.Errorf("%s depends on broad port %s", path, name.Name)
			}
			return true
		})
	}
}
