package views

func sendValidationOTPSSE(userID string) string {
	return postFormSSE("/register/" + userID + "/send-email-validation-otp")
}
