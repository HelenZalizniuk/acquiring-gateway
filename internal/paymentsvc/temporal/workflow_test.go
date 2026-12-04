package paymenttemporal

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/mock"
	"go.temporal.io/sdk/testsuite"
	"go.uber.org/goleak"
)

func TestMain(m *testing.M) {
	// Temporal SDK test suite spawns internal background workers that settle after suite teardown.
	goleak.VerifyTestMain(m,
		goleak.IgnoreTopFunction("go.temporal.io/sdk/internal.(*poller).doPoll"),
		goleak.IgnoreTopFunction("go.temporal.io/sdk/internal.(*baseWorker).run"),
	)
}

func TestProcessPaymentWorkflow_Success(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()

	var activities *Activities
	input := PaymentWorkflowInput{
		MerchantID:     "merchant-1",
		Amount:         "100.00",
		Currency:       "EUR",
		IdempotencyKey: "idem-ok-1",
	}
	charged := ChargedPayment{
		PaymentID:      "pay-123",
		Status:         "CHARGED",
		MerchantID:     input.MerchantID,
		Amount:         input.Amount,
		Currency:       input.Currency,
		IdempotencyKey: input.IdempotencyKey,
	}
	completed := charged
	completed.Status = "COMPLETED"

	env.OnActivity(activities.ChargePaymentActivity, mock.Anything, input).Return(charged, nil)
	env.OnActivity(activities.SendNotificationActivity, mock.Anything, charged).Return(nil)
	env.OnActivity(activities.CompletePaymentActivity, mock.Anything, charged).Return(completed, nil)

	env.ExecuteWorkflow(ProcessPaymentWorkflow, input)

	if !env.IsWorkflowCompleted() {
		t.Fatal("workflow did not complete")
	}
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("unexpected workflow error: %v", err)
	}

	var res PaymentWorkflowResult
	if err := env.GetWorkflowResult(&res); err != nil {
		t.Fatalf("get workflow result: %v", err)
	}
	if res.Status != "COMPLETED" || res.Compensated {
		t.Fatalf("unexpected result: %+v", res)
	}
}

func TestProcessPaymentWorkflow_CompensatesOnNotifyFailure(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()

	var activities *Activities
	input := PaymentWorkflowInput{
		MerchantID:     "merchant-1",
		Amount:         "100.00",
		Currency:       "EUR",
		IdempotencyKey: "fail-notify-1",
	}
	charged := ChargedPayment{
		PaymentID:      "pay-456",
		Status:         "CHARGED",
		MerchantID:     input.MerchantID,
		Amount:         input.Amount,
		Currency:       input.Currency,
		IdempotencyKey: input.IdempotencyKey,
	}
	compensated := charged
	compensated.Status = "COMPENSATED"

	env.OnActivity(activities.ChargePaymentActivity, mock.Anything, input).Return(charged, nil)
	env.OnActivity(activities.SendNotificationActivity, mock.Anything, charged).Return(errors.New("smtp down"))
	env.OnActivity(activities.CompensateChargeActivity, mock.Anything, charged, mock.Anything).Return(compensated, nil)

	env.ExecuteWorkflow(ProcessPaymentWorkflow, input)

	if !env.IsWorkflowCompleted() {
		t.Fatal("workflow did not complete")
	}
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("unexpected workflow error: %v", err)
	}

	var res PaymentWorkflowResult
	if err := env.GetWorkflowResult(&res); err != nil {
		t.Fatalf("get workflow result: %v", err)
	}
	if !res.Compensated || res.Status != "COMPENSATED" {
		t.Fatalf("expected compensated payment, got: %+v", res)
	}
}
