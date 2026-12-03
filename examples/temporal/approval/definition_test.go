package main

import (
	"context"
	"testing"
	"time"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/testsuite"
)

// TestApprovalDefinition exercises both review decisions and the durable timeout.
func TestApprovalDefinition(t *testing.T) {
	for _, tc := range []struct {
		name   string
		signal bool
		value  bool
		want   Outcome
	}{
		{"approved", true, true, Outcome{ExpenseID: "EXP-42", Status: "approved"}},
		{"declined", true, false, Outcome{ExpenseID: "EXP-42", Status: "declined"}},
		{"expired", false, false, Outcome{ExpenseID: "EXP-42", Status: "expired"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var suite testsuite.WorkflowTestSuite
			test := suite.NewTestWorkflowEnvironment()
			test.RegisterActivityWithOptions(func(context.Context, Expense) error {
				return nil
			}, activity.RegisterOptions{Name: requestActivity})
			if tc.signal {
				test.RegisterDelayedCallback(func() {
					test.SignalWorkflow(approvalSignal, Decision{Approved: tc.value})
				}, time.Minute)
			}
			test.ExecuteWorkflow(approveExpense, Expense{ID: "EXP-42"})
			if err := test.GetWorkflowError(); err != nil {
				t.Fatal(err)
			}
			var got Outcome
			if err := test.GetWorkflowResult(&got); err != nil {
				t.Fatal(err)
			}
			if got != tc.want {
				t.Fatalf("outcome = %+v, want %+v", got, tc.want)
			}
		})
	}
}
