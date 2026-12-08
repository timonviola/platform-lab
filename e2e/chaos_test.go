package e2e

import (
	"fmt"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/paper-company/e2e/internal/stack"
)

const kubeContext = "kind-paper-company"

// An order committed as redpanda-0 is deleted still reaches
// iceberg.bronze.orders once the broker returns: the outbox row stays pending
// and event-backbone retries until the publish is acknowledged. See
// docs/chaos-redpanda-broker-loss.md for the full timeline.
//
// Disrupts the live cluster, so it runs only with RUN_CHAOS_TESTS=1.
func TestChaosRedpandaBrokerLoss(t *testing.T) {
	if os.Getenv("RUN_CHAOS_TESTS") != "1" {
		t.Skip("chaos tests disrupt the live cluster; opt in with RUN_CHAOS_TESTS=1 (make test-chaos)")
	}
	requireFullStack(t)
	if _, err := exec.LookPath("kubectl"); err != nil {
		t.Skip("kubectl not found on PATH")
	}
	token := agentToken(t)

	// Delete the broker immediately after the write to race the outbox
	// poller's publish against the outage.
	order := createOrder(t, stack.NewOrder{
		Vbeln:     "999999997",
		Material:  "CHAOS-TEST",
		Quantity:  1,
		UnitPrice: 1.0,
		Currency:  "EUR",
	})

	cmd := exec.CommandContext(t.Context(), "kubectl", "--context", kubeContext,
		"-n", "streaming", "delete", "pod", "redpanda-0", "--now")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("kubectl delete pod redpanda-0: %v\n%s", err, out)
	}
	t.Logf("order %s created; redpanda-0 deleted", order.ID)

	sql := fmt.Sprintf("SELECT entity_id FROM iceberg.bronze.orders WHERE entity_id = '%s'", order.ID)
	_, qr := waitForBronzeRows(t, token, sql, 120*time.Second, 5*time.Second)
	if qr.Rows[0][0] != order.ID {
		t.Errorf("entity_id = %v, want %s", qr.Rows[0][0], order.ID)
	}
}
