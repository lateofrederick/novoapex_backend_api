package handlers

import (
	"encoding/json"
	"os"
	"sort"
	"testing"
)

// TestAuditCustomerQueryPlans measures synthetic, warm-cache database costs.
// Run explicitly with NOVOAPEX_AUDIT_PERF=1. It creates its own disposable
// Postgres/Redis harness and never modifies a configured or production database.
// Timings are descriptive evidence, not assertions or production latency SLOs.
func TestAuditCustomerQueryPlans(t *testing.T) {
	if os.Getenv("NOVOAPEX_AUDIT_PERF") != "1" {
		t.Skip("opt-in synthetic query experiment: NOVOAPEX_AUDIT_PERF=1")
	}
	e := ep_startTest(t)
	target := e.F.Business()
	otherA := e.F.Business()
	otherB := e.F.Business()
	for _, tenant := range []struct {
		id    string
		count int
	}{{target.ID, 50000}, {otherA.ID, 25000}, {otherB.ID, 25000}} {
		if _, err := e.Pool.Exec(t.Context(), `
			INSERT INTO customers
			 (id, business_id, phone, name, acquisition_channel, first_contact_at,
			  last_contact_at, created_at, updated_at)
			SELECT $1 || '-audit-' || i, $1, '+audit-' || i,
			       'Synthetic customer ' || i, 'whatsapp',
			       CURRENT_TIMESTAMP - interval '180 days',
			       CURRENT_TIMESTAMP - ((i * 7919) % 50000) * interval '1 minute',
			       CURRENT_TIMESTAMP - (i % 180) * interval '1 day', CURRENT_TIMESTAMP
			FROM generate_series(1, $2::integer) AS g(i)`, tenant.id, tenant.count); err != nil {
			t.Fatalf("seed synthetic customers: %v", err)
		}
	}
	// Match the generated ListCustomersByBusiness selected columns and order.
	const listing = `SELECT id, business_id, phone, name, acquisition_channel,
		first_contact_at, last_contact_at, created_at, updated_at, marketing_opt_in
		FROM customers WHERE business_id = $1 ORDER BY last_contact_at DESC LIMIT 20`
	queries := []struct {
		name string
		sql  string
	}{
		{"list_first_page", listing + ` OFFSET 0`},
		{"list_deep_offset", listing + ` OFFSET 49980`},
		{"count_total", `SELECT COUNT(*)::bigint FROM customers WHERE business_id = $1`},
		{"count_recent", `SELECT COUNT(*)::bigint FROM customers
			WHERE business_id = $1 AND created_at >= CURRENT_TIMESTAMP - interval '30 days'`},
	}
	for _, phase := range []struct {
		name string
		ddl  string
	}{
		{"current_schema", ""},
		{"contact_index", `CREATE INDEX audit_customers_business_contact ON customers (business_id, last_contact_at DESC)`},
		{"contact_and_created_indexes", `CREATE INDEX audit_customers_business_created ON customers (business_id, created_at)`},
	} {
		if phase.ddl != "" {
			if _, err := e.Pool.Exec(t.Context(), phase.ddl); err != nil {
				t.Fatalf("create temporary candidate index: %v", err)
			}
		}
		if _, err := e.Pool.Exec(t.Context(), `VACUUM ANALYZE customers`); err != nil {
			t.Fatalf("analyze synthetic customers: %v", err)
		}
		for _, query := range queries {
			var samples []auditPlanSample
			for n := 0; n < 6; n++ {
				var raw []byte
				if err := e.Pool.QueryRow(t.Context(), `EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) `+query.sql, target.ID).Scan(&raw); err != nil {
					t.Fatalf("explain %s/%s: %v", phase.name, query.name, err)
				}
				var plan []auditExplain
				if err := json.Unmarshal(raw, &plan); err != nil || len(plan) != 1 {
					t.Fatalf("decode EXPLAIN JSON: %v", err)
				}
				if n == 0 {
					continue // warm-up, then retain five samples
				}
				sample := auditPlanSample{
					ExecutionMS: plan[0].ExecutionMS,
					PlanningMS:  plan[0].PlanningMS,
					SharedHits:  plan[0].Plan.SharedHits,
					SharedReads: plan[0].Plan.SharedReads,
				}
				auditSummarizeNode(plan[0].Plan, &sample)
				samples = append(samples, sample)
			}
			sort.Slice(samples, func(i, j int) bool { return samples[i].ExecutionMS < samples[j].ExecutionMS })
			encoded, err := json.Marshal(samples[len(samples)/2])
			if err != nil {
				t.Fatalf("encode sample: %v", err)
			}
			t.Logf("synthetic rows=100000 tenant_rows=50000 phase=%s query=%s median_of=5 %s", phase.name, query.name, encoded)
		}
	}
}

type auditExplain struct {
	Plan        auditPlanNode `json:"Plan"`
	PlanningMS  float64       `json:"Planning Time"`
	ExecutionMS float64       `json:"Execution Time"`
}

type auditPlanNode struct {
	Node        string          `json:"Node Type"`
	Index       string          `json:"Index Name"`
	Rows        float64         `json:"Actual Rows"`
	Loops       float64         `json:"Actual Loops"`
	Filtered    float64         `json:"Rows Removed by Filter"`
	SharedHits  int             `json:"Shared Hit Blocks"`
	SharedReads int             `json:"Shared Read Blocks"`
	Sort        string          `json:"Sort Method"`
	Children    []auditPlanNode `json:"Plans"`
}

type auditPlanSample struct {
	ExecutionMS float64  `json:"execution_ms"`
	PlanningMS  float64  `json:"planning_ms"`
	SharedHits  int      `json:"shared_hit_blocks"`
	SharedReads int      `json:"shared_read_blocks"`
	ScanRows    float64  `json:"scan_rows"`
	Filtered    float64  `json:"rows_removed_by_filter"`
	Nodes       []string `json:"nodes"`
}

func auditSummarizeNode(node auditPlanNode, sample *auditPlanSample) {
	label := node.Node
	if node.Index != "" {
		label += ":" + node.Index
	}
	if node.Sort != "" {
		label += ":" + node.Sort
	}
	sample.Nodes = append(sample.Nodes, label)
	if len(node.Children) == 0 {
		sample.ScanRows += node.Rows * node.Loops
		sample.Filtered += node.Filtered * node.Loops
	}
	for _, child := range node.Children {
		auditSummarizeNode(child, sample)
	}
}
