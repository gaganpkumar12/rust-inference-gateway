# Recovery and accounting

## Diagnose uncertain work

Collect the tenant-scoped request ID, physical attempt ID, original period, lane and generation. Consult the base table with strongly consistent reads. The GSI only locates candidates. Read the request's canonical attempt separately from every physical attempt's cost state.

| Durable state | Action |
| --- | --- |
| `reserved` | Let the quote expire or cancel with the guarded admin operation. The cancellation and dispatch transactions race on the same attempt revision. |
| `dispatch_started` or `ambiguous` | Preserve the hold and the slot until the corresponding provider evidence proves cost or termination. Retrying the original HTTP request only reads the durable state. |
| Valid cost evidence, no proof of execution end | Settle cost exactly once and retain the slot. |
| Valid terminal proof, usage unavailable | Release the slot and retain the amount. |
| Usage contract breach | Inspect recorded usage, covered charge and overage. The cell's model fence affects new admissions. Review provenance, deploy a corrected version and use the audited reopen route. |
| No evidence after investigation | A trusted operator can convert a held amount into its assumed maximum with an audit reference. The slot retains its disposition. |

For live Bedrock, inspect the configured CloudWatch delivery, gateway role and attempt metadata using the [Bedrock recovery runbook](bedrock-recovery.md). A log that never arrived cannot establish zero charge or release an execution slot. An operator can record the assumed maximum through its separate audited route.

The manual evidence endpoint is available for stub attempts. A test operator can submit a correlated object under an evidence-scoped operator token:

```json
{
  "correlation": "<attempt UUID>",
  "provider_id": "<provider invocation ID>",
  "ended": true,
  "outcome": {"type":"usage","usage":{"input_tokens":4,"output_tokens":12},"result":null}
}
```

Use `outcome: null` for execution-only evidence. A supported trusted zero-charge observation is `{"type":"proven_zero"}` as the outcome. A repeated matching evidence delivery produces no second accounting delta.

## Worker or AZ failure

1. Preserve the authoritative DynamoDB table and network stub journal. Replace gateways with replicas on the same ledger. Prefer returning a durable request status while dependencies recover.
2. Allow the separate reconciler to sweep overdue entries. Adjust `RECONCILE_OFFSET` and `RECONCILE_STRIDE` together when splitting a cell's frontier among workers. Duplicate sweepers are safe but increase read and transaction costs.
3. Use `make drill-recovery` to reproduce a killed gateway and late settlement locally. Test against DynamoDB in an isolated AWS cell before widening the workload.
4. Compare the count and amounts of reserved and ambiguous attempts with the counter rows. Check owner generation, unresolved slots, evidence age and the provider invocation frontier. Retain RPO and recovery time measurements in the incident manifest.

## Point-in-time restore

1. Set the original cell's gateway desired count to zero, remove its traffic, and wait for task drain and invocation frontier stabilization. Capture the last known complete ledger and restricted provider records.
2. Restore to a new DynamoDB table. Deploy only the isolated reconciler using `restore_table_name`, `admissions_disabled=true`, and `gateway_count=0`. Work through the invocation interval between the restored snapshot and the frozen frontier.
3. Rebuild known settlements against the original period. For dispatches absent from the restored ledger, preserve a separately approved worst-case debit and quarantine the affected lane slots while reconciling. If the missing interval cannot be bounded, leave the lane closed. Keep any expired/reserved work from the restored table behind the generation fence.
4. Prove budgets and slots against independent attempt and provider exports before routing traffic. Archive resolved historical period totals through the admin archive endpoint only after all holds for that period settle.

Application-only reconciliation cannot establish the missing frontier after a restore. The paid restore drill requires the deployed AWS cell and independently captured invocation history.
