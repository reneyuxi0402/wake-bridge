import { mkdtempSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { expect, it, vi } from "vitest";
import { WakeBridge } from "../src/core.js";
import { operatorStatus } from "../src/operator-control.js";
import type { TransportContext } from "../src/types.js";

function fixture(incidents = false) {
  let now = Date.parse("2026-12-05T12:00:00Z");
  const calls: TransportContext[] = [];
  const bridge = new WakeBridge({
    instance_id: "host-agent-ack", owner_id: "owner", timezone: "UTC",
    db_path: join(mkdtempSync(join(tmpdir(), "host-agent-ack-")), "db.sqlite"),
    ack_timeout_ms: 1000, endpoint_lease_ms: 100_000,
    default_policy: { id: "default", version: 1, match: {}, delivery: { mode: "immediate" },
      batch: { coalesce_by: "none", window_ms: 0 } },
    ...(incidents ? { incident_attention_channel: "default" } : {}),
  }, { clock: () => new Date(now) });
  bridge.registerTransport({ kind: "host-ack-test", capabilities: { cold_push: true, session_activity_observable: true },
    dispatch: (context) => { calls.push(context); return { accepted: true, transport_kind: "host-ack-test" }; } });
  const endpoint = bridge.registerEndpoint({ host_kind: "host-ack-test", session_ref: "session",
    capabilities: { cold_push: true, session_activity_observable: true },
    routes: [{ kind: "host-ack-test", address: {} }] });
  const binding = bridge.takeover("default", endpoint.id, 0);
  let seq = 0;
  const deliver = async (source = "manual", type = "test.wake") => {
    const emitted = bridge.emit(source, { type, dedupe_key: `item-${++seq}`, resource: { uri: `test://${seq}` } });
    bridge.tick();
    await bridge.dispatchDue();
    const context = calls.find((c) => c.batch.claim_ids.includes(emitted.claim!.id))!;
    bridge.consumeWakeEcho({ attention_channel: "default", endpoint_id: endpoint.id, generation: binding.generation,
      lease_token: endpoint.lease_token!, observation_id: `echo-${seq}`, delivery_nonce: context.delivery_nonce });
    return bridge.getBatch(context.batch.id)!;
  };
  return { bridge, endpoint, binding, calls, deliver, advance: (ms: number) => { now += ms; } };
}

it("exposes overdue host-attested batches without a sweep or mutation, and preserves late ack idempotence", async () => {
  const f = fixture();
  try {
    const batch = await f.deliver();
    f.advance(999);
    expect(operatorStatus(f.bridge).queue.overdue_agent_acks).toEqual([]);
    const before = f.bridge.listReceipts(batch.id);
    f.advance(1);
    expect(operatorStatus(f.bridge)).toMatchObject({ ok: false, health: "needs_attention",
      queue: { overdue_agent_acks: [{ batch_id: batch.id }] } });
    expect(f.bridge.getBatch(batch.id)?.state).toBe("seen");
    expect(f.bridge.listReceipts(batch.id)).toEqual(before);
    const scan = vi.spyOn(f.bridge, "listOverdueAgentAcks");
    await f.bridge.dispatchDue();
    expect(scan).not.toHaveBeenCalled();
    scan.mockRestore();
    expect(f.calls).toHaveLength(1);
    f.bridge.ackBatch(batch.id, f.endpoint.id, f.binding.generation);
    f.bridge.ackBatch(batch.id, f.endpoint.id, f.binding.generation);
    expect(f.bridge.listReceipts(batch.id).filter((r) => r.stage === "agent_seen")).toHaveLength(1);
    expect(operatorStatus(f.bridge).queue.overdue_agent_acks).toEqual([]);
  } finally { f.bridge.close(); }
});

it("alerts once for Core-origin non-incident work, not recursively for its incident, and clears finalized work", async () => {
  const f = fixture(true);
  try {
    const batch = await f.deliver("wakebridge.core", "watch.test");
    f.advance(1000);
    await f.bridge.dispatchDue();
    await f.bridge.dispatchDue();
    const incidents = f.bridge.listEvents({ source: "wakebridge.core" }).filter((e) => e.type === "core.incident");
    expect(incidents).toHaveLength(1);
    expect(incidents[0].metadata).toMatchObject({ reason_code: "agent_ack_timeout", batch_id: batch.id });
    expect(incidents[0].dedupe_key).toBe(`incident:agent_ack_timeout:${batch.id}`);
    expect(f.bridge.listOverdueAgentAcks(true).items).toEqual([]);
    f.bridge.tick();
    await f.bridge.dispatchDue();
    const incidentContext = f.calls.find((c) => c.batch.event_ids.includes(incidents[0].id))!;
    f.bridge.consumeWakeEcho({ attention_channel: "default", endpoint_id: f.endpoint.id, generation: f.binding.generation,
      lease_token: f.endpoint.lease_token!, observation_id: "incident-echo", delivery_nonce: incidentContext.delivery_nonce });
    f.advance(1000);
    await f.bridge.dispatchDue();
    expect(f.bridge.listEvents({ source: "wakebridge.core" }).filter((e) => e.type === "core.incident")).toHaveLength(1);
    expect(operatorStatus(f.bridge).queue.overdue_agent_acks).toHaveLength(2);
    f.bridge.consumeClaim(batch.claim_ids[0], { handled: true });
    expect(operatorStatus(f.bridge).queue.overdue_agent_acks.map((b) => b.batch_id)).not.toContain(batch.id);
  } finally { f.bridge.close(); }
});

it("includes a real inactivity-watch claim in overdue alerting", async () => {
  const f = fixture(true);
  try {
    f.bridge.configureActivityWatch({ attention_channel: "default", enabled: true, idle_after_ms: 60_000 });
    f.bridge.observeActivity({ attention_channel: "default", endpoint_id: f.endpoint.id,
      generation: f.binding.generation, lease_token: f.endpoint.lease_token!, observation_id: "active",
      kind: "activity_settled" });
    f.advance(60_000);
    f.bridge.tick();
    await f.bridge.dispatchDue();
    const context = f.calls[0];
    expect(context).toBeDefined();
    f.bridge.consumeWakeEcho({ attention_channel: "default", endpoint_id: f.endpoint.id, generation: f.binding.generation,
      lease_token: f.endpoint.lease_token!, observation_id: "watch-echo", delivery_nonce: context.delivery_nonce });
    f.advance(1000);
    await f.bridge.dispatchDue();
    expect(f.bridge.listEvents({ source: "wakebridge.core" }).filter((e) => e.type === "core.incident"))
      .toMatchObject([{ metadata: { reason_code: "agent_ack_timeout", batch_id: context.batch.id } }]);
  } finally { f.bridge.close(); }
});
