import { describe, expect, it } from "vitest";
import { WakeBridge } from "../src/core.js";

function fixture() {
  let now = new Date("2026-12-05T00:00:00.000Z");
  const bridge = new WakeBridge({ instance_id: "i", owner_id: "o", db_path: ":memory:", timezone: "UTC" }, { clock: () => now });
  const registration = { id: "ep-life", host_kind: "test", session_ref: "conv-life", capabilities: { session_activity_observable: true } };
  const first = bridge.registerHostSession(registration, ["life"]);
  bridge.configureActivityWatch({ attention_channel: "life", enabled: true, idle_after_ms: 60_000, mode: "repeat", repeat_after_ms: 60_000 });
  const activity = { attention_channel: "life", endpoint_id: first.endpoint.id, generation: first.bindings[0].generation, lease_token: first.endpoint.lease_token!, observation_id: "baseline", kind: "activity_started" as const };
  bridge.observeActivity(activity);
  return { bridge, registration, first, activity, advance(ms: number) { now = new Date(now.getTime() + ms); } };
}

describe("activity watch host-session continuity", () => {
  it("preserves continuity after close and reopen of the same session", () => {
    const f = fixture();
    try {
      const before = f.bridge.getActivityWatch("life")!;
      f.bridge.revokeEndpoint(f.first.endpoint.id, f.first.endpoint.lease_token!);
      expect(f.bridge.getActivityWatch("life")?.condition_status).toBe("waiting_for_endpoint");
      f.bridge.registerHostSession(f.registration, ["life"]);
      expect(f.bridge.getActivityWatch("life")).toMatchObject({ epoch: before.epoch, last_nonwake_activity_at: before.last_nonwake_activity_at, condition_status: "watching" });
    } finally { f.bridge.close(); }
  });

  it.each(["session", "observer"])("invalidates a baseline when legacy registration overwrites %s", (change) => {
    const f = fixture();
    try {
      const changed = { ...f.registration, capabilities: { ...f.registration.capabilities } };
      if (change === "session") changed.session_ref = "other-session";
      else changed.capabilities.session_activity_observable = false;
      f.bridge.registerEndpoint(changed);
      expect(f.bridge.getActivityWatch("life")?.last_nonwake_activity_at).toBeNull();
      f.bridge.registerHostSession(f.registration, ["life"]);
      expect(f.bridge.getActivityWatch("life")).toMatchObject({ condition_status: "waiting_for_activity", last_nonwake_activity_at: null });
    } finally { f.bridge.close(); }
  });

  it("preserves the same session baseline, clears busy lease and still fences old credentials", () => {
    const f = fixture();
    try {
      const before = f.bridge.getActivityWatch("life")!;
      f.advance(60_000);
      const second = f.bridge.registerHostSession(f.registration, ["life"]);
      expect(second.bindings[0].generation).toBe(f.first.bindings[0].generation + 1);
      expect(second.endpoint.lease_token).not.toBe(f.first.endpoint.lease_token);
      expect(f.bridge.getActivityWatch("life")).toMatchObject({ epoch: before.epoch, last_nonwake_activity_at: before.last_nonwake_activity_at, armed_at: before.armed_at, binding_generation: second.bindings[0].generation, activity_lease_expires_at: null, condition_status: "inactive" });
      expect(() => f.bridge.observeActivity({ ...f.activity, observation_id: "old" })).toThrow();
      expect(() => f.bridge.observeActivity({ ...f.activity, lease_token: second.endpoint.lease_token!, observation_id: "old-generation" })).toThrow(/generation/);
      expect(f.bridge.tick().inactivity_claims_created).toHaveLength(1);
    } finally { f.bridge.close(); }
  });

  it("preserves a fired repeat epoch without duplicating its sequence", () => {
    const f = fixture();
    try {
      f.bridge.observeActivity({ ...f.activity, observation_id: "settled", kind: "activity_settled" });
      f.advance(60_000);
      expect(f.bridge.tick().inactivity_claims_created).toHaveLength(1);
      const before = f.bridge.getActivityWatch("life")!;
      f.bridge.registerHostSession(f.registration, ["life"]);
      expect(f.bridge.getActivityWatch("life")).toMatchObject({ epoch: before.epoch, fired_epoch: before.fired_epoch, sequence: 1, last_triggered_at: before.last_triggered_at, next_due_at: before.next_due_at });
      expect(f.bridge.tick().inactivity_claims_created).toHaveLength(0);
      f.advance(60_000);
      expect(f.bridge.tick().inactivity_claims_created).toHaveLength(1);
      expect(f.bridge.getActivityWatch("life")?.sequence).toBe(2);
    } finally { f.bridge.close(); }
  });

  it.each(["endpoint", "session", "host", "observer"])("resets on changed %s identity/capability", (change) => {
    const f = fixture();
    try {
      const next = { ...f.registration, capabilities: { ...f.registration.capabilities } };
      if (change === "endpoint") next.id = "ep-other";
      if (change === "session") next.session_ref = "conv-other";
      if (change === "host") next.host_kind = "other";
      if (change === "observer") next.capabilities.session_activity_observable = false;
      f.bridge.registerHostSession(next, ["life"]);
      expect(f.bridge.getActivityWatch("life")).toMatchObject({ last_nonwake_activity_at: null, sequence: 0, next_due_at: null });
    } finally { f.bridge.close(); }
  });

  it("does not manufacture a baseline for a previously unarmed watch", () => {
    const f = fixture();
    try {
      f.bridge.configureActivityWatch({ attention_channel: "life", enabled: false, idle_after_ms: 60_000 });
      f.bridge.configureActivityWatch({ attention_channel: "life", enabled: true, idle_after_ms: 60_000 });
      f.bridge.registerHostSession(f.registration, ["life"]);
      expect(f.bridge.getActivityWatch("life")?.condition_status).toBe("waiting_for_activity");
    } finally { f.bridge.close(); }
  });
});
