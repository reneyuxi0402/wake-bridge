#!/usr/bin/env node
import { execFileSync } from "node:child_process";
import { WakeBridge } from "./core.js";
import { startDaemon } from "./daemon.js";
import { bridgeConfigFromFile, initializeInstance, instanceConfigSecurity, instanceDataSecurity, rotateOwnerCredential } from "./instance-config.js";
import { WakeBridgeMcpServer, runMcpStdio } from "./mcp.js";
import { bootstrapSourceConnector, loadSourceConnectorFile, SourceSupervisor } from "./source-connector.js";
import { startBotlingKnowsConnector } from "./connectors/botlingknows-mcp.js";
import { startGmailConnector } from "./connectors/gmail-http.js";
import { startGroupChatConnector } from "./connectors/group-chat-http.js";
import { CONNECTOR_RUNTIME_STATES, connectorCatalog } from "./connector-catalog.js";
import { DaemonSourceControlClient } from "./source-control-client.js";
import { loadSourceIngestCredentialFile } from "./source-ingress.js";
import { loadPolicyFile } from "./policy-control.js";
import { operatorStatus, retryDeadLetter } from "./operator-control.js";
import { pruneHistory } from "./retention.js";
import { loadOutOfProcessHostFile } from "./out-of-process-host.js";
import {
  backupInstance,
  installService,
  releasePreflight,
  restoreInstance,
  uninstallService,
  upgradeInstance,
} from "./release-lifecycle.js";
import { BATCH_STATES, CLAIM_STATES } from "./types.js";
import type { BatchState, BridgeConfig, ClaimState, EventState } from "./types.js";
import { ABSOLUTE_RFC3339 } from "./validation.js";

type Args = Record<string, string | boolean>;

const KNOWN_COMMANDS = new Set([
  "help", "--help", "init", "owner-token-rotate", "release-preflight", "backup", "upgrade", "restore",
  "service", "doctor", "connector-catalog", "source-validate", "botlingknows-connector", "gmail-connector", "group-chat-connector",
  "daemon", "mcp", "source-bootstrap", "source-once", "policy", "emit", "claim-schedule", "claim-snooze",
  "claim-dismiss", "claim-consume", "endpoint-register", "endpoint-renew", "takeover", "presence-renew", "tick",
  "dispatch", "inspect", "status", "batch-retry", "prune", "events", "claims", "batches", "receipts", "bindings", "endpoints",
]);

const BOOLEAN_OPTIONS = new Set(["help", "apply", "confirm_offline", "unsafe_no_auth"]);
const BRIDGE_OPTIONS = "config db instance_id owner_id timezone admin_token";
// Keep each command's public arguments next to one another. Options not used by
// that command must fail before config loading or opening an Agent Space.
const COMMAND_OPTIONS: Record<string, string> = {
  init: "config db data_dir instance_id owner_id timezone admin_token",
  "owner-token-rotate": "config",
  "release-preflight": "config",
  backup: "config output",
  upgrade: "config backup_output confirm_offline",
  restore: "config backup rollback_output confirm_instance_id confirm_offline",
  "service install": "config port launch_agents_dir logs_dir systemd_user_dir environment_file host_adapters connectors source_credentials",
  "service uninstall": "config launch_agents_dir systemd_user_dir",
  doctor: `${BRIDGE_OPTIONS} host_adapters source_credentials`,
  "connector-catalog": "",
  "source-validate": `${BRIDGE_OPTIONS} connectors`,
  "botlingknows-connector": `${BRIDGE_OPTIONS} host port upstream_url connector_token`,
  "gmail-connector": `${BRIDGE_OPTIONS} host port credentials_dir connector_token`,
  "group-chat-connector": `${BRIDGE_OPTIONS} host port upstream_url upstream_token connector_token`,
  daemon: `${BRIDGE_OPTIONS} host port scheduler_interval_ms unsafe_no_auth connectors source_credentials host_adapters`,
  mcp: BRIDGE_OPTIONS,
  "source-bootstrap": `${BRIDGE_OPTIONS} connectors mode expected_subject_ref expected_binding_fingerprint`,
  "source-once": `${BRIDGE_OPTIONS} connectors`,
  "policy list": BRIDGE_OPTIONS,
  "policy install": `${BRIDGE_OPTIONS} file`,
  "policy test": `${BRIDGE_OPTIONS} source event file`,
  "policy preview": `${BRIDGE_OPTIONS} source event file`,
  emit: `${BRIDGE_OPTIONS} source type dedupe_key resource metadata event occurred_at coalesce_key priority_hint attention_channel_hint payload_preview`,
  "claim-schedule": `${BRIDGE_OPTIONS} resource eligible_after attention_channel reason_code note idempotency_key`,
  "claim-snooze": `${BRIDGE_OPTIONS} until`,
  "claim-dismiss": `${BRIDGE_OPTIONS} reason`,
  "claim-consume": `${BRIDGE_OPTIONS} result`,
  "endpoint-register": `${BRIDGE_OPTIONS} host_kind session_ref id capabilities routes cold_routes`,
  "endpoint-renew": `${BRIDGE_OPTIONS} lease_token lease_ms`,
  takeover: `${BRIDGE_OPTIONS} attention_channel endpoint_id expected_generation`,
  "presence-renew": `${BRIDGE_OPTIONS} attention_channel endpoint_id generation lease_token ttl_ms observed_by observation`,
  tick: BRIDGE_OPTIONS,
  dispatch: BRIDGE_OPTIONS,
  inspect: BRIDGE_OPTIONS,
  status: BRIDGE_OPTIONS,
  "batch-retry": `${BRIDGE_OPTIONS} expected_attempt reason`,
  prune: `${BRIDGE_OPTIONS} older_than_days apply`,
  events: `${BRIDGE_OPTIONS} state source after limit`,
  claims: `${BRIDGE_OPTIONS} state states channel source limit`,
  batches: `${BRIDGE_OPTIONS} state states channel limit`,
  receipts: `${BRIDGE_OPTIONS} limit`,
  bindings: BRIDGE_OPTIONS,
  endpoints: BRIDGE_OPTIONS,
};
const REQUIRED_POSITIONAL = new Set([
  "source-bootstrap", "source-once", "claim-snooze", "claim-dismiss", "claim-consume", "endpoint-renew", "batch-retry",
]);
const EVENT_STATES: EventState[] = ["received", "matched", "suppressed", "batched", "consumed", "expired"];

function parseArgs(values: string[]): { command: string; rest: string[]; options: Args } {
  const command = values[0] || "help";
  const rest: string[] = [];
  const options: Args = Object.create(null);
  for (let index = 1; index < values.length; index += 1) {
    const value = values[index];
    if (value === "--") {
      rest.push(...values.slice(index + 1));
      break;
    }
    if (!value.startsWith("--")) {
      rest.push(value);
      continue;
    }
    const key = value.slice(2).replaceAll("-", "_");
    if (Object.prototype.hasOwnProperty.call(options, key)) throw new Error(`duplicate option: ${value}`);
    const next = values[index + 1];
    if (!BOOLEAN_OPTIONS.has(key) && next !== undefined && !next.startsWith("--")) {
      options[key] = next;
      index += 1;
    } else {
      options[key] = true;
    }
  }
  return { command, rest, options };
}

function validateArgs({ command, rest, options }: ReturnType<typeof parseArgs>): void {
  const hasAction = command === "policy" || command === "service";
  const name = hasAction ? `${command} ${rest[0] ?? ""}` : command;
  if (!Object.prototype.hasOwnProperty.call(COMMAND_OPTIONS, name)) {
    throw new Error(command === "policy" ? "policy requires one of: list, install, test, preview" : "service requires install or uninstall");
  }
  const expectedPositionals = hasAction || REQUIRED_POSITIONAL.has(command) ? 1 : 0;
  if (rest.length > expectedPositionals && !(command === "receipts" && rest.length === 1)) {
    throw new Error(`unexpected positional argument for ${name}: ${rest[expectedPositionals]}`);
  }
  if (REQUIRED_POSITIONAL.has(command) && (rest.length !== 1 || !rest[0])) {
    throw new Error(`${command} requires an explicit ${command.startsWith("source-") ? "SOURCE" : "ID"}`);
  }
  const allowed = new Set(COMMAND_OPTIONS[name].split(" "));
  for (const [key, value] of Object.entries(options)) {
    const flag = `--${key.replaceAll("_", "-")}`;
    if (!allowed.has(key)) throw new Error(`unknown option for ${name}: ${flag}`);
    if (!BOOLEAN_OPTIONS.has(key) && (typeof value !== "string" || value.length === 0)) {
      throw new Error(`${flag} requires a value`);
    }
  }
  if (options.cold_routes !== undefined) throw new Error("--cold-routes has been removed; use --routes");
  if (options.limit !== undefined) {
    const limit = Number(options.limit);
    if (!Number.isSafeInteger(limit) || limit < 1 || limit > 100_000) {
      throw new Error("--limit must be an integer between 1 and 100000");
    }
  }
  if (options.state !== undefined || options.states !== undefined) {
    if (options.state !== undefined && options.states !== undefined) throw new Error("use either --state or --states, not both");
    const states = command === "events" ? EVENT_STATES : command === "claims" ? CLAIM_STATES : BATCH_STATES;
    for (const state of [option(options, "state"), ...(option(options, "states")?.split(",") ?? [])]) {
      if (state !== undefined && !states.some((candidate) => candidate === state)) throw new Error(`invalid ${command} state: ${state}`);
    }
  }
  const after = option(options, "after");
  if (after !== undefined && (!ABSOLUTE_RFC3339.test(after) || Number.isNaN(new Date(after).getTime()))) {
    throw new Error("--after must be an absolute RFC3339 timestamp");
  }
}

function option(options: Args, key: string, fallback?: string): string | undefined {
  const value = options[key];
  return typeof value === "string" ? value : fallback;
}

function jsonOption(options: Args, key: string, fallback: unknown): any {
  const raw = option(options, key);
  if (!raw) return fallback;
  try { return JSON.parse(raw); } catch (error) { throw new Error(`--${key.replaceAll("_", "-")} must be JSON: ${String(error)}`); }
}

function optionalNumber(value: string | undefined, field: string): number | undefined {
  if (value === undefined || value === "") return undefined;
  const parsed = Number(value);
  if (!Number.isFinite(parsed)) throw new Error(`${field} must be a finite number`);
  return parsed;
}

function instanceConfigPath(options: Args): string | undefined {
  return option(options, "config", process.env.WAKEBRIDGE_CONFIG);
}

function mergedConfig(options: Args): BridgeConfig {
  return {
    instance_id: option(options, "instance_id", process.env.WAKEBRIDGE_INSTANCE_ID || "local")!,
    owner_id: option(options, "owner_id", process.env.WAKEBRIDGE_OWNER_ID || "local-owner")!,
    db_path: option(options, "db", process.env.WAKEBRIDGE_DB || "./wake-bridge.sqlite")!,
    timezone: option(options, "timezone", process.env.WAKEBRIDGE_TIMEZONE || "UTC")!,
    admin_token: option(options, "admin_token", process.env.WAKEBRIDGE_ADMIN_TOKEN),
    presence_ttl_ms: optionalNumber(process.env.WAKEBRIDGE_PRESENCE_TTL_MS, "WAKEBRIDGE_PRESENCE_TTL_MS"),
    activity_ttl_ms: optionalNumber(process.env.WAKEBRIDGE_ACTIVITY_TTL_MS, "WAKEBRIDGE_ACTIVITY_TTL_MS"),
    endpoint_lease_ms: optionalNumber(process.env.WAKEBRIDGE_ENDPOINT_LEASE_MS, "WAKEBRIDGE_ENDPOINT_LEASE_MS"),
    ack_timeout_ms: optionalNumber(process.env.WAKEBRIDGE_ACK_TIMEOUT_MS, "WAKEBRIDGE_ACK_TIMEOUT_MS"),
    incident_attention_channel: process.env.WAKEBRIDGE_INCIDENT_ATTENTION_CHANNEL || undefined,
  };
}

function configFrom(options: Args): BridgeConfig {
  const file = instanceConfigPath(options);
  if (!file) return mergedConfig(options);
  const stored = bridgeConfigFromFile(file);
  const explicit = [
    ["instance_id", option(options, "instance_id", process.env.WAKEBRIDGE_INSTANCE_ID), stored.instance_id],
    ["owner_id", option(options, "owner_id", process.env.WAKEBRIDGE_OWNER_ID), stored.owner_id],
    ["db_path", option(options, "db", process.env.WAKEBRIDGE_DB), stored.db_path],
    ["timezone", option(options, "timezone", process.env.WAKEBRIDGE_TIMEZONE), stored.timezone],
    ["admin_token", option(options, "admin_token", process.env.WAKEBRIDGE_ADMIN_TOKEN), stored.admin_token],
  ] as const;
  for (const [field, requested, fixed] of explicit) {
    if (requested !== undefined && requested !== fixed) {
      throw new Error(`${field} cannot override the fixed Agent Space config`);
    }
  }
  return {
    ...stored,
    presence_ttl_ms: optionalNumber(process.env.WAKEBRIDGE_PRESENCE_TTL_MS, "WAKEBRIDGE_PRESENCE_TTL_MS"),
    activity_ttl_ms: optionalNumber(process.env.WAKEBRIDGE_ACTIVITY_TTL_MS, "WAKEBRIDGE_ACTIVITY_TTL_MS"),
    endpoint_lease_ms: optionalNumber(process.env.WAKEBRIDGE_ENDPOINT_LEASE_MS, "WAKEBRIDGE_ENDPOINT_LEASE_MS"),
    ack_timeout_ms: optionalNumber(process.env.WAKEBRIDGE_ACK_TIMEOUT_MS, "WAKEBRIDGE_ACK_TIMEOUT_MS") ?? stored.ack_timeout_ms,
    incident_attention_channel: process.env.WAKEBRIDGE_INCIDENT_ATTENTION_CHANNEL || stored.incident_attention_channel,
  };
}

function openBridge(
  config: ReturnType<typeof configFrom>,
  options: Args,
  recoverDispatchLeases: boolean,
): WakeBridge {
  return new WakeBridge(config, { recoverDispatchLeases });
}

function output(value: unknown): void {
  process.stdout.write(`${JSON.stringify(value, null, 2)}\n`);
}

function help(): void {
  output({
    commands: [
      "emit --source SOURCE --type TYPE --dedupe-key KEY --resource URI [--metadata JSON]",
      "claim-schedule --config PATH (or --db PATH) --resource URI --eligible-after ISO [--attention-channel CHANNEL]",
      "claim-snooze CLAIM_ID --until ISO",
      "claim-dismiss CLAIM_ID [--reason TEXT]",
      "claim-consume CLAIM_ID [--result JSON]",
      "endpoint-register --host-kind KIND --session-ref REF [--routes JSON]",
      "endpoint-renew ENDPOINT_ID --lease-token TOKEN",
      "takeover --attention-channel CHANNEL --endpoint-id ID [--expected-generation N]",
      "presence-renew --attention-channel CHANNEL --endpoint-id ID --generation N --lease-token TOKEN",
      "tick",
      "dispatch",
      "policy list",
      "policy install --file PATH",
      "policy test --source SOURCE --event JSON [--file PATH]",
      "policy preview --source SOURCE --event JSON [--file PATH]",
      "inspect | events | claims | batches | receipts | bindings | endpoints",
      "events [--state STATE] [--source SOURCE] [--after ISO] [--limit N]",
      "claims [--state STATE | --states STATE,STATE] [--channel CHANNEL] [--source SOURCE] [--limit N]",
      "batches [--state STATE | --states STATE,STATE] [--channel CHANNEL] [--limit N]",
      "receipts [BATCH_ID] [--limit N]",
      "status --config PATH (secret-free queue/host/source health; does not recover leases)",
      "batch-retry BATCH_ID --expected-attempt N --reason TEXT (reopens dead-letter only; does not dispatch)",
      "prune --older-than-days N [--apply] (dry run unless --apply; removes finished claims/batches, never events or dedupe keys)",
      "init --data-dir PATH --instance-id ID --owner-id OWNER [--timezone ZONE]",
      "owner-token-rotate --config PATH (atomically replaces the stored owner credential)",
      "release-preflight [--config PATH]",
      "backup --config PATH --output DIRECTORY",
      "upgrade --config PATH --backup-output DIRECTORY --confirm-offline",
      "restore --config PATH --backup DIRECTORY --rollback-output DIRECTORY --confirm-instance-id ID --confirm-offline",
      "service install --config PATH [--port N] [--launch-agents-dir DIRECTORY] [--logs-dir DIRECTORY] [--systemd-user-dir DIRECTORY] [--environment-file PATH] [--host-adapters PATH] [--connectors PATH] [--source-credentials PATH]",
      "service uninstall --config PATH [--launch-agents-dir DIRECTORY] [--systemd-user-dir DIRECTORY]",
      "daemon --config PATH --port 4311 [--host 127.0.0.1] [--source-credentials PATH] [--host-adapters PATH]",
      "daemon --unsafe-no-auth --host 127.0.0.1 (explicit development mode only)",
      "doctor --config PATH [--host-adapters PATH] [--source-credentials PATH]",
      "connector-catalog (lists available/planned connectors; all default disabled)",
      "source-validate --connectors PATH",
      "source-once SOURCE --connectors PATH",
      "source-bootstrap SOURCE --mode from-now --connectors PATH --expected-subject-ref REF --expected-binding-fingerprint sha256:...",
      "botlingknows-connector --port 4391 (requires env-only upstream URL, subject ref, and connector token)",
      "gmail-connector --port 4393 (requires env-only OAuth credential directory and connector token)",
      "group-chat-connector --port 4392 (requires env-only Group Chat URL, service token, and connector token)",
      "mcp (stdio JSON-RPC; use WAKEBRIDGE_DB/WAKEBRIDGE_INSTANCE_ID/WAKEBRIDGE_OWNER_ID)",
    ],
  });
}

async function main(): Promise<void> {
  const parsed = parseArgs(process.argv.slice(2));
  if (!KNOWN_COMMANDS.has(parsed.command)) throw new Error(`unknown command: ${parsed.command}`);
  if (parsed.command === "help" || parsed.command === "--help" || parsed.options.help === true) {
    help();
    return;
  }
  validateArgs(parsed);
  if (parsed.command === "claim-schedule" && !instanceConfigPath(parsed.options) && !option(parsed.options, "db", process.env.WAKEBRIDGE_DB)) {
    throw new Error("claim-schedule requires an explicit target: --config or --db (or WAKEBRIDGE_CONFIG / WAKEBRIDGE_DB)");
  }
  if (parsed.command === "init") {
    if (Object.prototype.hasOwnProperty.call(parsed.options, "admin_token")) {
      throw new Error("init generates the owner credential; --admin-token is not accepted");
    }
    const dataDir = option(parsed.options, "data_dir", process.env.WAKEBRIDGE_DATA_DIR);
    const instanceId = option(parsed.options, "instance_id", process.env.WAKEBRIDGE_INSTANCE_ID);
    const ownerId = option(parsed.options, "owner_id", process.env.WAKEBRIDGE_OWNER_ID);
    if (!dataDir || !instanceId || !ownerId) throw new Error("init requires --data-dir, --instance-id, and --owner-id");
    const initialized = initializeInstance({
      data_dir: dataDir,
      instance_id: instanceId,
      owner_id: ownerId,
      timezone: option(parsed.options, "timezone", process.env.WAKEBRIDGE_TIMEZONE || "UTC"),
      db_path: option(parsed.options, "db"),
      config_path: instanceConfigPath(parsed.options),
    });
    output({
      ok: true,
      instance_id: initialized.config.instance_id,
      owner_id: initialized.config.owner_id,
      db_path: initialized.config.db_path,
      config_path: initialized.config_path,
      credential: "stored_in_private_config",
    });
    return;
  }
  if (parsed.command === "owner-token-rotate") {
    const path = instanceConfigPath(parsed.options);
    if (!path) throw new Error("owner-token-rotate requires --config");
    if (process.env.WAKEBRIDGE_ADMIN_TOKEN) {
      throw new Error("unset WAKEBRIDGE_ADMIN_TOKEN before rotating the config-backed owner credential");
    }
    output({ ok: true, ...rotateOwnerCredential(path), credential: "stored_in_private_config" });
    return;
  }
  if (parsed.command === "release-preflight") {
    const result = releasePreflight(instanceConfigPath(parsed.options));
    output(result);
    if (!result.ok) process.exitCode = 2;
    return;
  }
  if (parsed.command === "backup") {
    const configPath = instanceConfigPath(parsed.options);
    const destination = option(parsed.options, "output");
    if (!configPath || !destination) throw new Error("backup requires --config and --output");
    output({ ok: true, backup: backupInstance(configPath, destination) });
    return;
  }
  if (parsed.command === "upgrade") {
    const configPath = instanceConfigPath(parsed.options);
    const destination = option(parsed.options, "backup_output");
    if (!configPath || !destination) throw new Error("upgrade requires --config and --backup-output");
    output({ ok: true, ...upgradeInstance(configPath, destination, parsed.options.confirm_offline === true) });
    return;
  }
  if (parsed.command === "restore") {
    const configPath = instanceConfigPath(parsed.options);
    const backupDirectory = option(parsed.options, "backup");
    const rollbackOutput = option(parsed.options, "rollback_output");
    const confirmInstanceId = option(parsed.options, "confirm_instance_id");
    if (!configPath || !backupDirectory || !rollbackOutput || !confirmInstanceId) {
      throw new Error("restore requires --config, --backup, --rollback-output, and --confirm-instance-id");
    }
    output({ ok: true, ...restoreInstance({
      config_path: configPath,
      backup_directory: backupDirectory,
      rollback_output: rollbackOutput,
      confirm_instance_id: confirmInstanceId,
      confirm_offline: parsed.options.confirm_offline === true,
    }) });
    return;
  }
  if (parsed.command === "service") {
    const action = parsed.rest[0];
    const configPath = instanceConfigPath(parsed.options);
    if (!configPath) throw new Error("service requires --config");
    if (action === "install") {
      output({ ok: true, service: installService({
        config_path: configPath,
        launch_agents_directory: option(parsed.options, "launch_agents_dir"),
        logs_directory: option(parsed.options, "logs_dir"),
        systemd_user_directory: option(parsed.options, "systemd_user_dir"),
        environment_file: option(parsed.options, "environment_file"),
        host_adapters_path: option(parsed.options, "host_adapters"),
        source_connectors_path: option(parsed.options, "connectors"),
        source_credentials_path: option(parsed.options, "source_credentials"),
        port: optionalNumber(option(parsed.options, "port"), "--port"),
      }) });
      return;
    }
    if (action === "uninstall") {
      output({ ok: true, service: uninstallService({
        config_path: configPath,
        launch_agents_directory: option(parsed.options, "launch_agents_dir"),
        systemd_user_directory: option(parsed.options, "systemd_user_dir"),
      }) });
      return;
    }
    throw new Error("service requires install or uninstall");
  }
  if (parsed.command === "doctor") {
    let config: BridgeConfig;
    let configLoadError: string | null = null;
    try {
      config = configFrom(parsed.options);
    } catch (error) {
      configLoadError = error instanceof Error ? error.message : String(error);
      config = mergedConfig({ ...parsed.options, config: false });
    }
    let installedSqlite: string | null = null;
    try {
      installedSqlite = execFileSync("sqlite3", ["--version"], { encoding: "utf8", timeout: 5_000 }).trim();
    } catch {
      // Runtime readiness is reported below.
    }
    const fileSecurity = instanceConfigSecurity(instanceConfigPath(parsed.options));
    const dataSecurity = instanceDataSecurity(config.db_path);
    const adminReady = typeof config.admin_token === "string" && config.admin_token.length >= 32;
    const sourceCredentialPath = option(parsed.options, "source_credentials", process.env.WAKEBRIDGE_SOURCE_CREDENTIALS_FILE);
    const release = releasePreflight(instanceConfigPath(parsed.options));
    let sourceCredentialCount = 0;
    let sourceCredentialError: string | null = null;
    if (sourceCredentialPath) {
      try {
        sourceCredentialCount = loadSourceIngestCredentialFile(sourceCredentialPath).length;
      } catch (error) {
        sourceCredentialError = error instanceof Error ? error.message : String(error);
      }
    }
    const hostAdapterPath = option(parsed.options, "host_adapters", process.env.WAKEBRIDGE_HOST_ADAPTERS_FILE);
    let externalHostAdapters: Array<{ adapter_kind: string; adapter_version: string; host_kinds: string[]; support_tier: string }> = [];
    let externalHostError: string | null = null;
    if (hostAdapterPath) {
      try {
        externalHostAdapters = loadOutOfProcessHostFile(hostAdapterPath).adapters.map((adapter) => ({
          adapter_kind: adapter.manifest.adapter_kind,
          adapter_version: adapter.manifest.adapter_version,
          host_kinds: [...adapter.manifest.host_kinds],
          support_tier: adapter.manifest.support_tier,
        }));
      } catch (error) {
        externalHostError = error instanceof Error ? error.message : String(error);
      }
    }
    const ok = release.ok && Boolean(installedSqlite) && adminReady && fileSecurity.ready && dataSecurity.ready
      && configLoadError === null && sourceCredentialError === null && externalHostError === null;
    output({
      ok,
      release,
      runtime: { sqlite3: { available: Boolean(installedSqlite), installed_version: installedSqlite } },
      security: {
        owner_api_authenticated: adminReady,
        config_load_error: configLoadError,
        config_file: fileSecurity,
        database: dataSecurity,
        source_ingress: {
          configured: Boolean(sourceCredentialPath),
          credential_count: sourceCredentialCount,
          error: sourceCredentialError,
        },
      },
      hosts: {
        contract: {
          protocol: "out_of_process_loopback_v1",
          product_hosts_bundled: true,
          responsibility: "session start/resume and envelope injection belong to the configured Host Adapter",
          receipt_rule: "transport acceptance is not agent start, seen, or consumed",
        },
        configured_adapters: {
          configured: Boolean(hostAdapterPath),
          adapter_count: externalHostAdapters.length,
          adapters: externalHostAdapters,
          error: externalHostError,
        },
      },
    });
    if (!ok) process.exitCode = 2;
    return;
  }
  if (parsed.command === "connector-catalog") {
    output({ schema_version: 1, runtime_states: CONNECTOR_RUNTIME_STATES, connectors: connectorCatalog() });
    return;
  }
  const config = configFrom(parsed.options);
  if (parsed.command === "source-validate") {
    const path = option(parsed.options, "connectors", process.env.WAKEBRIDGE_SOURCE_CONNECTORS_FILE);
    if (!path) throw new Error("--connectors is required");
    const sources = loadSourceConnectorFile(path);
    output({
      ok: true,
      sources,
      enabled_semantics: {
        omitted_defaults_to: true,
        scope: "configuration_initial_value",
        runtime_control: "persisted enable/disable overrides this initial value",
      },
    });
    return;
  }
  if (parsed.command === "botlingknows-connector") {
    if (Object.prototype.hasOwnProperty.call(parsed.options, "upstream_url")
      || Object.prototype.hasOwnProperty.call(parsed.options, "connector_token")) {
      throw new Error("connector secrets must be supplied through the environment");
    }
    const upstreamUrl = process.env.BOTLINGKNOWS_MCP_URL;
    const connectorToken = process.env.WAKEBRIDGE_CONNECTOR_TOKEN;
    const subjectRef = process.env.BOTLINGKNOWS_SUBJECT_REF;
    if (!upstreamUrl || !connectorToken || !subjectRef) {
      throw new Error("BOTLINGKNOWS_MCP_URL, BOTLINGKNOWS_SUBJECT_REF, and WAKEBRIDGE_CONNECTOR_TOKEN are required");
    }
    const connector = await startBotlingKnowsConnector({
      upstream_url: upstreamUrl,
      connector_token: connectorToken,
      subject_ref: subjectRef,
      host: option(parsed.options, "host", "127.0.0.1"),
      port: Number(option(parsed.options, "port", "4391")),
    });
    output({ ok: true, source: "botlingknows", address: connector.address });
    const close = async () => connector.close();
    process.once("SIGINT", () => { void close().finally(() => process.exit(0)); });
    process.once("SIGTERM", () => { void close().finally(() => process.exit(0)); });
    await new Promise<void>(() => undefined);
    return;
  }
  if (parsed.command === "gmail-connector") {
    if (
      Object.prototype.hasOwnProperty.call(parsed.options, "credentials_dir")
      || Object.prototype.hasOwnProperty.call(parsed.options, "connector_token")
    ) {
      throw new Error("connector credentials and tokens must be supplied through the environment");
    }
    const credentialsDir = process.env.GMAIL_CREDENTIALS_DIR;
    const connectorToken = process.env.WAKEBRIDGE_CONNECTOR_TOKEN;
    if (!credentialsDir || !connectorToken) {
      throw new Error("GMAIL_CREDENTIALS_DIR and WAKEBRIDGE_CONNECTOR_TOKEN are required");
    }
    const connector = await startGmailConnector({
      credentials_dir: credentialsDir,
      connector_token: connectorToken,
      attention_channel: process.env.GMAIL_ATTENTION_CHANNEL || "life",
      host: option(parsed.options, "host", "127.0.0.1"),
      port: Number(option(parsed.options, "port", "4393")),
    });
    output({ ok: true, source: "gmail", address: connector.address });
    const close = async () => connector.close();
    process.once("SIGINT", () => { void close().finally(() => process.exit(0)); });
    process.once("SIGTERM", () => { void close().finally(() => process.exit(0)); });
    await new Promise<void>(() => undefined);
    return;
  }
  if (parsed.command === "group-chat-connector") {
    if (
      Object.prototype.hasOwnProperty.call(parsed.options, "upstream_url") ||
      Object.prototype.hasOwnProperty.call(parsed.options, "upstream_token") ||
      Object.prototype.hasOwnProperty.call(parsed.options, "connector_token")
    ) {
      throw new Error("connector secrets and upstream identity must be supplied through the environment");
    }
    const upstreamUrl = process.env.GROUP_CHAT_BASE_URL;
    const upstreamToken = process.env.GROUP_CHAT_SERVICE_TOKEN;
    const connectorToken = process.env.WAKEBRIDGE_CONNECTOR_TOKEN;
    if (!upstreamUrl || !upstreamToken || !connectorToken) {
      throw new Error(
        "GROUP_CHAT_BASE_URL, GROUP_CHAT_SERVICE_TOKEN, and WAKEBRIDGE_CONNECTOR_TOKEN are required",
      );
    }
    const connector = await startGroupChatConnector({
      upstream_url: upstreamUrl,
      upstream_token: upstreamToken,
      connector_token: connectorToken,
      host: option(parsed.options, "host", "127.0.0.1"),
      port: Number(option(parsed.options, "port", "4392")),
    });
    output({ ok: true, source: "group_chat", address: connector.address });
    const close = async () => connector.close();
    process.once("SIGINT", () => { void close().finally(() => process.exit(0)); });
    process.once("SIGTERM", () => { void close().finally(() => process.exit(0)); });
    await new Promise<void>(() => undefined);
    return;
  }
  if (parsed.command === "daemon") {
    if (Object.prototype.hasOwnProperty.call(parsed.options, "admin_token")) {
      throw new Error("daemon owner credentials must come from --config or WAKEBRIDGE_ADMIN_TOKEN, never command arguments");
    }
    const unsafeNoAuth = parsed.options.unsafe_no_auth === true;
    if (!config.admin_token && !unsafeNoAuth) {
      throw new Error("daemon requires an owner credential from --config or WAKEBRIDGE_ADMIN_TOKEN; --unsafe-no-auth is loopback development only");
    }
    const connectorPath = option(parsed.options, "connectors", process.env.WAKEBRIDGE_SOURCE_CONNECTORS_FILE);
    const sourceConnectors = connectorPath ? loadSourceConnectorFile(connectorPath) : [];
    const sourceCredentialPath = option(parsed.options, "source_credentials", process.env.WAKEBRIDGE_SOURCE_CREDENTIALS_FILE);
    const sourceCredentials = sourceCredentialPath ? loadSourceIngestCredentialFile(sourceCredentialPath) : [];
    const hostAdapterPath = option(parsed.options, "host_adapters", process.env.WAKEBRIDGE_HOST_ADAPTERS_FILE);
    const externalHosts = hostAdapterPath ? loadOutOfProcessHostFile(hostAdapterPath) : { adapters: [], credentials: [] };
    const bridge = openBridge(config, parsed.options, true);
    const daemon = await startDaemon(config, {
      bridge,
      host: option(parsed.options, "host", "127.0.0.1"),
      port: Number(option(parsed.options, "port", "4311")),
      scheduler_interval_ms: Number(option(parsed.options, "scheduler_interval_ms", "1000")),
      unsafe_no_auth: unsafeNoAuth,
      host_adapters: externalHosts.adapters,
      host_credentials: externalHosts.credentials,
      source_connectors: sourceConnectors,
      source_credentials: sourceCredentials,
    });
    output({ ok: true, address: daemon.address, instance_id: config.instance_id, owner_id: config.owner_id });
    const close = async () => { await daemon.close(); daemon.bridge.close(); };
    process.once("SIGINT", () => { void close().finally(() => process.exit(0)); });
    process.once("SIGTERM", () => { void close().finally(() => process.exit(0)); });
    await new Promise<void>(() => undefined);
    return;
  }
  if (parsed.command === "mcp") {
    // MCP is an agent-facing control plane sharing the daemon's DB. Opening
    // it during a long wake turn must never reclaim the daemon's live lease.
    const bridge = openBridge(config, parsed.options, false);
    try {
      const sourceControl = config.admin_token
        ? new DaemonSourceControlClient(process.env.WAKEBRIDGE_DAEMON_URL || "http://127.0.0.1:4311", config.admin_token)
        : undefined;
      await runMcpStdio(new WakeBridgeMcpServer({ bridge, source_control: sourceControl }));
    } finally {
      bridge.close();
    }
    return;
  }
  // The daemon and an explicit `dispatch` invocation are dispatcher owners.
  // Inspect/schedule/ack/consume CLI processes must not recover their leases.
  const bridge = openBridge(config, parsed.options, parsed.command === "dispatch");
  try {
    switch (parsed.command) {
      case "source-bootstrap": {
        const path = option(parsed.options, "connectors", process.env.WAKEBRIDGE_SOURCE_CONNECTORS_FILE);
        const source = parsed.rest[0];
        const mode = option(parsed.options, "mode");
        const expectedSubjectRef = option(parsed.options, "expected_subject_ref");
        const expectedBindingFingerprint = option(parsed.options, "expected_binding_fingerprint");
        if (!path || !source || mode !== "from-now" || !expectedSubjectRef || !expectedBindingFingerprint) {
          throw new Error("source-bootstrap requires SOURCE, --mode from-now, --connectors, --expected-subject-ref, and --expected-binding-fingerprint");
        }
        const config = loadSourceConnectorFile(path).find((item) => item.id === source);
        if (!config) throw new Error(`source connector ${source} is not configured`);
        output({ checkpoint: await bootstrapSourceConnector(bridge, config, "from-now", process.env, fetch, {
          subject_ref: expectedSubjectRef,
          binding_fingerprint: expectedBindingFingerprint,
        }) });
        break;
      }
      case "source-once": {
        const path = option(parsed.options, "connectors", process.env.WAKEBRIDGE_SOURCE_CONNECTORS_FILE);
        const source = parsed.rest[0];
        if (!path || !source) throw new Error("source-once requires SOURCE and --connectors");
        const supervisor = new SourceSupervisor(bridge, loadSourceConnectorFile(path));
        const status = await supervisor.runOnce(source);
        output(status);
        if (status.state !== "healthy") process.exitCode = 2;
        await supervisor.stop();
        break;
      }
      case "policy": {
        const action = parsed.rest[0];
        if (action === "list") {
          output({ policies: bridge.listPolicies(), active: bridge.listActivePolicies(), status: bridge.listPolicyStatuses() });
          break;
        }
        const filePath = option(parsed.options, "file");
        if (action === "install") {
          if (!filePath) throw new Error("policy install requires --file");
          const file = loadPolicyFile(filePath);
          bridge.installPolicies(file.policies);
          output({ ok: true, installed: file.policies.map((policy) => ({ id: policy.id, version: policy.version })), active: bridge.listActivePolicies(), status: bridge.listPolicyStatuses() });
          break;
        }
        if (action === "test" || action === "preview") {
          const source = option(parsed.options, "source");
          const event = jsonOption(parsed.options, "event", undefined);
          if (!source || !event || typeof event !== "object" || Array.isArray(event)) {
            throw new Error(`policy ${action} requires --source and an object --event JSON value`);
          }
          const candidates = filePath ? loadPolicyFile(filePath).policies : undefined;
          output(action === "test"
            ? bridge.testPolicy(source, event, candidates)
            : bridge.previewPolicy(source, event, candidates));
          break;
        }
        throw new Error("policy requires one of: list, install, test, preview");
      }
      case "emit": {
        const resource = option(parsed.options, "resource");
        if (!resource) throw new Error("--resource is required");
        const event = jsonOption(parsed.options, "event", {
          type: option(parsed.options, "type", "event"),
          occurred_at: option(parsed.options, "occurred_at"),
          dedupe_key: option(parsed.options, "dedupe_key", `cli:${Date.now()}`),
          coalesce_key: option(parsed.options, "coalesce_key"),
          priority_hint: option(parsed.options, "priority_hint", "normal"),
          attention_channel_hint: option(parsed.options, "attention_channel_hint", "default"),
          resource: { uri: resource },
          metadata: jsonOption(parsed.options, "metadata", {}),
          payload_preview: option(parsed.options, "payload_preview"),
        });
        output(bridge.emitEvent(option(parsed.options, "source", "manual")!, event));
        break;
      }
      case "claim-schedule": {
        const resource = option(parsed.options, "resource");
        const eligible = option(parsed.options, "eligible_after");
        if (!resource || !eligible) throw new Error("--resource and --eligible-after are required");
        output(bridge.scheduleClaim({ resource: { uri: resource }, eligible_after: eligible, attention_channel: option(parsed.options, "attention_channel"), reason_code: option(parsed.options, "reason_code"), note: option(parsed.options, "note"), idempotency_key: option(parsed.options, "idempotency_key") }));
        break;
      }
      case "claim-snooze":
        output(bridge.snoozeClaim(parsed.rest[0], option(parsed.options, "until")!));
        break;
      case "claim-dismiss":
        output(bridge.dismissClaim(parsed.rest[0], option(parsed.options, "reason", "dismissed")));
        break;
      case "claim-consume":
        output(bridge.consumeClaim(parsed.rest[0], jsonOption(parsed.options, "result", null)));
        break;
      case "endpoint-register":
        {
          const hostKind = option(parsed.options, "host_kind", "mock")!;
          const routes = option(parsed.options, "routes");
          const parsedRoutes = routes === undefined ? undefined : jsonOption(parsed.options, "routes", undefined);
          output(bridge.registerEndpoint({ id: option(parsed.options, "id"), host_kind: hostKind, session_ref: option(parsed.options, "session_ref", "cli")!, capabilities: jsonOption(parsed.options, "capabilities", undefined), routes: parsedRoutes }));
        }
        break;
      case "endpoint-renew":
        output(bridge.renewEndpoint(parsed.rest[0], option(parsed.options, "lease_token")!, Number(option(parsed.options, "lease_ms", "3600000"))));
        break;
      case "takeover":
        output(bridge.takeover(option(parsed.options, "attention_channel", "default")!, option(parsed.options, "endpoint_id")!, option(parsed.options, "expected_generation") == null ? undefined : Number(option(parsed.options, "expected_generation"))));
        break;
      case "presence-renew":
        output(bridge.renewPresence({ attention_channel: option(parsed.options, "attention_channel", "default")!, endpoint_id: option(parsed.options, "endpoint_id")!, generation: Number(option(parsed.options, "generation", "1")), lease_token: option(parsed.options, "lease_token"), ttl_ms: Number(option(parsed.options, "ttl_ms", "1200000")), observed_by: option(parsed.options, "observed_by", "cli")!, observation: option(parsed.options, "observation", "user_message_accepted") }));
        break;
      case "tick":
        output(bridge.tick());
        break;
      case "dispatch":
        output(await bridge.dispatchDue());
        break;
      case "inspect":
        output(bridge.inspect());
        break;
      case "status": {
        const status = operatorStatus(bridge);
        output(status);
        if (status.attention_required) process.exitCode = 2;
        break;
      }
      case "batch-retry": {
        const batchId = parsed.rest[0];
        const expectedAttempt = Number(option(parsed.options, "expected_attempt"));
        const reason = option(parsed.options, "reason");
        if (!batchId || !Number.isSafeInteger(expectedAttempt) || expectedAttempt < 1 || !reason) {
          throw new Error("batch-retry requires BATCH_ID, --expected-attempt, and --reason");
        }
        output(retryDeadLetter(bridge, { batch_id: batchId, expected_attempt: expectedAttempt, reason }));
        break;
      }
      case "prune":
        output(pruneHistory(bridge, { older_than_days: Number(option(parsed.options, "older_than_days")), apply: parsed.options.apply === true }));
        break;
      // Capped lists show the newest rows (still in chronological order), not the first page ever written.
      case "events":
        output(bridge.listEvents({ state: option(parsed.options, "state") as EventState | undefined,
          source: option(parsed.options, "source"), after: option(parsed.options, "after"),
          limit: optionalNumber(option(parsed.options, "limit"), "--limit"), newest_first: option(parsed.options, "after") === undefined }));
        break;
      case "claims":
        output(bridge.listClaims({ state: option(parsed.options, "state") as ClaimState | undefined,
          states: option(parsed.options, "states")?.split(",") as ClaimState[] | undefined,
          source: option(parsed.options, "source"), channel: option(parsed.options, "channel"),
          limit: optionalNumber(option(parsed.options, "limit"), "--limit"), newest_first: true }));
        break;
      case "batches":
        output(bridge.listBatches({ states: option(parsed.options, "states")?.split(",") as BatchState[] | undefined
          ?? (option(parsed.options, "state") ? [option(parsed.options, "state") as BatchState] : undefined),
          channel: option(parsed.options, "channel"), limit: optionalNumber(option(parsed.options, "limit"), "--limit"), newest_first: true }));
        break;
      case "receipts":
        output(bridge.listReceipts(parsed.rest[0], {
          limit: optionalNumber(option(parsed.options, "limit"), "--limit") ?? (parsed.rest[0] ? undefined : 1000), newest_first: true,
        }));
        break;
      case "bindings":
        output(bridge.listBindings());
        break;
      case "endpoints":
        output(bridge.listEndpoints());
        break;
      default:
        throw new Error(`unknown command: ${parsed.command}`);
    }
  } finally {
    bridge.close();
  }
}

main().catch((error) => {
  process.stderr.write(`${error instanceof Error ? error.message : String(error)}\n`);
  process.exitCode = 1;
});
