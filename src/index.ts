import { existsSync, statfsSync } from "node:fs";
import { HistoricalImport } from "./historical-import.js";
import { historicalImportApi, historicalImportOpenApiSchema, historicalImportOperations, historicalImportStatusOperations } from "./historical-import-api.js";
import { historicalPrefixesOverlap, ImportError, type HistoricalImportSettings, type ImportMapping, type ImportProfile } from "./historical-import-source.js";
import { deriveQuestDbTopicIdentity } from "./writers/questdb-identity.js";
import {realpathSync as realpathSyncForStore} from "node:fs";
import {openRetainedStoreLease, readRetainedStoreManifest, readRetainedStoreJson, resolveRetainedStoreResources, retainedStoreEntry, type RetainedStoreManifest, type StoreBinding} from "@uns-kit/core/runtime/retained-store.js";
import {fileURLToPath} from "node:url";
import { ReplayControl, replayControlApi, replayStatusOperations, replayCommandOperations, replayCommandOpenApiSchema } from "./replay-control.js";
import { DurableMqttInput } from "@uns-kit/core/uns-mqtt/durable-input.js";
import { occurrenceId, persistEventFile } from "./durable-event-file.js";
import { HistorianPolicy } from "./historian-config.js";
import { HistorianViews } from "./historian-views.js";
import { TargetControlError as HistorianControlError } from "./target-journal.js";
import { verifiedOperator, targetControlApi, targetCommandOpenApiSchema, targetStatusOperatorOperations, targetControlOperatorOperations } from "./target-control-api.js";
import { assertStoredQueueDrainedForHandover, createArchiverHandoverState } from "./archiver-handover-state.js";
import { ArchiverHandoverEffects, drainArchiverHandoverWork, observeArchiverQueues, type ArchiverQueueObservation } from "./archiver-queued-handover.js";
import { TargetStorageError } from "./target-journal.js";
import { archiveInputReadiness } from "./archive-input-readiness.js";
import { assessArchiveWriteHealth } from './archive-write-health.js';
import { loadLegacySources } from "./legacy-source-file.js";
import { TopicObservations } from "./topic-observations.js";
import {
  createApplicationHandoverContract,
  AuthClient,
  UnsProxyProcess,
  ConfigFile,
  logger,
  mqttChannelParameters,
  registerService,
  resolveMqttChannel,
  ServiceTokenProvider,
  UnsClient,
  type AccessTokenProvider,
  type IApiProxyOptions,
} from "@uns-kit/core";
import UnsMqttProxy from "@uns-kit/core/uns-mqtt/uns-mqtt-proxy.js";
import { deferredQuestDbSender } from "./writers/deferred-questdb-sender.js";
import { createHash, randomUUID } from "crypto";
import { promises as fs } from "fs";
import * as path from "path";
import { buildServiceApiInteractions, type UnsProxyProcessWithApi } from "@uns-kit/api";

import { ActiveUnsTopics, UnsTopicMetadata } from "./active-uns-topics.js";
import { TopicMatcher } from "./topic-matcher.js";
import { ArchiveTopicAdmission, archiveTopicExclusionsSchema } from "./archive-topic-admission.js";
import { UnsPacket } from "@uns-kit/core/uns/uns-packet.js";

import { QuestDBWriter, type QuestDbDependencyHealth } from "./writers/questDbWriter.js";
import { NonRetryableError } from "./errors.js";
import { buildQuestDbTableName } from "./questdb-table-name.js";
import {
  resolveQuestDbConfigurationString,
  resolveQuestDbPublicConfigurationString,
} from "./config/questdb-connection.js";
import { CircuitBreaker, errorMessage, isRetryableNetworkError, withRetry } from "./resilience.js";
import { canonicalizeTopics, subscriptionDelta } from "./subscription-state.js";
import { BoundedIngestQueue } from "./bounded-ingest-queue.js";
import { storedReplayControlStatus } from "./stored-replay-control.js";
import { createArchiverShutdown } from "./archiver-shutdown.js";
import { resolveEventDeduplicationDisposition } from "./event-deduplication.js";
import { StoredEventReplay } from "./stored-event-replay.js";
import { LegacyImportManager, type LegacySource, type LegacyImportSettings } from "./legacy-import.js";
import { legacyImportApi, importCommandSchema } from "./legacy-import-api.js";
import { assessLegacyImportHealth } from "./legacy-import-health.js";
import { writeLegacyEvent, type LegacyEvent, type LegacyWriteResult } from "./legacy-import-writer.js";
import { assessIngestHealth, type IngestHealth } from "./ingest-health.js";
import { ArchiverEntityBindingClient } from "./entity-binding-client.js";
import {
  DEFAULT_ENTITY_SCOPE_KEY,
  ENTITY_BINDING_INVALIDATION_TOPIC,
  isNewerBindingRevision,
  parseEntityBindingInvalidation,
} from "./entity-binding-invalidation.js";
import {
  decideEntityResolution,
  resolvedEnvelopeEvidence,
  type PersistedEntityResolutionEnvelope,
} from "./entity-resolution-policy.js";
import type { QuestDbEntityIdentityEvidence } from "./writers/questDbWriter.js";
import {
  hasStoredReplayLiveHeadroom,
  resolveStoredReplayLimits,
  resolveLegacyImportConcurrency,
} from "./stored-replay-limits.js";
import {
  discardExpiredOrOverflowInactiveEvents,
  isInactiveBufferSpill,
  transferActiveBufferedEvents,
} from "./inactive-topic-buffer.js";
import { metadataRefreshScheduler } from "./metadata-refresh-scheduler.js";
import { resolveControllerEndpoints } from "./controller-endpoints.js";
let pkgInfo: { name: string; version: string } | null = null;
let verifiedManagedIdentity: { controllerName: string; instanceId: string } | null = null;


// An unpublished SDK can be tested alongside the supported registry version
// without teaching an older runtime to ignore a managed launch fence.
type QueuedGapProxy = UnsMqttProxy & {
  setInputHandler(handler: (event: { topic: string; message: string }) => Promise<void>): void;
  closeQueuedHandoverQos0Input(): Promise<{ closedAt: number }>;
  openQueuedHandoverQos0Input(): Promise<{ openedAt: number }>;
};
type QueuedGapAdapter = {
  observeApplication(): ArchiverQueueObservation[];
  queueIdentity?: () => string;
  inputBoundary?: {
    kind?: "mqtt-qos0-gap-v1";
    acceptsMqttQosChange?: true;
    quiesceSource(binding: { acceptedInputLoss?: true }): Promise<string | { closedAt: number }>;
    openTarget(checkpoint: string, binding: { acceptedInputLoss?: true }): Promise<string | { openedAt: number }>;
  };
  recoverSourceInput?: (checkpoint: string, binding: { acceptedInputLoss?: true }) => Promise<string>;
  drainApplication?: () => Promise<void>;
  fenceDrainedSource?: () => Promise<void>;
  assertTargetEffectsHeld?: () => void;
  assertTargetReleaseReady?: () => void;
  releaseTargetEffects?: () => Promise<void>;
  targetCapacityAvailable?: () => boolean;
};
type GapSdk = {
  QUEUED_HANDOVER_STATE: string;
  queuedHandoverTargetLaunch(): { acceptedInputLoss?: true } | undefined;
  queuedHandoverSourceRecoveryLaunch(): object | undefined;
  readQueuedHandoverState(directory: string): {
    role: string; pending: string | null; evidence: readonly { phase: string }[];
  } | undefined;
  queuedHandoverRetainedStoreIdentity(binding: StoreBinding): string;
};
const retainedPackageRoot=path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const instanceDirectory = realpathSyncForStore(path.resolve("."));
const retainedPackage=readRetainedStoreJson(path.join(retainedPackageRoot,"package.json")) as {name:string;version:string};
const retainedManifest = readRetainedStoreManifest(retainedPackageRoot);
const retainedStore = resolveRetainedStoreResources(instanceDirectory, retainedManifest,
  {rttNode:retainedPackage.name,version:process.env.version ?? retainedPackage.version,...(process.env.RTT_INSTANCE_ID ? {instanceId:process.env.RTT_INSTANCE_ID} : {})});
const queuedSdkModule: string = "@uns-kit/core/runtime/queued-handover.js";
const queuedSdk = await import(queuedSdkModule).catch(() => null) as GapSdk | null;
const queuedProxy = UnsMqttProxy.prototype as Partial<QueuedGapProxy>;
const queuedGapSupported = !!queuedSdk?.queuedHandoverRetainedStoreIdentity &&
  typeof queuedProxy.closeQueuedHandoverQos0Input === "function" && typeof queuedProxy.openQueuedHandoverQos0Input === "function" &&
  typeof queuedProxy.setInputHandler === "function";
const queuedLaunchRequested = Boolean(process.env.UNS_QUEUED_HANDOVER_ROLE || process.env.UNS_QUEUED_HANDOVER_BINDING ||
  process.env.UNS_QUEUED_HANDOVER_RECOVERY);
const priorQueuedLedger = path.join(instanceDirectory, queuedSdk?.QUEUED_HANDOVER_STATE ?? "queued-handover-state.json");
if ((queuedLaunchRequested || retainedStoreEntry(priorQueuedLedger)) && (!queuedGapSupported || !retainedStore.binding))
  throw Error("Archiver MQTT does not support queued handover target activation with this SDK or store.");
const queuedTarget = queuedGapSupported ? queuedSdk?.queuedHandoverTargetLaunch() : undefined;
const queuedRecovery = queuedGapSupported ? queuedSdk?.queuedHandoverSourceRecoveryLaunch() : undefined;

const priorQueued = queuedGapSupported ? queuedSdk?.readQueuedHandoverState(instanceDirectory) : undefined;
if (!queuedTarget && !queuedRecovery && priorQueued &&
  (priorQueued.pending || priorQueued.role !== "target" || priorQueued.evidence.at(-1)?.phase !== "target-released"))
  throw Error("Previous queued handover still fences this Archiver launch.");
const queuedHandoverEffects = new ArchiverHandoverEffects(!!queuedTarget);
let queuedSourceClosing = !!queuedRecovery;
let queuedSourceClosed = false;
let queuedSourceWriteFenced = false;
let queuedAcceptanceFailed = false;
let queuedActivationAcknowledged = false;
const retainedLease=retainedStore.binding ? openRetainedStoreLease(retainedStore.binding) : undefined;
const freshStoreSdk = await import("@uns-kit/core/runtime/retained-store.js") as {
  isFreshRetainedStore?: (binding: StoreBinding, manifest: RetainedStoreManifest) => boolean;
};
const verifiedFreshStore = Boolean(queuedTarget && retainedStore.binding &&
  freshStoreSdk.isFreshRetainedStore?.(retainedStore.binding, retainedManifest));
const EVENT_STORAGE_DIR = retainedStore.resources.events!;
const EVENT_FILE_EXTENSION = ".event";
const EVENT_PROCESSING_EXTENSION = ".processing";
const FAILED_EVENT_STORAGE_DIR = path.join(EVENT_STORAGE_DIR, "failed");
const TOPICS_REFRESH_INTERVAL = 30000; // 30 seconds
const CONFIG_REFRESH_INTERVAL = 45000; // 45 seconds
const MAPPING_PUBLISH_INTERVAL = 60000; // 1 minute
const PROCESSED_EVENTS_CACHE_SIZE = 10000; // Adjust as needed
const API_HEALTHCHECK_INTERVAL = 60000; // 1 minute
const QUESTDB_HEALTHCHECK_INTERVAL = 30000; // 30 seconds

function sanitizeTopicName(topic: string): string {
  return typeof topic === "string" && topic.endsWith("/") ? topic.slice(0, -1) : topic;
}

function filterSubsumes(broaderFilter: string, narrowerFilter: string): boolean {
  const broader = broaderFilter.split("/");
  const narrower = narrowerFilter.split("/");

  const canMatchEmptySuffix = (segments: string[], index: number): boolean =>
    index >= segments.length || (segments[index] === "#" && index === segments.length - 1);

  const visit = (index: number): boolean => {
    if (index >= broader.length && index >= narrower.length) return true;
    if (index >= broader.length) return false;
    if (index >= narrower.length) {
      return canMatchEmptySuffix(broader, index);
    }

    const broaderSegment = broader[index];
    const narrowerSegment = narrower[index];

    if (broaderSegment === "#") return true;
    if (narrowerSegment === "#") {
      return false;
    }

    if (broaderSegment === "+") {
      return narrowerSegment !== "#" && visit(index + 1);
    }

    if (narrowerSegment === "+") {
      return false;
    }

    if (broaderSegment !== narrowerSegment) {
      return false;
    }

    return visit(index + 1);
  };

  return visit(0);
}

function minimizeSubscriptionFilters(filters: string[]): string[] {
  const uniqueFilters: string[] = [];
  for (const filter of filters) {
    if (!filter) continue;
    if (uniqueFilters.includes(filter)) continue;
    uniqueFilters.push(filter);
  }

  return uniqueFilters.filter(
    (candidate, index) =>
      !uniqueFilters.some(
        (other, otherIndex) => otherIndex !== index && filterSubsumes(other, candidate),
      ),
  );
}

type IngestMode = "append" | "dedup" | "window_replace" | undefined;
type DataGroupOverride = {
  name: string;
  ingestMode?: IngestMode;
  ingestModeData?: IngestMode;
  ingestModeTable?: IngestMode;
};

function resolveIngestMode(storage: any, unsPacket: any): IngestMode {
  const base: IngestMode = storage?.ingestMode;
  const isData = !!unsPacket?.message?.data;
  const isTable = !!unsPacket?.message?.table;
  const dataGroup: string | undefined =
    (isData && unsPacket?.message?.data?.dataGroup) || (isTable && unsPacket?.message?.table?.dataGroup) || undefined;
  const groupOverride: DataGroupOverride | undefined = Array.isArray(storage?.dataGroups)
    ? storage.dataGroups.find((g: any) => g?.name === dataGroup)
    : undefined;

  const modeFromGroup = groupOverride?.ingestMode;
  const modeData = isData ? (groupOverride?.ingestModeData ?? storage?.ingestModeData) : undefined;
  const modeTable = isTable ? (groupOverride?.ingestModeTable ?? storage?.ingestModeTable) : undefined;

  return modeData ?? modeTable ?? modeFromGroup ?? base;
}

let config = await ConfigFile.loadConfig();
const persistentInput = config.archiver?.qos1Input;
if (queuedTarget && !persistentInput && !queuedTarget.acceptedInputLoss)
  throw Error("Archive MQTT handover input policy differs from the reviewed binding.");
if (persistentInput && config.uns.handover !== false)
  throw Error("Persistent archive input requires exclusive ownership; disable legacy RAM handover and use queued handover.");
function validateDurableDestinations(current: typeof config) {
  if (!current.archiver?.qos1Input) return;
  for (const storage of current.questdb.dataStorage) {
    for (const dataGroup of [undefined, ...(storage.dataGroups ?? []).map(group => group.name)]) {
      for (const kind of ["data", "table"]) {
        if (resolveIngestMode(storage, {message: { [kind]: {dataGroup} }}) !== "dedup")
          throw Error("Persistent archive input requires dedup ingestion for all destination mappings.");
      }
    }
  }
}
validateDurableDestinations(config);
let durableReceiver: DurableMqttInput | undefined;
const queuedMqttChannelsCompatible = [resolveMqttChannel(config.infra), resolveMqttChannel(config.infra, config.input)]
  .every(channel => !channel.clientId && channel.clean !== false && (channel.properties?.sessionExpiryInterval ?? 0) === 0);
if (queuedLaunchRequested && !queuedMqttChannelsCompatible)
  throw Error("Queued Archiver launches require generated MQTT client IDs and clean sessions without expiry.");
const managedQueuedInput = queuedGapSupported && queuedMqttChannelsCompatible &&
  !!retainedStore.binding && !!process.env.UNS_HANDOVER_LAUNCH_ID;
let mqttInput: UnsMqttProxy | undefined;
let inputHandlerInstalled = false;
let inputSubscriptionsConfirmed: boolean | null = null;
let inputObservationAt: number | null = null;
let lastPublishedInputPhase: string | null = null;
let inputReadinessPublishInFlight = false;
let mappingPublishPromise: Promise<void> | undefined;
let mappingPublishRequested = false;
let apiProxy: any | undefined;
let apiRestartScheduled = false;
let ingestionPaused = false;
let lastTopicsRefreshAt: number | null = null;
let activeTopicsReady = false;
let activeTopicsAuthoritative = false;
let shuttingDown = false;
let handoverDraining = false;
const maintenanceTimers = new Set<ReturnType<typeof setInterval>>();
let replayTimer: ReturnType<typeof setTimeout> | undefined;
let apiRestartTimer: ReturnType<typeof setTimeout> | undefined;
function maintenanceInterval(work: () => unknown, milliseconds: number) {
  const timer = setInterval(() => { if (!shuttingDown) work(); }, milliseconds);
  maintenanceTimers.add(timer);
  return timer;
}
let inputProcess: UnsProxyProcess | undefined;
const archiverCanWrite = () => !queuedSourceWriteFenced && queuedHandoverEffects.canWrite &&
  (queuedSourceClosed || inputProcess?.isActive() === true);
const queuedCommandsAllowed = () => !queuedSourceClosing && queuedHandoverEffects.canWrite &&
  (!queuedTarget || inputProcess?.isActive() === true);

let latestQuestDbHealth: QuestDbDependencyHealth | null = null;
let latestIngestHealth: IngestHealth | null = null;
let serviceMetadataPublisher: UnsProxyProcessWithApi | undefined;
let activeTopics: string[] = [];
let topicMetadata: Record<string, UnsTopicMetadata> = {};
let subscribedTopicFilters: string[] = [];
const archiveTopicAdmission = new ArchiveTopicAdmission();
let activeTopicsRefreshPromise: Promise<void> | null = null;

const metadataRefresh = metadataRefreshScheduler(async () => {
  if (!shuttingDown) await refreshActiveTopics();
});

const mqttPublishCircuit = new CircuitBreaker("mqtt-mapping-publish", {
  failureThreshold: 5,
  openMs: 15000,
});

type ArchiverRuntimeConfig = {
  legacySources?: LegacySource[];
  legacyImport?: LegacyImportSettings;
  historicalImport?: HistoricalImportSettings;
  inactiveBufferMax?: number;
  inactiveBufferMaxAgeMs?: number;
  ingestQueueMaxEvents?: number;
  ingestQueueMaxBytes?: number;
  ingestConcurrency?: number;
  storedReplayBatchSize?: number;
  storedReplayIntervalMs?: number;
  identityEnrichmentEnabled?: boolean;
  identityResolutionRetryMaxAgeMs?: number;
  traceIngest?: boolean;
  targetJournal?: { maxBytes?: number; reserveBytes?: number; maxPendingPerTarget?: number };
};

type ArchiverMqttEvent = {
  topic: any;
  message: any;
  _archiverIdentity?: PersistedEntityResolutionEnvelope;
  [key: string]: unknown;
};

type EntityIdentityDiagnostics = {
  resolved: number;
  legacyUnresolved: number;
  legacyAmbiguous: number;
  legacyInexact: number;
  legacyInvalid: number;
  retryQueued: number;
  retryExpired: number;
  controllerUnavailable: number;
  bindingInvalidations: number;
  invalidatedCacheEntries: number;
  lastBindingInvalidationRevision: string | null;
  lastBindingInvalidationAt: string | null;
  lastOutcome: string | null;
  lastOutcomeAt: string | null;
};

const resolveTraceIngestFromEnv = (): boolean =>
  process.env.UNS_ARCHIVER_TRACE === "1" || process.env.UNS_ARCHIVER_TRACE_INGEST === "1";

let traceIngestEnabled = resolveTraceIngestFromEnv();
let inactiveBufferMaxEvents = 2000;
let inactiveBufferMaxAgeMs = 5 * 60 * 1000;
let ingestQueueMaxEvents = 512;
let ingestQueueMaxBytes = 16 * 1024 * 1024;
let ingestConcurrency = 512;
let storedReplayBatchSize = 256;
let storedReplayIntervalMs = 500;
let identityEnrichmentEnabled = false;
let identityResolutionRetryMaxAgeMs = 30_000;
let ingestQueue: BoundedIngestQueue<ArchiverMqttEvent> | undefined;
let identityBindingClient: ArchiverEntityBindingClient | undefined;
let identityBindingClientSignature = "";
let legacyIdentityAuthClient: Promise<AuthClient | null> | undefined;
const identityDiagnostics: EntityIdentityDiagnostics = {
  resolved: 0,
  legacyUnresolved: 0,
  legacyAmbiguous: 0,
  legacyInexact: 0,
  legacyInvalid: 0,
  retryQueued: 0,
  retryExpired: 0,
  controllerUnavailable: 0,
  bindingInvalidations: 0,
  invalidatedCacheEntries: 0,
  lastBindingInvalidationRevision: null,
  lastBindingInvalidationAt: null,
  lastOutcome: null,
  lastOutcomeAt: null,
};

const legacyIdentityAuthFallback: AccessTokenProvider = {
  async getAccessToken(): Promise<string | undefined> {
    legacyIdentityAuthClient ??= AuthClient.create().catch(() => null);
    return (await legacyIdentityAuthClient)?.getAccessToken();
  },
};

const resolvePositiveInteger = (value: unknown, fallback: number): number =>
  typeof value === "number" && Number.isInteger(value) && value > 0 ? value : fallback;

const refreshArchiverRuntimeSettings = () => {
  const cfg: ArchiverRuntimeConfig | undefined = (config as any)?.archiver;
  archiveTopicAdmission.update((config.questdb as typeof config.questdb & { excludeTopics?: string[] }).excludeTopics);
  traceIngestEnabled = cfg?.traceIngest ?? resolveTraceIngestFromEnv();
  inactiveBufferMaxEvents =
    typeof cfg?.inactiveBufferMax === "number"
      ? cfg.inactiveBufferMax
      : Number(process.env.UNS_ARCHIVER_INACTIVE_BUFFER_MAX ?? 2000);
  inactiveBufferMaxAgeMs =
    typeof cfg?.inactiveBufferMaxAgeMs === "number"
      ? cfg.inactiveBufferMaxAgeMs
      : Number(process.env.UNS_ARCHIVER_INACTIVE_BUFFER_MAX_AGE_MS ?? 5 * 60 * 1000);
  ingestQueueMaxEvents = resolvePositiveInteger(
    cfg?.ingestQueueMaxEvents ?? Number(process.env.UNS_ARCHIVER_INGEST_QUEUE_MAX_EVENTS),
    512,
  );
  ingestQueueMaxBytes = resolvePositiveInteger(
    cfg?.ingestQueueMaxBytes ?? Number(process.env.UNS_ARCHIVER_INGEST_QUEUE_MAX_BYTES),
    16 * 1024 * 1024,
  );
  ingestConcurrency = resolvePositiveInteger(
    cfg?.ingestConcurrency ?? Number(process.env.UNS_ARCHIVER_INGEST_CONCURRENCY),
    512,
  );
  storedReplayBatchSize = resolvePositiveInteger(
    cfg?.storedReplayBatchSize ?? Number(process.env.UNS_ARCHIVER_STORED_REPLAY_BATCH_SIZE),
    256,
  );
  storedReplayIntervalMs = Math.max(
    250,
    resolvePositiveInteger(
      cfg?.storedReplayIntervalMs ?? Number(process.env.UNS_ARCHIVER_STORED_REPLAY_INTERVAL_MS),
      500,
    ),
  );
  identityEnrichmentEnabled = cfg?.identityEnrichmentEnabled ?? false;
  identityResolutionRetryMaxAgeMs = resolvePositiveInteger(
    cfg?.identityResolutionRetryMaxAgeMs,
    30_000,
  );
  ingestQueue?.configure({
    maxPendingEvents: ingestQueueMaxEvents,
    maxPendingBytes: ingestQueueMaxBytes,
    concurrency: ingestConcurrency,
  });
};

const refreshIdentityBindingClient = () => {
  const graphqlUrl = resolveControllerEndpoints(config.uns ?? {}).graphql;
  const configToken = typeof config.uns?.token === "string" ? config.uns.token : undefined;
  const signature = identityEnrichmentEnabled ? `${graphqlUrl}\0${configToken ?? ""}` : "disabled";
  if (signature === identityBindingClientSignature) return;
  identityBindingClient?.invalidate();
  identityBindingClientSignature = signature;
  identityBindingClient = identityEnrichmentEnabled && graphqlUrl
    ? new ArchiverEntityBindingClient({
        graphqlUrl,
        tokenProvider: new ServiceTokenProvider({
          configToken,
          fallback: legacyIdentityAuthFallback,
        }),
        timeoutMs: 5_000,
        cacheTtlMs: 30_000,
        staleIfErrorMs: 5 * 60_000,
        maxCacheEntries: 10_000,
      })
    : undefined;
};

refreshArchiverRuntimeSettings();
refreshIdentityBindingClient();
logger.info(
  `Archiver ingest trace is ${traceIngestEnabled ? "ENABLED" : "DISABLED"} (set UNS_ARCHIVER_TRACE=1 to enable).`,
);
logger.info(
  `Archiver configured topic filters: ${(config.questdb?.dataStorage ?? []).map((s: any) => s?.topic).filter(Boolean).join(", ") || "(none)"}`,
);
logger.info(
  `Archiver ingest queue: maxEvents=${ingestQueueMaxEvents}, maxBytes=${ingestQueueMaxBytes}, concurrency=${ingestConcurrency}.`,
);
const normalizeBasePrefix = (value: string | undefined | null): string => {
  if (!value) return "";
  const trimmed = value.trim();
  if (!trimmed) return "";
  const withLeading = trimmed.startsWith("/") ? trimmed : `/${trimmed}`;
  return withLeading.replace(/\/+$/, "");
};

const CONTROL_TOPIC: string = "system/";
const CONTROL_ASSET: string = "archiver";
const CONTROL_OBJECT_TYPE: string = "service";
const CONTROL_OBJECT_ID: string = config.uns?.processName ?? "uns-archiver";

// Initialize QuestDB ILP sender for data ingestion
const questDbConfigurationString = resolveQuestDbConfigurationString(config.questdb);
const questDbOutput = deferredQuestDbSender(questDbConfigurationString);
const questDbWriter = new QuestDBWriter(
  questDbOutput,
  questDbConfigurationString,
  config.questdb?.batch,
  Boolean(persistentInput),
);

// Startup-only disk policy. The portable pause file contains no database credentials or event payloads.
let fallbackStorageError: string | null = null;
let lastDurableFileAt = 0;
let newestEventFile: string | undefined;
let replayControl: ReplayControl | undefined;
let historicalImports: HistoricalImport | undefined;
const targetJournal = questDbWriter.configureTargetJournal({
  directory: path.join(EVENT_STORAGE_DIR, "targets"),
  policyFile: retainedStore.resources["target-policy"]!,
  destinationId: createHash("sha256").update(resolveQuestDbPublicConfigurationString(config.questdb) ?? "unresolved").digest("hex"),
  ...((config as any).archiver?.targetJournal ?? {}),
  canReplay: () => !ingestionPaused && replayControl?.paused !== true && (handoverDraining || (!shuttingDown && archiverCanWrite())),
  onFault: message => logger.error(message),
});
replayControl = new ReplayControl(retainedStore.resources.replay!, () =>
  targetJournal.snapshot().targets.reduce((n, t) => n + t.inFlight, 0)
  + storedReplay.diagnostics().inFlight + (storedReplay.diagnostics().active ? 1 : 0)
  + legacyImports.status().reduce((n, source) => n + (source.job?.inFlight ?? 0), 0)
  + (historicalImports?.activeWork ?? 0));
if (retainedStore.binding) replayControl.ensureMaintenancePause(retainedStore.binding.operationId);
const replayApi = replayControlApi(replayControl, () => !shuttingDown && queuedCommandsAllowed() && inputProcess?.isActive() === true, () => retainedStore.binding ? {storeId:retainedStore.binding.storeId,generation:retainedStore.binding.generation,operationId:retainedStore.binding.operationId,format:retainedStore.binding.format} : null);
const targetApi = targetControlApi(targetJournal, () => !shuttingDown && queuedCommandsAllowed() && inputProcess?.isActive() === true);

const estimateMqttEventBytes = (mqttEvent: { topic: any; message: any }): number => {
  const topic = String(mqttEvent.topic ?? "");
  const message = mqttEvent.message;
  const messageBytes = Buffer.isBuffer(message)
    ? message.length
    : Buffer.byteLength(typeof message === "string" ? message : JSON.stringify(message ?? ""));
  return Buffer.byteLength(topic) + messageBytes;
};

// MQTT delivery must remain cheap even while QuestDB is slow or unavailable.
// The bounded queue limits only live work; it delegates excess work to the
// existing durable event-storage replay path.
ingestQueue = new BoundedIngestQueue({
  maxPendingEvents: ingestQueueMaxEvents,
  maxPendingBytes: ingestQueueMaxBytes,
  concurrency: ingestConcurrency,
  process: async (item) => {
    await processEvent(item.value);
  },
  spill: async (item, reason) => {
    // Overflow spooling is intentionally synchronous. Starting an unbounded
    // number of asynchronous fs writes would simply move the memory backlog
    // from the ingest queue into libuv promises.
    saveEventToFileSync(
      {
        ...item.value,
        bufferReason: `ingest_${reason}`,
        bufferedAt: new Date().toISOString(),
      },
      item.id,
    );
  },
  onProcessError: (item, error) => {
    logger.error(
      `Unexpected ingest queue failure for topic '${String(item.value.topic ?? "")}': ${errorMessage(error)}`,
    );
  },
  onSpillError: (item, reason, error) => {
    logger.error(
      `Failed to persist ${reason} ingest overflow for topic '${String(item.value.topic ?? "")}': ${errorMessage(error)}`,
    );
  },
});

const storedReplay = new StoredEventReplay({
  eventStorageDirectory: EVENT_STORAGE_DIR,
  failedStorageDirectory: FAILED_EVENT_STORAGE_DIR,
  eventFileExtension: EVENT_FILE_EXTENSION,
  processingExtension: EVENT_PROCESSING_EXTENSION,
  exclusiveEventStore: Boolean(retainedLease),
  isReady: () => activeTopicsReady,
  isStopping: () => shuttingDown || !archiverCanWrite() || ingestionPaused || replayControl?.paused === true,
  hasLiveHeadroom: () =>
    hasStoredReplayLiveHeadroom(
      ingestQueue?.snapshot(),
      ingestQueueMaxEvents,
      ingestQueueMaxBytes,
    ),
  getLimits: () =>
    resolveStoredReplayLimits(ingestQueueMaxEvents, storedReplayBatchSize),
  processEvent: async (event) =>
    await processEvent(event as { topic: any; message: any }, true),
  onError: (message) => logger.warn(`Stored event replay: ${message}.`),
});

// Physical source paths are startup-only and are not part of portable MQTT state.
const legacyRuntimeSettings = (config as any).archiver as ArchiverRuntimeConfig | undefined;
const legacyConfirmedEventIds = new Set<string>();
const legacyStoragePolicyDigest = () => createHash("sha256").update(JSON.stringify({
  storage: config.questdb.dataStorage, identityEnrichmentEnabled,
})).digest("hex");
await ensureEventStorageDirectories();
const legacyImports = new LegacyImportManager({
  sources: await loadLegacySources(path.resolve("."), legacyRuntimeSettings?.legacySources, retainedStore.resources["import-sources"]),
  settings: { ...legacyRuntimeSettings?.legacyImport,
    concurrency: resolveLegacyImportConcurrency(ingestQueueMaxEvents,
      legacyRuntimeSettings?.legacyImport?.concurrency) },
  liveDirectory: EVENT_STORAGE_DIR,
  instanceId: `${config.uns.processName}:${process.env.UNS_CONTROLLER_NAME ?? "standalone"}:${path.resolve(".")}`,
  policyDigest: legacyStoragePolicyDigest,
  acceptingCommands: () => !shuttingDown && queuedCommandsAllowed(),
  canWrite: () => !shuttingDown && archiverCanWrite() && !ingestionPaused && replayControl?.paused !== true && latestQuestDbHealth?.healthy !== false,
  hasLiveHeadroom: () => hasStoredReplayLiveHeadroom(ingestQueue?.snapshot(), ingestQueueMaxEvents, ingestQueueMaxBytes),
  write: writeLegacyPacket,
  acknowledged: key => targetJournal.acknowledgeLegacy(key),
});
const historicalImportFile = path.join(EVENT_STORAGE_DIR, "historical-import.sqlite");
const historicalSettings = legacyRuntimeSettings?.historicalImport;
for (const profile of historicalSettings?.profiles ?? []) {
  if (config.questdb.dataStorage.some(storage => historicalPrefixesOverlap(storage.tablePrefix, profile.targetPrefix)))
    throw new Error("Historical import targets must be separate from live archive storage");
}
if (historicalSettings || existsSync(historicalImportFile)) {
  historicalImports = new HistoricalImport(historicalSettings, {
    directoryFile: historicalImportFile,
    resolveTarget: historicalImportTarget,
    readTarget: sql => questDbWriter.readHistoricalTarget(sql),
    canWrite: () => !shuttingDown && archiverCanWrite() && !ingestionPaused && replayControl?.paused !== true
       && activeTopicsAuthoritative && latestQuestDbHealth?.healthy === true
      && hasStoredReplayLiveHeadroom(ingestQueue?.snapshot(), ingestQueueMaxEvents, ingestQueueMaxBytes),
    write: async (mapping, target, record, row) => {
      const current = historicalImportTarget(mapping, { targetPrefix: target.prefix });
      if (current.identity !== target.identity || current.table !== target.table)
        throw new ImportError(409, "historical-contract-changed");
      const meta = topicMetadata[mapping.topic] ?? topicMetadata[sanitizeTopicName(mapping.topic)];
      const identity = await resolveEntityIdentityForWrite({ topic: mapping.topic, message: record.packet }, mapping.topic, record.packet);
      if (identity.retry) throw new ImportError(503, "historical-identity-retry");
      await questDbWriter.writeUnsPacket(record.packet, target.prefix, mapping.topic, meta,
        undefined, identity.evidence ?? undefined, {
          occurrenceId: record.eventId, legacyKey: record.eventId,
          maxBatchWaitMs: 25, eventTimeMicros: row.cursor.time,
        });
    },
    acknowledge: id => targetJournal.acknowledgeLegacy(id),
    onSourcesChanged: () => { void publishQuestDbMapping(); },
  });
}
const historyApi = historicalImports ? historicalImportApi(historicalImports) : undefined;
historicalImports?.kick();

function historicalImportTarget(mapping: ImportMapping, profile: Pick<ImportProfile, "targetPrefix">) {
  if (!activeTopicsAuthoritative || !activeTopicSet.has(mapping.topic)) {
    throw new ImportError(503, "historical-target-topic-not-confirmed");
  }
  const storage = TopicMatcher.findStorage(config, mapping.topic);
  if (!storage) throw new ImportError(409, "historical-target-storage-missing");
  const suffix = mapping.kind === "data" ? "_data" : "_table";
  const meta = topicMetadata[mapping.topic] ?? topicMetadata[sanitizeTopicName(mapping.topic)];
  const registeredGroup = meta?.dataGroup;
  if ((registeredGroup === undefined || registeredGroup !== mapping.dataGroup)
      && !getObservedDataGroups(mapping.topic, suffix).includes(mapping.dataGroup ?? null)) {
    throw new ImportError(503, "historical-target-group-not-confirmed");
  }
  return {
    topic: mapping.topic, prefix: profile.targetPrefix, kind: mapping.kind,
    table: buildQuestDbTableName(profile.targetPrefix, mapping.dataGroup, suffix),
    identity: historicalTargetIdentity(mapping.topic, meta),
  };
}

function historicalTargetIdentity(topic: string, meta = topicMetadata[topic] ?? topicMetadata[sanitizeTopicName(topic)]) {
  return createHash("sha256").update(JSON.stringify([
    resolveQuestDbPublicConfigurationString(config.questdb),
    deriveQuestDbTopicIdentity(topic, meta),
    identityEnrichmentEnabled,
  ])).digest("hex");
}

const archiverShutdown = createArchiverShutdown(
  () => {
    shuttingDown = true;
    for (const timer of maintenanceTimers) clearInterval(timer);
    maintenanceTimers.clear();
    clearTimeout(replayTimer);
    clearTimeout(apiRestartTimer);
    metadataRefresh.close();
  },
  {
    stopMqtt: async () => {
      // This proxy consumes data only. Flush its SDK housekeeping publications
      // even when the application is a passive successor; do not activate input
      // or the database writer just to stop the process cleanly.
      await durableReceiver?.close();
      if (!queuedLaunchRequested || inputProcess?.isActive()) mqttInput?.setPublisherActive();
      if (inputProcess) await inputProcess.shutdown();
      else if (mqttInput) await mqttInput.stop();
    },
    waitForLiveIngest: async () => {
      metadataRefresh.close();
      if (!ingestQueue) return;
      const { pendingEvents, spillingEvents } = ingestQueue.snapshot();
      if (pendingEvents > 0 || spillingEvents > 0) {
        logger.info(
          `Waiting for ${pendingEvents} queued ingest event(s) and ${spillingEvents} durable spill(s) before shutdown.`,
        );
      }
      await ingestQueue.waitForIdle();
    },
    waitForStoredReplay: async () => {
      await Promise.all([storedReplay.close(), legacyImports.close(), historicalImports?.close()]);
      await targetJournal.close();
    },
    closeQuestDb: async () => {
      await questDbWriter.close();
      retainedLease?.close();
    },
  },
);

legacyImports.startBackground();
targetJournal.start();
const importApi = legacyImportApi(legacyImports, {
  owner: {
    ownerId: randomUUID(),
    processName: config.uns.processName,
    controllerName: process.env.UNS_CONTROLLER_NAME?.trim() || null,
    version: process.env.version?.trim() || (await getPackageInfo()).version,
    instanceId: process.env.RTT_INSTANCE_ID?.trim() || null,
  },
  acceptingCommands: () => !shuttingDown && queuedCommandsAllowed(),
});

async function writeLegacyPacket(event: LegacyEvent, context: { startedAt: string; eventKey: string }): Promise<LegacyWriteResult> {
  const mqttEvent = event as ArchiverMqttEvent;
  const eventId = context.eventKey;
  const confirmationId = `${legacyStoragePolicyDigest()}:${eventId}`;
  if (legacyConfirmedEventIds.has(confirmationId)) return { outcome: "duplicate" };
  if (inflightEventIds.has(eventId)) return { outcome: "deferred", reason: "event-inflight" };
  inflightEventIds.add(eventId);
  try {
    const result = await writeLegacyEvent(event, {
      findStorage: topic => TopicMatcher.findStorage(config, topic),
      getMode: packet => resolveIngestMode(TopicMatcher.findStorage(config, event.topic), packet),
      write: async packet => {
        const storage = TopicMatcher.findStorage(config, event.topic)!;
        const mode = resolveIngestMode(storage, packet);
        if (!mqttEvent._archiverIdentity) {
          const eventTime = resolvePacketEventTime(packet);
          if (eventTime) mqttEvent._archiverIdentity = { schemaVersion: 1, status: "retry",
            topic: event.topic, eventTime, firstAttemptAt: context.startedAt };
        }
        const identity = await resolveEntityIdentityForWrite(mqttEvent, event.topic, packet);
        if (identity.retry) throw new Error("Identity retry pending");
        // Historical validity does not depend on the current active-topic set.
        await questDbWriter.writeUnsPacket(packet, storage.tablePrefix, event.topic,
          topicMetadata[event.topic] ?? topicMetadata[sanitizeTopicName(event.topic)],
          mode, identity.evidence ?? undefined, { maxBatchWaitMs: 25, occurrenceId: context.eventKey, legacyKey: context.eventKey });
      },
    });
    if (result.outcome === "written") {
      legacyConfirmedEventIds.add(confirmationId);
      if (legacyConfirmedEventIds.size > PROCESSED_EVENTS_CACHE_SIZE) {
        const oldest = legacyConfirmedEventIds.values().next();
        if (!oldest.done) legacyConfirmedEventIds.delete(oldest.value);
      }
    }
    return result;
  } finally { inflightEventIds.delete(eventId); }
}

async function refreshQuestDbHealth(): Promise<QuestDbDependencyHealth> {
  latestQuestDbHealth = await questDbWriter.checkHealth();
  return latestQuestDbHealth;
}

function currentInputReadiness() {
  return archiveInputReadiness({inputInstalled:inputHandlerInstalled,topicsReady:activeTopicsReady,
    topicsAuthoritative:activeTopicsAuthoritative,subscriptionsConfirmed:inputSubscriptionsConfirmed,
    observedAt:inputObservationAt,paused:ingestionPaused,stopping:shuttingDown});
}

async function publishArchiverServiceMetadata() {
  if (shuttingDown || !serviceMetadataPublisher) return;
  const health = latestQuestDbHealth ?? (await refreshQuestDbHealth());
  if (shuttingDown) return;
  const previousIngestHealthy = latestIngestHealth?.healthy;
  const inspection = storedReplay.snapshot();
  const ingestHealth = assessIngestHealth(
    inspection.queuedEvents,
    inspection.capturedAt ?? undefined,
    inspection,
    storedReplay.lastCompletedSnapshot(),
  );
  latestIngestHealth = ingestHealth;
  const legacyImportHealth = assessLegacyImportHealth(legacyImports.status());
  const writeHealth = assessArchiveWriteHealth(questDbWriter.getBatchDiagnostics(), ingestQueue?.snapshot(), ingestionPaused || replayControl?.paused === true, new Date(), inspection);
  if (previousIngestHealthy !== ingestHealth.healthy) {
    logger.info(`Archive ingest health is ${ingestHealth.state}${ingestHealth.message ? `: ${ingestHealth.message}` : "."}`);
  }
  const targetStatus = targetJournal.snapshot();
  const targetRetryBlocked = targetStatus.targets.some(target => !target.paused && Number(target.queued) > 0 && Number(target.retrying) > 0);
  const targetHealth = {
    id: "archiver-target-storage", label: "Archive target storage",
    state: !targetStatus.healthy || fallbackStorageError || targetRetryBlocked ? "degraded" : "healthy",
    healthy: targetStatus.healthy && !fallbackStorageError && !targetRetryBlocked, checkedAt: new Date().toISOString(),
    message: fallbackStorageError ?? targetStatus.storageError ?? (targetRetryBlocked ? "Unpaused target writes are retained for retry; database acknowledgement is pending." : undefined),
  };
  await serviceMetadataPublisher.publishServiceMetadata({
    serviceId: "uns-archiver",
    kind: "core",
    label: "UNS Archiver",
    description: "Persists UNS time-series data into QuestDB and publishes QuestDB table mappings.",
    capabilities: ["history", "questdb-mapping", "graph-data", "archive-input-readiness"],
    ...(verifiedManagedIdentity
      ? {
          instanceId: verifiedManagedIdentity.instanceId,
          controller: {
            name: verifiedManagedIdentity.controllerName,
            publicBase: process.env.UNS_CONTROLLER_PUBLIC_BASE,
          },
        }
      : {}),
    extra: {
      dependencies: [health, ingestHealth, writeHealth, targetHealth, currentInputReadiness(), ...(legacyImportHealth ? [legacyImportHealth] : [])],
      retainedStore: retainedStore.binding ? {storeId:retainedStore.binding.storeId,generation:retainedStore.binding.generation,operationId:retainedStore.binding.operationId,format:retainedStore.binding.format} : null,
      replayControl: replayControl?.snapshot(),
      targetJournal: { ...targetStatus, policy: { revision: targetStatus.policy.revision, pausedRules: targetStatus.policy.rules.length } },
      questdbHealth: health,
      ingestHealth,
      ...(legacyImportHealth ? { legacyImportHealth } : {}),
    },
  });
}

function publishInputReadinessChange(force = false) {
  if (!serviceMetadataPublisher || inputReadinessPublishInFlight) return;
  const phase = currentInputReadiness().phase;
  if (!force && phase === lastPublishedInputPhase) return;
  inputReadinessPublishInFlight = true;
  lastPublishedInputPhase = phase;
  void publishArchiverServiceMetadata().catch(() => {
    lastPublishedInputPhase = null;
    logger.warn("Archive input readiness publication failed; confirmation remains pending.");
  }).finally(() => { inputReadinessPublishInFlight = false; });
}
maintenanceInterval(publishInputReadinessChange, 5000).unref();

async function refreshAndPublishQuestDbHealth() {
  const previousHealthy = latestQuestDbHealth?.healthy;
  const health = await refreshQuestDbHealth();
  await publishArchiverServiceMetadata();
  if (previousHealthy !== health.healthy) {
    const suffix = health.message ? ` (${health.message})` : "";
    logger.info(`QuestDB dependency health is ${health.state}${suffix}.`);
  }
}

// In-memory cache to keep track of processed event IDs
const processedEventIds = new Set<string>();
const inflightEventIds = new Set<string>();

// Active-topics gating + buffer:
// - The archiver can *see* broad topic filters (e.g. enterprise/#), but should only *persist*
//   when the full topic is present in activeTopics (controller/GraphQL registry).
// - To avoid losing early messages while the controller hasn't registered the topic yet,
//   we keep a small in-memory buffer and flush it once the topic becomes active.
const activeTopicSet = new Set<string>();
const rebuildActiveTopicSet = () => {
  activeTopicSet.clear();
  for (const t of activeTopics ?? []) {
    const normalized = sanitizeTopicName(String(t ?? ""));
    if (normalized) activeTopicSet.add(normalized);
  }
};

type BufferedMqttEvent = { mqttEvent: { topic: any; message: any }; eventId: string; receivedAt: number };
const inactiveBufferByTopic = new Map<string, BufferedMqttEvent[]>();
const inactiveBufferEventIds = new Set<string>();

const bufferInactiveEvent = async (
  topic: string,
  mqttEvent: { topic: any; message: any },
  eventId: string,
): Promise<void> => {
  if (inactiveBufferEventIds.has(eventId)) return;

  const now = Date.now();
  const normalizedTopic = sanitizeTopicName(String(topic ?? ""));
  if (!normalizedTopic) return;

  const arr = inactiveBufferByTopic.get(normalizedTopic) ?? [];
  arr.push({ mqttEvent, eventId, receivedAt: now });
  inactiveBufferByTopic.set(normalizedTopic, arr);
  inactiveBufferEventIds.add(eventId);
  metadataRefresh.request();

  // This buffer bridges a short UNS metadata race. Packets that remain outside
  // the active registry must not become a durable backlog merely because a
  // broad MQTT filter also sees infrastructure telemetry.
  const discard = (ev: BufferedMqttEvent) => {
    inactiveBufferEventIds.delete(ev.eventId);
    if (traceIngestEnabled) {
      logger.info(
        `[trace][buffer] discarded inactive eventId=${ev.eventId} topic='${String(ev.mqttEvent.topic ?? "")}'`,
      );
    }
  };

  const totalCount = () => {
    let total = 0;
    for (const list of inactiveBufferByTopic.values()) total += list.length;
    return total;
  };

  if (traceIngestEnabled) {
    logger.info(
      `[trace][buffer] queued eventId=${eventId} topic='${normalizedTopic}' bufferedTopic=${arr.length} bufferedTotal=${totalCount()}`,
    );
  }

  for (const ev of discardExpiredOrOverflowInactiveEvents(
    inactiveBufferByTopic,
    inactiveBufferMaxEvents,
    inactiveBufferMaxAgeMs,
    now,
  )) {
    discard(ev);
  }
};

const flushInactiveBuffer = (): void => {
  if (shuttingDown) return;
  const transferred = transferActiveBufferedEvents(inactiveBufferByTopic,
    topic => activeTopicSet.has(topic), ev => {
      ingestQueue!.enqueue({ id: ev.eventId, value: ev.mqttEvent, bytes: estimateMqttEventBytes(ev.mqttEvent) });
      inactiveBufferEventIds.delete(ev.eventId);
    });
  if (traceIngestEnabled && transferred) logger.info(`[trace][buffer] transferred ${transferred} active events to bounded ingest queue.`);
};
const topicObservations = new TopicObservations();
const recordObservedDataGroup = (topic: string, kind: "data" | "table", dataGroup: string | null | undefined): boolean => {
  const normalizedTopic = sanitizeTopicName(topic ?? "");
  return normalizedTopic && activeTopicSet.has(normalizedTopic) ? topicObservations.record(normalizedTopic, kind, dataGroup) : false;
};
const getObservedDataGroups = (topic: string, suffix: "_data" | "_table"): Array<string | null> =>
  topicObservations.groups(sanitizeTopicName(topic), suffix);

// Periodically clean up the processed events cache to prevent it from growing indefinitely
maintenanceInterval(() => {
  processedEventIds.clear();
  logger.info("Cleared processed events cache.");
}, 3600000); // Every hour

storedReplay.startBackgroundMaintenance();

try {
  const active = await ActiveUnsTopics.getActiveUnsTopics();
  activeTopicsAuthoritative = active.source === "controller";
  activeTopics = canonicalizeTopics(active.topics);
  topicMetadata = active.metaByTopic;
  rebuildActiveTopicSet();
  activeTopicsReady = true;
  lastTopicsRefreshAt = Date.now();
  await subscribeToTopics(activeTopics);
  await setupApiProxy();
  await registerQueuedArchiver();
  requestStoredEventReplay();
} catch (error) {
  const reason = error instanceof Error ? error : new Error(String(error));
  if (queuedLaunchRequested) throw reason;
  logger.error(`Failed to refresh active topics on startup: ${reason.message}`);
}

if (isControllerManagedRuntime()) {
  if (!apiProxy) {
    throw new Error("UNS Archiver did not start its API runtime, so it cannot register with the controller.");
  }
  if (!queuedLaunchRequested) await registerArchiverService();
}

maintenanceInterval(async () => {
  await refreshActiveTopics();
}, TOPICS_REFRESH_INTERVAL);

const scheduleStoredEventReplay = () => {
  replayTimer = setTimeout(async () => {
    try {
      await processStoredEvents();
    } finally {
      if (!shuttingDown) scheduleStoredEventReplay();
    }
  }, storedReplayIntervalMs);
};
scheduleStoredEventReplay();

maintenanceInterval(async () => {
  try {
    const { dataStorageChanged, identitySubscriptionChanged } = await reloadConfig();
    if (dataStorageChanged || identitySubscriptionChanged) {
      await subscribeToTopics(activeTopics);
    }
    if (dataStorageChanged) {
      await publishQuestDbMapping();
    }
  } catch (error) {
    const reason = error instanceof Error ? error : new Error(String(error));
    logger.error(`Failed to refresh active config: ${reason.message}`);
  }
}, CONFIG_REFRESH_INTERVAL);

maintenanceInterval(async () => {
  await publishQuestDbMapping();
}, MAPPING_PUBLISH_INTERVAL);

maintenanceInterval(async () => {
  try {
    await refreshAndPublishQuestDbHealth();
  } catch (error) {
    logger.warn(`Failed to publish QuestDB dependency health: ${errorMessage(error)}`);
  }
}, QUESTDB_HEALTHCHECK_INTERVAL);

maintenanceInterval(async () => {
  if (!apiProxy) {
    await setupApiProxy();
  }
}, API_HEALTHCHECK_INTERVAL);

async function getPackageInfo(): Promise<{ name: string; version: string }> {
  if (pkgInfo) return pkgInfo;
  const packageJsonPath = await findNearestPackageJson();
  if (!packageJsonPath) {
    pkgInfo = { name: "uns-archiver", version: "0.0.0" };
    return pkgInfo;
  }
  try {
    const raw = await fs.readFile(packageJsonPath, "utf8");
    const parsed = JSON.parse(raw);
    pkgInfo = { name: parsed.name ?? "uns-archiver", version: parsed.version ?? "0.0.0" };
  } catch {
    pkgInfo = { name: "uns-archiver", version: "0.0.0" };
  }
  return pkgInfo;
}

function isControllerManagedRuntime(): boolean {
  return Boolean(process.env.RTT_NODE?.trim() && process.env.RTT_INSTANCE_ID?.trim());
}

async function registerArchiverService(): Promise<void> {
  if (!isControllerManagedRuntime()) return;

  const controllerRestUrl = resolveControllerEndpoints(config.uns ?? {}).rest;
  if (!controllerRestUrl) {
    throw new Error("Controller-managed UNS Archiver requires config.uns.rest for service registration.");
  }

  const packageInfo = await getPackageInfo();
  const registration = await registerService({
    client: new UnsClient(controllerRestUrl, {
      tokenProvider: new ServiceTokenProvider({
        configToken: typeof config.uns?.token === "string" ? config.uns.token : undefined,
      }),
    }),
    service: {
      id: "uns-archiver",
      version: packageInfo.version,
      capabilities: ["history", "questdb-mapping", "graph-data", "archive-input-readiness"],
      healthContract: "service-metadata-v1",
      processName: config.uns.processName,
    },
  });
  if (registration) {
    const controllerName = process.env.UNS_CONTROLLER_NAME?.trim();
    if (!controllerName) {
      throw new Error("Controller-managed UNS Archiver requires UNS_CONTROLLER_NAME after registration.");
    }
    verifiedManagedIdentity = {
      controllerName,
      instanceId: registration.service.instanceId,
    };
    logger.info(`Registered controller-managed service ${registration.service.rttNode}/${registration.service.instanceId}.`);
    await publishArchiverServiceMetadata();
  }
}

async function reloadConfig(): Promise<{ dataStorageChanged: boolean; identitySubscriptionChanged: boolean }> {
  if (!queuedCommandsAllowed()) return { dataStorageChanged: false, identitySubscriptionChanged: false };
  const previous = config;
  const previousIdentityEnrichmentEnabled = identityEnrichmentEnabled;
  ConfigFile.clearCache();
  const updated = await ConfigFile.loadConfig();
  if (!queuedCommandsAllowed()) return { dataStorageChanged: false, identitySubscriptionChanged: false };
  // Invalid edits must not replace the last usable input policy/config.
  archiveTopicExclusionsSchema.parse((updated.questdb as typeof updated.questdb & { excludeTopics?: unknown }).excludeTopics ?? []);
  if (persistentInput || updated.archiver?.qos1Input) {
    const inputPlan = (item: typeof config) => JSON.stringify([item.archiver?.qos1Input, item.uns.handover,
      resolveMqttChannel(item.infra, item.input), minimizeSubscriptionFilters(item.questdb.dataStorage.map(row => row.topic)).sort()]);
    if (inputPlan(previous) !== inputPlan(updated))
      throw Error("Persistent input connection and subscription changes require a reviewed restart.");
    validateDurableDestinations(updated);
  }
  config = updated;
  refreshArchiverRuntimeSettings();
  refreshIdentityBindingClient();
  questDbWriter.configureBatch(config.questdb?.batch);
  const previousDataStorage = JSON.stringify(previous?.questdb?.dataStorage ?? []);
  const updatedDataStorage = JSON.stringify(updated.questdb?.dataStorage ?? []);
  return {
    dataStorageChanged: previousDataStorage !== updatedDataStorage,
    identitySubscriptionChanged: previousIdentityEnrichmentEnabled !== identityEnrichmentEnabled,
  };
}

async function findNearestPackageJson(): Promise<string | null> {
  let dir = process.cwd();
  const checked = new Set<string>();
  while (true) {
    const candidate = path.join(dir, "package.json");
    if (!checked.has(candidate)) {
      try {
        await fs.access(candidate);
        return candidate;
      } catch {
        checked.add(candidate);
      }
    }
    const parent = path.dirname(dir);
    if (parent === dir) break;
    dir = parent;
  }
  return null;
}

/**
 * Publish QuestDB mapping info so the controller can expose APIs.
 */
function publishQuestDbMapping(): Promise<void> {
  if (!queuedCommandsAllowed()) return Promise.resolve();
  mappingPublishRequested = true;
  if (mappingPublishPromise) return mappingPublishPromise;
  mappingPublishPromise = (async () => {
    while (mappingPublishRequested) {
      mappingPublishRequested = false;
      await publishQuestDbMappingSnapshot();
    }
  })().finally(() => { mappingPublishPromise = undefined; });
  return mappingPublishPromise;
}
const historianPolicy = new HistorianPolicy(sql => questDbWriter.historianQuery(sql));
const historianViews = new HistorianViews(sql => questDbWriter.historianQuery(sql), (topic, table) => {
  if (!activeTopicsAuthoritative || !activeTopicSet.has(topic)) return false;
  const prefix = TopicMatcher.findTable(config, topic);
  return Boolean(prefix && getObservedDataGroups(topic, "_data").some(group => buildQuestDbTableName(prefix, group, "_data") === table))
    || Boolean(historicalImports?.publishedSources().some(source => source.topic === topic && source.identity === historicalTargetIdentity(topic) && source.tableName === table));
}, () => !shuttingDown && queuedCommandsAllowed() && inputProcess?.isActive() === true);

// A configured table is provisioned only after a real packet establishes its final
// mapping. Reconcile off the ingestion path; retries also cover a restored database.
let checkingHistorianPolicy = false;
maintenanceInterval(async () => {
  if (checkingHistorianPolicy || !inputProcess?.isActive() || !queuedCommandsAllowed()) return;
  checkingHistorianPolicy = true;
  try {
    await historianPolicy.refresh(config.questdb.dataStorage);
    const selections = new Map(config.questdb.dataStorage.map(rule => [rule, historianPolicy.tables(rule)]));
    if (![...selections.values()].some(tables => tables.size)) return;
    const checked = new Set<string>();
    for (const topic of activeTopics) {
      const storage = TopicMatcher.findStorage(config, topic);
      if (!storage) continue;
      const configured = selections.get(storage);
      if (!configured?.size) continue;
      const tables = getObservedDataGroups(topic, "_data").map(group => buildQuestDbTableName(storage.tablePrefix, group, "_data"));
      for (const source of historicalImports?.publishedSources() ?? []) {
        if (source.topic === topic && source.identity === historicalTargetIdentity(topic)) tables.push(source.tableName);
      }
      for (const table of tables) {
        if (checked.has(table) || !configured.has(table)) continue;
        checked.add(table);
        await historianViews.inspect(topic, table, true);
      }
    }
  } catch {
    logger.warn("Configured historian view check could not complete; will retry.");
  } finally { checkingHistorianPolicy = false; }
}, 60_000).unref();

async function historianEvent(event: any, enable: boolean) {
  try {
    verifiedOperator(event.req, enable);
    if (!enable && event.req.query?.overview === "true") {
      const owned = new Set(historicalImports?.publishedSources().filter(s => s.identity === historicalTargetIdentity(s.topic)).map(s=>s.tableName));
      for (const topic of activeTopics) {
        const prefix = TopicMatcher.findTable(config, topic);
        if (prefix) for (const group of getObservedDataGroups(topic, "_data"))
          owned.add(buildQuestDbTableName(prefix, group, "_data"));
      }
      const rows = await questDbWriter.historianQuery("select base_table_name,view_name,view_status,refresh_base_table_txn,base_table_txn from materialized_views()");
      event.res.json({views: rows.filter(r=>owned.has(String(r[0])) && r[1]===r[0]+"_5m").map(r=>({
        table:r[0],view:r[1],status:r[2]!=="valid" ? r[2] : r[3]===null || Number(r[3])<0 ? "building" : r[3]===r[4] ? "ready" : "behind"
      }))}); return;
    }
    const params = enable ? event.req.body : event.req.query;
    const topic = String(params?.topic ?? ""), table = String(params?.table ?? "");
    const storage = TopicMatcher.findStorage(config, topic);
    if (!enable && storage) await historianPolicy.refresh(config.questdb.dataStorage);
    const state = await historianViews.inspect(topic, table, enable, async () => {
      if (!storage || TopicMatcher.findStorage(config, topic) !== storage)
        throw new HistorianControlError(409, "Storage mapping changed. Check this source again.");
      await historianPolicy.enable(storage, table, () => !shuttingDown && queuedCommandsAllowed() &&
        inputProcess?.isActive() === true && TopicMatcher.findStorage(config, topic) === storage);
    });
    event.res.json({...state, configured: !!storage && historianPolicy.tables(storage).has(table)});
  } catch (error) {
    event.res.status(error instanceof HistorianControlError ? error.status : 503)
      .json({error: error instanceof HistorianControlError ? error.message : "QuestDB historian metadata unavailable."});
  }
}

async function publishQuestDbMappingSnapshot() {
  if (!mqttInput || shuttingDown || !queuedCommandsAllowed()) return;
  try {
    const pkg = await getPackageInfo();
    if (shuttingDown || !queuedCommandsAllowed()) return;
    const tableSuffixes = ["_data", "_table"] as const;
    const mappingsFromTopics = activeTopics.flatMap((topic) => {
      const tablePrefix = TopicMatcher.findTable(config, topic);
      if (!tablePrefix) return [];
      return tableSuffixes.flatMap((suffix) =>
        getObservedDataGroups(topic, suffix).map((dataGroup) => ({
          tableName: buildQuestDbTableName(tablePrefix, dataGroup, suffix),
          tablePrefix,
          dataGroup,
          suffix,
          topic,
        }))
      );
    });
    const processName = config.uns?.processName ?? "uns-archiver";
    const payload = {
      package: pkg.name,
      version: pkg.version,
      questdb: {
        configurationString: resolveQuestDbPublicConfigurationString(config.questdb),
      },
      updatedAt: new Date().toISOString(),
    };
    const live = {
      ...payload, processName, mappings: mappingsFromTopics,
      ...(activeTopicsAuthoritative ? { activeTopicsSnapshot: { schemaVersion: 1, topics: [...activeTopics] } } : {}),
    };
    await sendQuestDbMapping(live);
    if (!shuttingDown && historicalImports && activeTopicsAuthoritative && inputProcess?.isActive() === true) {
      const sources = historicalImports.publishedSources();
      if (sources.length) {
        const mappings = sources
          .filter(source => activeTopicSet.has(source.topic) && source.identity === historicalTargetIdentity(source.topic))
          .map(({ identity: _identity, ...mapping }) => mapping);
        // Use a separate publisher so an import can never replace a live mapping
        // while this instance is waiting for its first MQTT reading after restart.
        await sendQuestDbMapping({
          ...payload, processName: processName + "-historical-import", mappings,
          activeTopicsSnapshot: { schemaVersion: 1, topics: [...new Set(mappings.map(mapping => mapping.topic))] },
        });
      }
    }
  } catch (err) {
    logger.error(`Failed to publish QuestDB mapping: ${err instanceof Error ? err.message : String(err)}`);
  }
}

async function sendQuestDbMapping(payload: {
  package: string;
  version: string;
  processName: string;
  questdb: { configurationString: string | undefined };
  mappings: Array<{ topic: string; tableName: string; tablePrefix: string; dataGroup: string | null; suffix: "_data" | "_table" }>;
  activeTopicsSnapshot?: { schemaVersion: number; topics: string[] };
  updatedAt: string;
}) {
  const version = payload.version.replace(/\./g, "-");
  const topic = `uns-infra/${payload.package}/${version}/${payload.processName}/questdb-mapping`;
  const message = JSON.stringify(payload);
  await withRetry(
    "Publish QuestDB mapping",
    () => mqttPublishCircuit.execute(() => mqttInput!.publishMessage(topic, message)),
    {
      attempts: 4,
      baseDelayMs: 250,
      maxDelayMs: 2500,
      shouldRetry: isRetryableNetworkError,
      onRetry: ({ attempt, delayMs, error }) => {
        logger.warn(`QuestDB mapping publish retry (attempt ${attempt}) in ${delayMs}ms: ${errorMessage(error)}`);
      },
    },
  );
}

function archiverProcess(): UnsProxyProcessWithApi {
  if (inputProcess) return inputProcess as UnsProxyProcessWithApi;
  const infraChannel = resolveMqttChannel(config.infra);
  const owner = new UnsProxyProcess(infraChannel.host, {
    processName: config.uns.processName,
    ...mqttChannelParameters(infraChannel),
    handoverProtocol: config.uns.handoverProtocol,
    deferHandoverUntilReady: true,
    handoverState: createArchiverHandoverState({
      contract: createApplicationHandoverContract("archiver-target-policy-v1", {
        storage: config.questdb.dataStorage,
        destination: resolveQuestDbPublicConfigurationString(config.questdb),
      }),
      isPaused: () => ingestionPaused || replayControl?.paused === true,
      isSourceActive: () => inputProcess?.isActive() === true,
      journal: targetJournal,
      assertSourceReady: () => {
        historicalImports?.assertHandoverReady();
        if (fallbackStorageError) throw new Error("Archiver durable file storage has failed; migration is blocked.");
        if (latestQuestDbHealth?.healthy === false) throw new Error("Archiver database is unavailable; keep the source and its queue before migration.");
        assertStoredQueueDrainedForHandover(storedReplay.diagnostics(), lastDurableFileAt);
      },
    }),
    handoverShutdown: {
      onRelease: () => {
        mqttInput?.setPublisherActive();
        handoverDraining = true;
        archiverShutdown.release();
      },
      drain: async () => {
        try { await archiverShutdown.drainForHandover(); }
        finally { handoverDraining = false; }
      },
      timeoutMs: 30_000,
    },
  });
  inputProcess = owner;
  serviceMetadataPublisher = owner as UnsProxyProcessWithApi;
  return serviceMetadataPublisher;
}

function queuedApplicationObservations() {
  return observeArchiverQueues({
    live: ingestQueue!.snapshot(),
    files: storedReplay.diagnostics(),
    filesLastSpilledAt: lastDurableFileAt,
    newestEventStillQueued: Boolean(newestEventFile && retainedStoreEntry(newestEventFile)?.isFile()),
    fileStorageFault: fallbackStorageError !== null || queuedAcceptanceFailed,
    targets: targetJournal.queuedHandoverWork(),
    legacy: legacyImports.status(),
    historical: historicalImports?.queuedHandoverWork() ?? { pending: 0, inFlight: 0 },
    batches: questDbWriter.getBatchDiagnostics(),
    awaitingTopics: inactiveBufferEventIds.size,
  });
}

function assertSourceHandoverAcceptance() {
  if (queuedAcceptanceFailed || fallbackStorageError || !activeTopicsAuthoritative)
    throw Error("Archiver could not confirm durable source admission.");
}

function spoolInactiveForHandover() {
  for (const events of inactiveBufferByTopic.values()) {
    for (const { mqttEvent, eventId } of events) saveEventToFileSync(mqttEvent, eventId);
  }
  inactiveBufferByTopic.clear();
  inactiveBufferEventIds.clear();
}

async function registerQueuedArchiver() {
  const owner = inputProcess as (UnsProxyProcess & {
    enableQueuedHandover?: (adapter: QueuedGapAdapter) => Promise<void> | void;
  }) | undefined;
  if (!managedQueuedInput) {
    if (queuedLaunchRequested) throw Error("The guarded Archiver MQTT role is unavailable.");
    await owner?.enableQueuedHandover?.({ observeApplication: queuedApplicationObservations });
    return;
  }
  const binding = retainedStore.binding!;
  const input = mqttInput as QueuedGapProxy | undefined;
  if (!owner?.enableQueuedHandover || !input || !inputHandlerInstalled)
    throw Error("The guarded Archiver MQTT proxy is unavailable.");
  const capacity = () => {
    const adoptionPause = queuedTarget && verifiedFreshStore && replayControl?.hasInitialMaintenancePause(binding.operationId);
    if (queuedAcceptanceFailed || !activeTopicsAuthoritative || ingestionPaused || (replayControl?.paused && !adoptionPause) ||
        targetJournal.queuedHandoverWork().pending === null) return false;
    try {
      const disk = statfsSync(EVENT_STORAGE_DIR);
      return Number(disk.bavail) * Number(disk.bsize) >= (legacyRuntimeSettings?.targetJournal?.reserveBytes ?? 64 * 1024 * 1024);
    } catch { return false; }
  };
  const assertTargetReleaseReady = () => {
    if (!queuedActivationAcknowledged || !(durableReceiver ? durableReceiver.ready : input.getInputReadiness()) || queuedAcceptanceFailed || archiverCanWrite())
      throw Error("Archiver target admission or effects hold is unconfirmed.");
  };
  await owner.enableQueuedHandover({
    observeApplication: queuedApplicationObservations,
    queueIdentity: () => queuedSdk!.queuedHandoverRetainedStoreIdentity(binding),
    targetCapacityAvailable: capacity,
    assertTargetEffectsHeld: () => {
      if (!queuedTarget || archiverCanWrite() || queuedAcceptanceFailed)
        throw Error("Archiver target effects or durable admission are unconfirmed.");
    },
    assertTargetReleaseReady: () => {
      assertTargetReleaseReady();
      // This final SDK check runs after verification of the release request
      // with an exact pending ledger. Commit the application control state
      // before SDK promotion. A failure leaves the runtime physically held.
      if (replayControl?.paused &&
          (!verifiedFreshStore || !replayControl.resumeInitialMaintenancePause(binding.operationId)))
        throw Error("Archiver target replay is paused.");
    },
    inputBoundary: {
      ...(persistentInput ? {acceptsMqttQosChange: true as const} : {kind: "mqtt-qos0-gap-v1" as const}),
      async quiesceSource(handover) {
        assertSourceHandoverAcceptance();
        if (ingestionPaused || replayControl?.paused || targetJournal.snapshot().policy.rules.length)
          throw Error("Resume Archive pauses before queued handover.");
        queuedSourceClosing = true;
        // While broker admission is still open, new callbacks fsync directly.
        // Move only untouched RAM work, and let any current writes resolve
        // their existing journal receipts before acknowledging input close.
        ingestQueue!.persistWaiting(item => saveEventToFileSync(item.value, item.id));
        await ingestQueue!.waitForIdle();
        spoolInactiveForHandover();
        assertSourceHandoverAcceptance();
        if (durableReceiver && !durableReceiver.ready) throw Error("Persistent input session unavailable");
        let witness: string | { closedAt: number };
        if (durableReceiver) {
          await durableReceiver.close();
          witness = handover.acceptedInputLoss ? { closedAt: Date.now() } : durableReceiver.checkpoint;
        } else witness = await input.closeQueuedHandoverQos0Input();
        assertSourceHandoverAcceptance();
        queuedSourceClosed = true;
        return witness;
      },
      async openTarget(checkpoint, handover) {
        queuedHandoverEffects.assertHeld();
        if (!capacity()) throw Error("Archiver target cannot retain incoming data.");
        if (durableReceiver && !handover.acceptedInputLoss && checkpoint !== durableReceiver.checkpoint)
          throw Error("Source and target MQTT session or subscriptions differ");
        let witness: string | { openedAt: number };
        if (durableReceiver) {
          await durableReceiver.open(handover.acceptedInputLoss ? "fresh" : true);
          witness = handover.acceptedInputLoss ? { openedAt: Date.now() } : durableReceiver.checkpoint;
        } else witness = await input.openQueuedHandoverQos0Input();
        queuedActivationAcknowledged = true;
        return witness;
      },
    },
    async recoverSourceInput(checkpoint, handover) {
      if (durableReceiver) {
        if (!handover.acceptedInputLoss && checkpoint !== durableReceiver.checkpoint) throw Error("Recovered source session differs");
        await durableReceiver.close();
      } else await input.closeQueuedHandoverQos0Input();
      assertSourceHandoverAcceptance();
      queuedSourceClosed = true;
      return checkpoint;
    },
    async drainApplication() {
      try {
        await drainArchiverHandoverWork({
          assertAdmissionClosed: () => {
            if (!queuedSourceClosed) throw Error("Archiver source input closure is unconfirmed.");
            assertSourceHandoverAcceptance();
          },
          scheduleExistingWork: async () => {
            await storedReplay.recoverStaleProcessing();
            await targetJournal.replay();
            await storedReplay.run();
            await storedReplay.refreshQueueSnapshot();
          },
          observe: queuedApplicationObservations,
          signal: AbortSignal.timeout(5000),
        });
      } catch (error) {
        // A clean bounded pass may leave a known backlog for SDK reconciliation.
        if (!(error instanceof Error) || !["TimeoutError", "AbortError"].includes(error.name)) throw error;
      }
    },
    async fenceDrainedSource() {
      if (!queuedSourceClosing || !queuedSourceClosed || queuedApplicationObservations().some(
        lane => lane.quality !== "exact" || lane.pending !== 0 || lane.inFlight !== 0,
      )) throw Error("Archiver cannot fence a source with unconfirmed work.");
      queuedSourceWriteFenced = true;
    },
    async releaseTargetEffects() {
      assertTargetReleaseReady();
      // SDK promotes the owner after committing the release receipt.
      const finishActivation = setInterval(() => {
        if (shuttingDown) { clearInterval(finishActivation); return; }
        if (!owner.isActive()) return;
        clearInterval(finishActivation);
        if (replayControl?.paused) return;
        queuedHandoverEffects.release();
        requestStoredEventReplay();
        void registerArchiverService().catch(() => logger.warn("Queued Archiver registered effects; service metadata must retry."));
      }, 100);
      finishActivation.unref();
    },
  });
}

function advertiseArchiverReadiness(): void {
  if (inputHandlerInstalled && apiProxy) inputProcess?.enableMigrationDrain();
}

async function setupApiProxy() {
  if (shuttingDown || apiProxy) return;
  const apiOptions = buildApiOptions();
  try {
    const processWithApi = archiverProcess();

    apiProxy = await processWithApi.createApiProxy("unsArchiverApi", apiOptions);
    const apiBasePrefix =
      normalizeBasePrefix(process.env.UNS_API_BASE_PATH as string | undefined) ||
      normalizeBasePrefix(config.uns?.processName);
    const swaggerBasePrefix =
      normalizeBasePrefix(process.env.UNS_SWAGGER_BASE_PATH as string | undefined) || apiBasePrefix;

    // Expose API and swagger under a custom base prefix to avoid clashing with the controller's /api
    const router = (apiProxy as any)?.app?.router;
    const expressApp = (apiProxy as any)?.app?.expressApplication;
    const originalRegister = apiProxy.registerApiEndpoint?.bind(apiProxy);
    const processName = (apiProxy as any)?.processName ?? config.uns.processName;
    const instanceName = (apiProxy as any)?.instanceName ?? "unsArchiverApi";

    if (expressApp && router && apiBasePrefix) {
      expressApp.use(`${apiBasePrefix}/api`, router);
    }
    if (expressApp && swaggerBasePrefix && typeof (apiProxy as any)?.app?.getSwaggerSpec === "function") {
      const swaggerPath = `/${processName}/${instanceName}/swagger.json`;
      expressApp.get(`${swaggerBasePrefix}${swaggerPath}`.replace(/\/{2,}/g, "/"), (_req: any, res: any) =>
        res.json((apiProxy as any).app.getSwaggerSpec())
      );
      const spec = (apiProxy as any).app.swaggerSpec;
      if (spec) {
        spec.servers = [{ url: swaggerBasePrefix || "/" }];
      }
    }
    if (originalRegister) {
      apiProxy.registerApiEndpoint = (apiObject: any) => {
        const rebasedApiEndpoint = apiBasePrefix
          ? `${apiBasePrefix}${apiObject.apiEndpoint}`.replace(/\/{2,}/g, "/")
          : apiObject.apiEndpoint;
        const rebasedSwagger = swaggerBasePrefix
          ? `${swaggerBasePrefix}${apiObject.apiSwaggerEndpoint}`.replace(/\/{2,}/g, "/")
          : apiObject.apiSwaggerEndpoint;
        return originalRegister({
          ...apiObject,
          apiEndpoint: rebasedApiEndpoint,
          apiSwaggerEndpoint: rebasedSwagger,
        });
      };
    }
    const serviceApiInteractions = buildServiceApiInteractions(processName, {
      historian: { topic: CONTROL_TOPIC, asset: CONTROL_ASSET, objectType: CONTROL_OBJECT_TYPE, objectId: CONTROL_OBJECT_ID, attribute: "historian", method: "GET", description: "Five-minute historian view for a mapped table.", handler: () => undefined },
      historianEnable: { topic: CONTROL_TOPIC, asset: CONTROL_ASSET, objectType: CONTROL_OBJECT_TYPE, objectId: CONTROL_OBJECT_ID, attribute: "historian-enable", method: "POST", description: "Five-minute historian view for a mapped table.", handler: () => undefined },
      replay: {
        topic: CONTROL_TOPIC, asset: CONTROL_ASSET, objectType: CONTROL_OBJECT_TYPE,
        objectId: CONTROL_OBJECT_ID, attribute: "replay", method: "GET",
        description: "Durable pause of queue replay, including its in-flight boundary.", handler: () => undefined,
      },
      replayControl: {
        topic: CONTROL_TOPIC, asset: CONTROL_ASSET, objectType: CONTROL_OBJECT_TYPE,
        objectId: CONTROL_OBJECT_ID, attribute: "replay-control", method: "POST",
        description: "Revision-checked durable pause/resume of SQLite, file and legacy replay. New MQTT admission continues within storage limits.", handler: () => undefined,
      },
      targets: {
        topic: CONTROL_TOPIC, asset: CONTROL_ASSET, objectType: CONTROL_OBJECT_TYPE,
        objectId: CONTROL_OBJECT_ID, attribute: "targets", method: "GET",
        description: "Operator-only durable target queue and pause status.", handler: () => undefined,
      },
      targetControl: {
        topic: CONTROL_TOPIC, asset: CONTROL_ASSET, objectType: CONTROL_OBJECT_TYPE,
        objectId: CONTROL_OBJECT_ID, attribute: "target-control", method: "POST",
        description: "Operator-only preview/pause/resume final QuestDB tables. Use requestId and expectedRevision. Controls Archiver writers only.", handler: () => undefined,
      },
      control: {
        topic: CONTROL_TOPIC,
        asset: CONTROL_ASSET,
        objectType: CONTROL_OBJECT_TYPE,
        objectId: CONTROL_OBJECT_ID,
        attribute: "control",
        method: "GET",
        description: "Control archiver (action=pause|resume|status). Default is status.",
        tags: ["archiver", "control"],
        queryParams: [
          {
            name: "action",
            in: "query",
            type: "string",
            required: false,
            description: "pause | resume | status",
            enumValues: ["pause", "resume", "status"],
          },
        ],
        response: {
          statusCode: "200",
          description: "Current or updated archiver control state.",
          contentType: "application/json",
        },
        handler: () => undefined,
      },
      topics: {
        topic: CONTROL_TOPIC,
        asset: CONTROL_ASSET,
        objectType: CONTROL_OBJECT_TYPE,
        objectId: CONTROL_OBJECT_ID,
        attribute: "topics",
        method: "GET",
        description: "Report current subscriptions and queues.",
        tags: ["archiver", "topics"],
        response: {
          statusCode: "200",
          description: "Current archiver topic subscriptions and queue state.",
          contentType: "application/json",
        },
        handler: () => undefined,
      },
      historyImports: {
        topic: CONTROL_TOPIC, asset: CONTROL_ASSET, objectType: CONTROL_OBJECT_TYPE,
        objectId: CONTROL_OBJECT_ID, attribute: "history-imports", method: "GET",
        description: "List configured historical import profiles and recent jobs.",
        tags: ["archiver", "history-import"], handler: () => undefined,
      },
      historyImportControl: {
        topic: CONTROL_TOPIC, asset: CONTROL_ASSET, objectType: CONTROL_OBJECT_TYPE,
        objectId: CONTROL_OBJECT_ID, attribute: "history-import-control", method: "POST",
        description: "Preview a historical database import or start an exact reviewed preview.",
        tags: ["archiver", "history-import"], handler: () => undefined,
      },
      imports: {
        topic: CONTROL_TOPIC, asset: CONTROL_ASSET, objectType: CONTROL_OBJECT_TYPE,
        objectId: CONTROL_OBJECT_ID, attribute: "imports", method: "GET",
        description: "Cached legacy import status. action=inspect&sourceId=<configured-id> schedules a bounded background inspection.",
        tags: ["archiver", "legacy-import"], handler: () => undefined,
      },
      importControl: {
        topic: CONTROL_TOPIC, asset: CONTROL_ASSET, objectType: CONTROL_OBJECT_TYPE,
        objectId: CONTROL_OBJECT_ID, attribute: "import-control", method: "POST",
        description: "Legacy import only: start, pause, resume, cancel. JSON body: action, sourceId, requestId, expectedRevision, confirmSourceClosed, optional expectedOwnerId. Operator format status exposes runtime selectors and launch identity. Start/resume require explicit confirmation that old MQTT/replay writer has exited. No arbitrary path accepted.",
        tags: ["archiver", "legacy-import"], handler: () => undefined,
      },
    });
    await apiProxy.get(
      CONTROL_TOPIC,
      CONTROL_ASSET,
      CONTROL_OBJECT_TYPE,
      CONTROL_OBJECT_ID,
      "control",
      serviceApiInteractions.control.options
    );
    await apiProxy.get(
      CONTROL_TOPIC,
      CONTROL_ASSET,
      CONTROL_OBJECT_TYPE,
      CONTROL_OBJECT_ID,
      "topics",
      serviceApiInteractions.topics.options
    );

    await apiProxy.get(CONTROL_TOPIC, CONTROL_ASSET, CONTROL_OBJECT_TYPE, CONTROL_OBJECT_ID, "historian", serviceApiInteractions.historian.options);
    await apiProxy.post(CONTROL_TOPIC, CONTROL_ASSET, CONTROL_OBJECT_TYPE, CONTROL_OBJECT_ID, "historian-enable", serviceApiInteractions.historianEnable.options);
    await publishArchiverServiceMetadata();

    await apiProxy.get(CONTROL_TOPIC, CONTROL_ASSET, CONTROL_OBJECT_TYPE, CONTROL_OBJECT_ID,
      "imports", serviceApiInteractions.imports.options);
    await apiProxy.post(CONTROL_TOPIC, CONTROL_ASSET, CONTROL_OBJECT_TYPE, CONTROL_OBJECT_ID,
      "import-control", { ...serviceApiInteractions.importControl.options,
        requestBody: { required: true, description: "Legacy import command", schema: importCommandSchema } });

    await apiProxy.get(CONTROL_TOPIC, CONTROL_ASSET, CONTROL_OBJECT_TYPE, CONTROL_OBJECT_ID,
      "targets", { ...serviceApiInteractions.targets.options, operatorOperations: targetStatusOperatorOperations });
    await apiProxy.post(CONTROL_TOPIC, CONTROL_ASSET, CONTROL_OBJECT_TYPE, CONTROL_OBJECT_ID,
      "target-control", { ...serviceApiInteractions.targetControl.options,
        operatorOperations: targetControlOperatorOperations,
        requestBody: { required: true, description: "Preview or revision-checked target pause/resume command", schema: targetCommandOpenApiSchema } });
    await apiProxy.get(CONTROL_TOPIC, CONTROL_ASSET, CONTROL_OBJECT_TYPE, CONTROL_OBJECT_ID,
      "replay", { ...serviceApiInteractions.replay.options, operatorOperations: replayStatusOperations });
    await apiProxy.post(CONTROL_TOPIC, CONTROL_ASSET, CONTROL_OBJECT_TYPE, CONTROL_OBJECT_ID,
      "replay-control", { ...serviceApiInteractions.replayControl.options, operatorOperations: replayCommandOperations,
        requestBody: { required: true, description: "Durable replay pause/resume", schema: replayCommandOpenApiSchema } });
    if (historyApi) {
      await apiProxy.get(CONTROL_TOPIC, CONTROL_ASSET, CONTROL_OBJECT_TYPE, CONTROL_OBJECT_ID,
        "history-imports", { ...serviceApiInteractions.historyImports.options,
          operatorOperations: historicalImportStatusOperations });
      await apiProxy.post(CONTROL_TOPIC, CONTROL_ASSET, CONTROL_OBJECT_TYPE, CONTROL_OBJECT_ID,
        "history-import-control", { ...serviceApiInteractions.historyImportControl.options,
          operatorOperations: historicalImportOperations,
          requestBody: { required: true, description: "Historical import preview or start", schema: historicalImportOpenApiSchema } });
    }
    apiProxy.event.on("apiGetEvent", handleApiGetEvent);
    apiProxy.event.on("apiPostEvent", handleImportPostEvent);
    apiProxy.event.on("error", (err: any) => {
      const reason = err instanceof Error ? err.message : String(err);
      logger.error(`API proxy error: ${reason}, scheduling restart...`);
      scheduleApiProxyRestart();
    });
    advertiseArchiverReadiness();
    logger.info("Archiver control and legacy import APIs ready.");
  } catch (err) {
    const reason = err instanceof Error ? err.message : String(err);
    logger.error(`Failed to start archiver control API: ${reason}`);
  }
}

function scheduleApiProxyRestart() {
  if (shuttingDown || apiRestartScheduled) return;
  apiRestartScheduled = true;
  apiRestartTimer = setTimeout(async () => {
    if (shuttingDown) return;
    apiRestartScheduled = false;
    apiProxy = undefined;
    await setupApiProxy();
  }, 5000);
}

function buildApiOptions(): IApiProxyOptions {
  if (config.uns?.jwksWellKnownUrl) {
    return {
      jwks: {
        wellKnownJwksUrl: config.uns.jwksWellKnownUrl,
        ...(config.uns.kidWellKnownUrl ? { activeKidUrl: config.uns.kidWellKnownUrl } : {}),
      },
    };
  }
  const jwtSecret = process.env.UNS_API_JWT_SECRET?.trim();
  if (!jwtSecret) {
    throw new Error(
      "API authentication is not configured. Set uns.jwksWellKnownUrl or UNS_API_JWT_SECRET.",
    );
  }
  return {
    jwtSecret,
  };
}

async function handleApiGetEvent(event: any) {
  const path = event?.req?.path ?? "";
  const action = (event?.req?.query?.action as string | undefined)?.toLowerCase();
  try {
    if (path.endsWith("/historian")) { await historianEvent(event, false); return; }
    if (path.endsWith("/history-imports") && historyApi) { historyApi.get(event); return; }
    if (path.endsWith("/replay")) { replayApi.get(event); return; }
    if (path.endsWith("/targets")) { targetApi.get(event); return; }
    if (path.endsWith("/imports")) {
      importApi.get(event);
      return;
    }
    if (path.endsWith("/control")) {
      if (action && action !== "status" && !queuedCommandsAllowed()) {
        event.res.status(409).json({ error: "Archiver control is fenced by a queued handover." }); return;
      }
      event.res.json(storedControlStatus(action));
      return;
    }
    if (path.endsWith("/topics")) {
      const queueStatus = storedControlStatus();
      event.res.json({
        activeTopics,
        topicMetadataCount: Object.keys(topicMetadata ?? {}).length,
        topicAdmission: archiveTopicAdmission.snapshot(),
        ...queueStatus,
        targetJournal: targetJournal.snapshot(),
        retainedStore: retainedStore.binding ? {storeId:retainedStore.binding.storeId,generation:retainedStore.binding.generation,operationId:retainedStore.binding.operationId,format:retainedStore.binding.format} : null,
      replayControl: replayControl?.snapshot(),
        storedReplay: storedReplay.diagnostics(),
        legacyImports: legacyImports.status(),
        inputReadiness: currentInputReadiness(),
        archiveWriteHealth: assessArchiveWriteHealth(questDbWriter.getBatchDiagnostics(), ingestQueue?.snapshot(), ingestionPaused || replayControl?.paused === true, new Date(), storedReplay.snapshot()),
        questDbBatch: questDbWriter.getBatchDiagnostics(),
        ingestQueue: ingestQueue?.snapshot(),
        processedEventIdsSize: processedEventIds.size,
        entityIdentity: {
          enabled: identityEnrichmentEnabled,
          retryMaxAgeMs: identityResolutionRetryMaxAgeMs,
          cache: identityBindingClient?.snapshot() ?? null,
          ...identityDiagnostics,
        },
        lastTopicsRefreshAt: lastTopicsRefreshAt ? new Date(lastTopicsRefreshAt).toISOString() : null,
      });
      return;
    }
    event.res.status(404).json({ error: "Unknown control endpoint" });
  } catch (err) {
    const reason = err instanceof Error ? err.message : String(err);
    event.res.status(500).json({ error: reason });
  }
}

async function handleImportPostEvent(event: any) {
  if (!queuedCommandsAllowed()) {
    event.res.status(409).json({ error: "Archiver control is fenced by a queued handover." }); return;
  }
  if (event?.req?.path?.endsWith("/historian-enable")) { await historianEvent(event, true); return; }
  if (event?.req?.path?.endsWith("/history-import-control") && historyApi) { await historyApi.post(event); return; }
  if (event?.req?.path?.endsWith("/replay-control")) { replayApi.post(event); return; }
  if (event?.req?.path?.endsWith("/target-control")) { await targetApi.post(event); return; }
  if (!event?.req?.path?.endsWith("/import-control")) {
    event.res.status(404).json({ error: "unknown-import-endpoint" }); return;
  }
  await importApi.post(event);
}

/**
 * Subscribes the MQTT client to the specified topics.
 * MAKE SURE to change instanceName of the UnsProxy to unsArchiverInputDev if testing locally
 * @param topics - The list of topics to subscribe to
 */
async function subscribeToTopics(topics: string[]) {
  if (shuttingDown || mqttInput && !queuedCommandsAllowed()) return;
  // Topic filters
  const ds = config.questdb.dataStorage;
  const topicFilters: string[] = ds.map((item) => item.topic);

  const hasWildcards = topicFilters.some((filter) => filter.includes("#") || filter.includes("+"));

  // If we already subscribe to broad wildcard filters (recommended), adding concrete active topics is redundant
  // and can cause duplicate deliveries on some brokers.
  const dataTopics = hasWildcards
    ? topicFilters.filter(Boolean)
    : Array.from(
        new Set([
          ...topicFilters,
          ...(topics ?? []).filter((topic) => topicFilters.some((topicFilter) => TopicMatcher.matches(topicFilter, topic))),
        ]),
      ).filter(Boolean);
  const requestedTopics = identityEnrichmentEnabled
    ? Array.from(new Set([...dataTopics, ENTITY_BINDING_INVALIDATION_TOPIC]))
    : dataTopics;

  const desiredTopics = minimizeSubscriptionFilters(requestedTopics);
  const controlTopics = identityEnrichmentEnabled ? [ENTITY_BINDING_INVALIDATION_TOPIC] : [];
  const proxyTopics = persistentInput ? controlTopics : desiredTopics;

  if (desiredTopics.length < requestedTopics.length) {
    logger.info(
      `Reduced MQTT subscriptions from ${requestedTopics.length} to ${desiredTopics.length} by removing overlapping topic filters.`,
    );
  }

  if (desiredTopics.length === 0) {
    logger.warn("No topics to subscribe after filtering; skipping subscribe.");
    return;
  }

  const infraChannel = resolveMqttChannel(config.infra);
  const inputChannel = resolveMqttChannel(config.infra, config.input);

  if (!mqttInput) {
    const unsProxyProcess = archiverProcess();
    if (persistentInput) {
      if ([inputChannel.clientId, infraChannel.clientId].includes(persistentInput.clientId))
        throw Error("The persistent telemetry session needs a distinct client ID from the control connections.");
      const dataFilters = minimizeSubscriptionFilters(topicFilters);
      const priorSession = targetJournal.getInputSessionCheckpoint();
      durableReceiver = new DurableMqttInput({
        ...persistentInput, channel: inputChannel, topics: dataFilters,
        async admit(topic, payload) {
          if (!dataFilters.some(filter => TopicMatcher.matches(filter, topic)) || !archiveTopicAdmission.accepts(topic)) return;
          const message = payload.toString();
          const packet = UnsPacket.parseMqttPacket(message);
          if (!packet?.message.data && !packet?.message.table) return;
          const event = {topic, message, _archiverOccurrenceId: randomUUID()};
          saveEventToFileSync(event, event._archiverOccurrenceId);
        },
        onSubscriptions(subscriptions) {
          unsProxyProcess.reportMqttSubscriptions("unsArchiverDurableInput", subscriptions);
        },
        onReady(ready) {
          if (ready) targetJournal.confirmInputSession(durableReceiver!.checkpoint);
          inputSubscriptionsConfirmed = ready;
          inputObservationAt = Date.now();
          publishInputReadinessChange(true);
        },
        onFailure(error) {
          queuedAcceptanceFailed = true;
          logger.error(`Persistent archive intake failed: ${error.message}`);
        },
      });
      if (priorSession !== undefined && priorSession !== durableReceiver.checkpoint)
        throw Error("Stored MQTT session belongs to a different input configuration.");
    }
    mqttInput = await unsProxyProcess.createUnsMqttProxy(
      inputChannel.host,
      "unsArchiverInput",
      config.uns.instanceMode!,
      config.uns.handover!,
      {
        ...mqttChannelParameters(inputChannel),
        handoverStateContract: createApplicationHandoverContract("archiver-raw-input-v1", {
          topics: desiredTopics,
          mode: "raw-uns-packet",
        }),
        mqttSubToTopics: proxyTopics,
        subscribeThrottlingDelay: 0,
        ...(managedQueuedInput && !persistentInput ? { managedInput: true } : {}),
        ...{ queuedHandoverQos0Input: managedQueuedInput && !persistentInput ? true as const : undefined },
      }
    );
    mqttInput.event.on("mqttProxyStatus", event => {
      if (persistentInput || event.event !== "mqtt-subscriptions-ready") return;
      inputSubscriptionsConfirmed = event.value === 1;
      inputObservationAt = Date.now();
      publishInputReadinessChange(true);
    });
    const receivedEvent = (incoming: { topic: string; message: string }) => ({
      topic: incoming.topic, message: incoming.message, _archiverOccurrenceId: randomUUID(),
    });
    const handleIncoming = (mqttEvent: ReturnType<typeof receivedEvent>) => {
      if (mqttEvent.topic === ENTITY_BINDING_INVALIDATION_TOPIC) {
        handleEntityBindingInvalidation(mqttEvent.message);
        return;
      }
      if (!archiveTopicAdmission.accepts(mqttEvent.topic)) return;
      const eventId = generateEventId(mqttEvent);
      if (queuedSourceClosing || queuedTarget && !archiverCanWrite()) {
        const packet = UnsPacket.parseMqttPacket(mqttEvent.message);
        if (packet?.message.data || packet?.message.table) saveEventToFileSync(mqttEvent, eventId);
      } else {
        ingestQueue!.enqueue({ id: eventId, value: mqttEvent, bytes: estimateMqttEventBytes(mqttEvent) });
      }
    };
    if (durableReceiver) {
      mqttInput.event.on("input", incoming => {
        if (incoming.topic === ENTITY_BINDING_INVALIDATION_TOPIC) handleEntityBindingInvalidation(incoming.message);
      });
      if (!queuedTarget && !queuedRecovery) {
        const receiver = durableReceiver;
        const timer = setInterval(() => {
          if (shuttingDown || queuedSourceClosing) { clearInterval(timer); return; }
          if (!inputProcess?.isActive()) return;
          clearInterval(timer);
          void receiver.open(targetJournal.getInputSessionCheckpoint() !== undefined).catch(error => logger.error(`Persistent input failed to open: ${error.message}`));
        }, 50);
        timer.unref();
      }
    } else if (managedQueuedInput) {
      (mqttInput as QueuedGapProxy).setInputHandler(async incoming => {
        try { handleIncoming(receivedEvent(incoming)); }
        catch (error) { queuedAcceptanceFailed = true; throw error; }
      });
    } else mqttInput.event.on("input", incoming => {
      const mqttEvent = receivedEvent(incoming);
      try { handleIncoming(mqttEvent); }
      catch (error) {
        logger.error(`Failed to enqueue MQTT event: ${errorMessage(error)}`);
        void saveEventToFile(mqttEvent, generateEventId(mqttEvent))
          .catch(() => logger.error("MQTT event persistence failed; acceptance not confirmed."));
      }
    });
    inputHandlerInstalled = true;
    subscribedTopicFilters = proxyTopics;
    await publishQuestDbMapping();
  } else {
    const delta = subscriptionDelta(subscribedTopicFilters, proxyTopics);
    if (delta.unsubscribe.length > 0) {
      mqttInput.unsubscribeAsync(delta.unsubscribe);
    }
    if (delta.subscribe.length > 0) {
      mqttInput.subscribeAsync(delta.subscribe);
    }
    subscribedTopicFilters = delta.next;
  }
  advertiseArchiverReadiness();
}

function handleEntityBindingInvalidation(message: unknown): void {
  let decoded: unknown;
  try {
    decoded = JSON.parse(Buffer.isBuffer(message) ? message.toString("utf8") : String(message ?? ""));
  } catch {
    logger.warn("Ignored malformed entity binding invalidation payload.");
    return;
  }
  const invalidation = parseEntityBindingInvalidation(decoded);
  if (!invalidation) {
    logger.warn("Ignored invalid entity binding invalidation payload.");
    return;
  }
  if (invalidation.scopeKey !== DEFAULT_ENTITY_SCOPE_KEY) return;
  if (!isNewerBindingRevision(
    invalidation.bindingRevision,
    identityDiagnostics.lastBindingInvalidationRevision,
  )) return;
  const invalidatedEntries = identityBindingClient?.invalidateTopics(invalidation.topicPaths) ?? 0;
  identityDiagnostics.bindingInvalidations += 1;
  identityDiagnostics.invalidatedCacheEntries += invalidatedEntries;
  identityDiagnostics.lastBindingInvalidationRevision = invalidation.bindingRevision;
  identityDiagnostics.lastBindingInvalidationAt = new Date().toISOString();
  logger.info(
    `Applied entity binding revision ${invalidation.bindingRevision}; invalidated ${invalidatedEntries} cached resolution(s) across ${invalidation.topicPaths.length} topic path(s).`,
  );
}

/**
 * Refreshes active topics and updates MQTT subscriptions if topics have changed.
 */
function refreshActiveTopics(): Promise<void> {
  if (shuttingDown) return Promise.resolve();
  if (activeTopicsRefreshPromise) return activeTopicsRefreshPromise;

  activeTopicsRefreshPromise = (async () => {
    try {
      const { topics, metaByTopic, source } = await ActiveUnsTopics.getActiveUnsTopics();
      if (shuttingDown) return;
      // Fallback data supports startup continuity, never removal authority.
      if (source !== "controller") {
        activeTopicsAuthoritative = false;
        return;
      }
      activeTopicsAuthoritative = true;
      const newActiveTopics = canonicalizeTopics(topics);
      if (newActiveTopics.join("\u0000") !== activeTopics.join("\u0000")) {
        logger.info("Active topic registry changed. Updating active-topic gate and MQTT subscriptions.");
        topicObservations.reconcile(newActiveTopics);
        activeTopics = newActiveTopics;
        topicMetadata = metaByTopic;
        rebuildActiveTopicSet();
        await publishQuestDbMapping();
        await subscribeToTopics(activeTopics);
        await flushInactiveBuffer();
      } else {
        topicMetadata = metaByTopic;
        rebuildActiveTopicSet();
        await flushInactiveBuffer();
      }
      activeTopicsReady = true;
      lastTopicsRefreshAt = Date.now();
      requestStoredEventReplay();
    } catch (error: any) {
      activeTopicsAuthoritative = false;
      logger.error(`Failed to refresh active topics: ${error.message}`);
    }
  })().finally(() => {
    activeTopicsRefreshPromise = null;
  });

  return activeTopicsRefreshPromise;
}

/**
 * Processes a single MQTT event.
 * @param mqttEvent - The MQTT event to process.
 * @param fromStorage - Indicates if the event is from storage.
 * @returns A boolean indicating success or failure.
 */
function recordIdentityOutcome(outcome: string): void {
  identityDiagnostics.lastOutcome = outcome;
  identityDiagnostics.lastOutcomeAt = new Date().toISOString();
  switch (outcome) {
    case "resolved": identityDiagnostics.resolved += 1; break;
    case "unresolved": identityDiagnostics.legacyUnresolved += 1; break;
    case "ambiguous": identityDiagnostics.legacyAmbiguous += 1; break;
    case "inexact": identityDiagnostics.legacyInexact += 1; break;
    case "invalid": identityDiagnostics.legacyInvalid += 1; break;
    case "retry": identityDiagnostics.retryQueued += 1; break;
    case "retry-expired": identityDiagnostics.retryExpired += 1; break;
  }
}

function resolvePacketEventTime(unsPacket: any): string | null {
  const raw = unsPacket.message.table?.time ?? unsPacket.message.data?.time;
  if (typeof raw !== "string" && typeof raw !== "number" && !(raw instanceof Date)) return null;
  const parsed = raw instanceof Date ? raw : new Date(raw);
  return Number.isNaN(parsed.getTime()) ? null : parsed.toISOString();
}

async function resolveEntityIdentityForWrite(
  mqttEvent: ArchiverMqttEvent,
  topic: string,
  unsPacket: any,
): Promise<{ retry: boolean; evidence: QuestDbEntityIdentityEvidence | null }> {
  if (!identityEnrichmentEnabled) return { retry: false, evidence: null };
  const eventTime = resolvePacketEventTime(unsPacket);
  if (!eventTime) {
    recordIdentityOutcome("invalid");
    return { retry: false, evidence: null };
  }

  const persistedEvidence = resolvedEnvelopeEvidence(mqttEvent._archiverIdentity, topic, eventTime);
  if (persistedEvidence) {
    recordIdentityOutcome("resolved");
    return { retry: false, evidence: persistedEvidence };
  }

  let decision;
  try {
    if (!identityBindingClient) throw new Error("Controller identity binding client is unavailable");
    const result = await identityBindingClient.resolveTopic(topic, eventTime);
    decision = decideEntityResolution(
      { topic, eventTime, resolution: result.resolution, persistedEnvelope: mqttEvent._archiverIdentity },
      { now: new Date().toISOString(), retryMaxAgeMs: identityResolutionRetryMaxAgeMs },
    );
  } catch (controllerError) {
    identityDiagnostics.controllerUnavailable += 1;
    decision = decideEntityResolution(
      { topic, eventTime, controllerError, persistedEnvelope: mqttEvent._archiverIdentity },
      { now: new Date().toISOString(), retryMaxAgeMs: identityResolutionRetryMaxAgeMs },
    );
  }

  if (decision.action === "retry") {
    mqttEvent._archiverIdentity = decision.envelope;
    recordIdentityOutcome("retry");
    return { retry: true, evidence: null };
  }
  if (decision.action === "enriched-write") {
    mqttEvent._archiverIdentity = decision.envelope;
    recordIdentityOutcome("resolved");
    return { retry: false, evidence: decision.evidence };
  }

  delete mqttEvent._archiverIdentity;
  recordIdentityOutcome(decision.reason);
  return { retry: false, evidence: null };
}

async function processEvent(
  mqttEvent: ArchiverMqttEvent,
  fromStorage = false,
  options?: { bypassActiveTopicCheck?: boolean }
): Promise<boolean> {
  const inputTopic = mqttEvent.topic ?? "";
  const traceIngest = traceIngestEnabled;

  try {
    if (traceIngest) {
      const size =
        typeof mqttEvent.message === "string"
          ? mqttEvent.message.length
          : Buffer.isBuffer(mqttEvent.message)
            ? mqttEvent.message.length
            : JSON.stringify(mqttEvent.message ?? "").length;
      logger.info(
        `[trace][ingest] rx topic='${String(inputTopic)}' size=${size} fromStorage=${fromStorage} at=${new Date().toISOString()}`,
      );
    }

    // Generate a unique ID for the event
    const eventId = generateEventId(mqttEvent);

    if (ingestionPaused) {
      await saveEventToFile(mqttEvent, eventId);
      logger.debug("Archiver paused; event queued to local storage.");
      return true;
    }

    // A completed event can be discarded, but a stored event that overlaps an
    // active live write must remain on disk until the in-flight write resolves.
    const deduplication = resolveEventDeduplicationDisposition(
      processedEventIds.has(eventId),
      inflightEventIds.has(eventId),
      fromStorage,
    );
    if (deduplication === "defer-inflight") {
      logger.debug("Stored event replay deferred an event that is still in flight.");
      return false;
    }
    if (deduplication === "skip-confirmed") {
      if (traceIngest) {
        logger.info(`[trace][ingest] dup_skip eventId=${eventId} topic='${String(inputTopic)}'`);
      } else {
        logger.info(`Event with ID ${eventId} on topic '${inputTopic}' has already been processed. Skipping.`);
      }
      return true;
    }
    inflightEventIds.add(eventId);
    const storage = TopicMatcher.findStorage(config, inputTopic);
    if (!storage) {
      logger.debug(`No matching table for topic ${inputTopic}`);
      inflightEventIds.delete(eventId);
      return true; // No need to retry
    }
    const matchingTable = storage.tablePrefix;

    const normalizedInputTopic = sanitizeTopicName(String(inputTopic ?? ""));
    const isActiveTopic = activeTopicSet.has(normalizedInputTopic);
    const bypassActive = !!options?.bypassActiveTopicCheck;
    if (!bypassActive && !isActiveTopic) {
      if (traceIngest) {
        logger.info(
          `[trace][buffer] inactive topic='${normalizedInputTopic}' eventId=${eventId} fromStorage=${fromStorage} activeTopicsCount=${activeTopicSet.size}`,
        );
      }

      if (fromStorage) {
        if (isInactiveBufferSpill(mqttEvent)) {
          // Earlier builds persisted packets after their inactive metadata
          // grace period. If still inactive, acknowledge the legacy event.
          inflightEventIds.delete(eventId);
          return true;
        }
        // Keep the file in storage for later retry after topics refresh.
        inflightEventIds.delete(eventId);
        return false;
      }

      // Bridge registration briefly; unknown topics still expire under the existing limits.
      await bufferInactiveEvent(normalizedInputTopic, mqttEvent, eventId);
      inflightEventIds.delete(eventId);
      return true;
    }


    // Handle UNS packet
    const unsPacket = UnsPacket.parseMqttPacket(mqttEvent.message);
    if (!unsPacket) {
      logger.warn(`Dropping invalid/unsupported UNS packet on topic '${inputTopic}'.`);
      inflightEventIds.delete(eventId);
      return true;
    }

    if (!unsPacket.message.data && !unsPacket.message.table) {
      logger.debug(`Dropping non data/table UNS packet on topic '${inputTopic}'.`);
      inflightEventIds.delete(eventId);
      return true;
    }

    let mappingUpdated = false;
    if (unsPacket.message.data) {
      mappingUpdated = recordObservedDataGroup(inputTopic, "data", unsPacket.message.data.dataGroup) || mappingUpdated;
    }
    if (unsPacket.message.table) {
      mappingUpdated = recordObservedDataGroup(inputTopic, "table", unsPacket.message.table.dataGroup) || mappingUpdated;
    }
    if (mappingUpdated) {
      await publishQuestDbMapping();
    }

    const meta =
      topicMetadata[inputTopic] ??
      topicMetadata[sanitizeTopicName(inputTopic)] ??
      undefined;

    const ingestMode = resolveIngestMode(storage, unsPacket);

    if (traceIngest) {
      const kind = unsPacket.message.table ? "table" : unsPacket.message.data ? "data" : "other";
      const group = unsPacket.message.table?.dataGroup ?? unsPacket.message.data?.dataGroup ?? "";
      const time = unsPacket.message.table?.time ?? unsPacket.message.data?.time ?? "";
      const intervalStart = (unsPacket.message.table as any)?.intervalStart ?? (unsPacket.message.data as any)?.intervalStart ?? null;
      const intervalEnd = (unsPacket.message.table as any)?.intervalEnd ?? (unsPacket.message.data as any)?.intervalEnd ?? null;
      const windowStart = (unsPacket.message.table as any)?.windowStart ?? (unsPacket.message.data as any)?.windowStart ?? null;
      const windowEnd = (unsPacket.message.table as any)?.windowEnd ?? (unsPacket.message.data as any)?.windowEnd ?? null;
      const deleted = (unsPacket.message.table as any)?.deleted ?? (unsPacket.message.data as any)?.deleted ?? false;
      const tableColumns = (unsPacket.message.table as any)?.columns;
      const colsCount =
        tableColumns && typeof tableColumns === "object" && !Array.isArray(tableColumns)
          ? Object.keys(tableColumns).length
          : 0;
      logger.info(
        `[trace][ingest] parsed eventId=${eventId} kind=${kind} mode=${ingestMode ?? ""} tablePrefix=${matchingTable} dataGroup='${group}' time='${time}' interval=[${String(intervalStart)},${String(intervalEnd)}] window=[${String(windowStart)},${String(windowEnd)}] deleted=${deleted} cols=${colsCount}`,
      );
    }

    const entityIdentity = await resolveEntityIdentityForWrite(mqttEvent, String(inputTopic), unsPacket);
    if (entityIdentity.retry) {
      inflightEventIds.delete(eventId);
      if (!fromStorage) await saveEventToFile(mqttEvent, eventId);
      return false;
    }

    await questDbWriter.writeUnsPacket(
      unsPacket,
      matchingTable,
      inputTopic,
      meta,
      ingestMode,
      entityIdentity.evidence ?? undefined,
      { occurrenceId: eventId },
    );

    if (traceIngest) {
      logger.info(`[trace][ingest] wrote eventId=${eventId} topic='${String(inputTopic)}' at=${new Date().toISOString()}`);
    }

    // Mark the event as processed
    processedEventIds.add(eventId);
    inflightEventIds.delete(eventId);
    if (processedEventIds.size > PROCESSED_EVENTS_CACHE_SIZE) {
      const oldestEntry = processedEventIds.values().next();
      if (!oldestEntry.done) {
        processedEventIds.delete(oldestEntry.value);
      }
    }

    return true;
  } catch (error: any) {
    // Release inflight guard on failure
    try {
      const eventId = generateEventId(mqttEvent);
      inflightEventIds.delete(eventId);
    } catch {
      // ignore
    }

    logger.error(`Error processing event: ${error?.message ?? String(error)}`);
    // Never bypass a bounded target-journal failure with an unbounded file fallback.
    // Stored replay retains its original file; live input reports failed acceptance.
    if (error instanceof TargetStorageError) throw error;
    if (error instanceof NonRetryableError) {
      logger.warn(`Dropping non-retryable event on topic '${inputTopic}': ${error.message}`);
      return true;
    }
    if (!fromStorage) {
      await saveEventToFile(mqttEvent, generateEventId(mqttEvent));
    }
    return false;
  }
}

async function ensureEventStorageDirectories(): Promise<void> {
  await fs.mkdir(EVENT_STORAGE_DIR, { recursive: true });
  await fs.mkdir(FAILED_EVENT_STORAGE_DIR, { recursive: true });
}

/**
 * Processes a bounded disk batch when the active-topic registry is ready and
 * the live MQTT queue still has its reserved headroom.
 */
async function processStoredEvents(): Promise<void> {
  if (ingestionPaused || replayControl?.paused || shuttingDown || queuedSourceClosing) return;
  await storedReplay.run();
}

/**
 * Generates a unique ID for the event.
 * @param mqttEvent - The MQTT event.
 * @returns A unique string ID.
 */
function generateEventId(mqttEvent: { topic: any; message: any; [key: string]: unknown }): string {
  return occurrenceId(mqttEvent);
}

function storedControlStatus(action?: string) {
  return storedReplayControlStatus(action, {
    getPaused: () => ingestionPaused,
    setPaused: (paused) => { targetJournal.setGlobalPaused(paused); ingestionPaused = paused; },
    requestReplay: requestStoredEventReplay,
    snapshot: () => storedReplay.snapshot(),
  });
}

function requestStoredEventReplay(): void {
  void processStoredEvents().catch(() => {
    logger.warn("Stored event replay request failed.");
  });
}

/**
 * Saves an event to a local file for later processing.
 * @param mqttEvent - The MQTT event to save.
 * @param eventId - The unique ID of the event.
 */
async function saveEventToFile(mqttEvent: any, eventId: string) {
  saveEventToFileSync(mqttEvent, eventId);
}

function saveEventToFileSync(mqttEvent: any, eventId: string): void {
  try {
    persistEventFile(EVENT_STORAGE_DIR, { ...mqttEvent, id: eventId }, eventId);
    if (persistentInput) newestEventFile = path.join(EVENT_STORAGE_DIR, eventId + ".event");
    lastDurableFileAt = Date.now();
    fallbackStorageError = null;
  } catch (error) {
    fallbackStorageError = "Event file persistence failed; disk acceptance is not confirmed.";
    if (managedQueuedInput) queuedAcceptanceFailed = true;
    logger.error(fallbackStorageError);
    throw error;
  }
}

/**
 * Cleans up resources before exiting the application.
 */
async function cleanup() {
  try {
    await archiverShutdown.drain();
    logger.warn("Cleanup completed. Exiting application.");
    process.exit(0);
  } catch (error) {
    logger.error(`Cleanup failed: ${errorMessage(error)}`);
    process.exit(1);
  }
}

process.on("SIGINT", cleanup);
process.on("SIGTERM", cleanup);
