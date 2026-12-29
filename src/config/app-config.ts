/* Auto-generated. Do not edit by hand. */
export interface ProjectAppConfig {
    uns: {
        graphql: string;
        rest: string;
        /** Bearer token used for service-to-service access to the UNS instance. */
        token?: string | undefined;
        /** Email used when authenticating to graphql endpoint of the UNS instance. */
        email?: string | undefined;
        /** Password or secret value paired with the UNS email. */
        password?: string | undefined;
        instanceMode?: "wait" | "force" | "handover";
        /** Process name used in MQTT topics and logs. */
        processName: string;
        /** Public description of this instance's role, inputs and outputs for operators and MCP. Use plain text without credentials or secret references. */
        instanceDescription?: string | undefined;
        handover?: boolean;
        /** Opt-in controller-correlated MQTT handover protocol. */
        handoverProtocol?: ("correlated-v1" | "correlated-v2") | undefined;
        /** Optional PM2/controller supervisor guard settings for this RTT instance. */
        supervisor?: {
            /** Enable controller/PM2 supervisor handling for this RTT instance. */
            enabled?: boolean;
            /** Let PM2 restart the process when it exits unexpectedly. */
            restartOnExit?: boolean;
            /** Optional PM2 memory restart limit in megabytes. */
            maxMemoryMb?: number | undefined;
            /** Let the controller auto-start this instance when required system-service runtime signals are absent. */
            restartOnUnhealthy?: boolean;
            /** How long runtime signals must stay unhealthy before the controller supervisor can act. */
            unhealthyAfterMs?: number;
            /** Minimum time between controller supervisor restart attempts for this instance. */
            restartCooldownMs?: number;
        } | undefined;
        /** Additional instance data for portable backup and restore, relative to the instance directory. */
        backup?: {
            files: ({
                kind: "file" | "sqlite";
                required: boolean;
                path: string;
            } | {
                kind: "file" | "sqlite";
                required: boolean;
                pathFrom: string;
            })[];
        } | undefined;
        jwksWellKnownUrl?: string | undefined;
        kidWellKnownUrl?: string | undefined;
        env?: "dev" | "staging" | "test" | "prod";
    };
    logging?: {
        adapter?: string;
        host: string;
        port?: number;
        level?: "error" | "warn" | "info" | "http" | "verbose" | "debug" | "silly";
    } | undefined;
    input?: {
        host?: string | undefined;
        hosts?: string[] | undefined;
        servers?: {
            host: string;
            port?: number | undefined;
            protocol?: ("mqtt" | "mqtts" | "ws" | "wss" | "tcp" | "ssl") | undefined;
        }[] | undefined;
        port?: number | undefined;
        protocol?: ("mqtt" | "mqtts" | "ws" | "wss" | "tcp" | "ssl") | undefined;
        username?: string | undefined;
        password?: string | undefined;
        clientId?: string | undefined;
        clean?: boolean | undefined;
        keepalive?: number | undefined;
        connectTimeout?: number | undefined;
        reconnectPeriod?: number | undefined;
        reconnectOnConnackError?: boolean | undefined;
        resubscribe?: boolean | undefined;
        queueQoSZero?: boolean | undefined;
        rejectUnauthorized?: boolean | undefined;
        properties?: {
            sessionExpiryInterval?: number | undefined;
            receiveMaximum?: number | undefined;
            maximumPacketSize?: number | undefined;
            topicAliasMaximum?: number | undefined;
            requestResponseInformation?: boolean | undefined;
            requestProblemInformation?: boolean | undefined;
            userProperties?: {
                [x: string]: string;
            } | undefined;
        } | undefined;
        ca?: string | undefined;
        cert?: string | undefined;
        key?: string | undefined;
        servername?: string | undefined;
    } | undefined;
    output?: {
        host?: string | undefined;
        hosts?: string[] | undefined;
        servers?: {
            host: string;
            port?: number | undefined;
            protocol?: ("mqtt" | "mqtts" | "ws" | "wss" | "tcp" | "ssl") | undefined;
        }[] | undefined;
        port?: number | undefined;
        protocol?: ("mqtt" | "mqtts" | "ws" | "wss" | "tcp" | "ssl") | undefined;
        username?: string | undefined;
        password?: string | undefined;
        clientId?: string | undefined;
        clean?: boolean | undefined;
        keepalive?: number | undefined;
        connectTimeout?: number | undefined;
        reconnectPeriod?: number | undefined;
        reconnectOnConnackError?: boolean | undefined;
        resubscribe?: boolean | undefined;
        queueQoSZero?: boolean | undefined;
        rejectUnauthorized?: boolean | undefined;
        properties?: {
            sessionExpiryInterval?: number | undefined;
            receiveMaximum?: number | undefined;
            maximumPacketSize?: number | undefined;
            topicAliasMaximum?: number | undefined;
            requestResponseInformation?: boolean | undefined;
            requestProblemInformation?: boolean | undefined;
            userProperties?: {
                [x: string]: string;
            } | undefined;
        } | undefined;
        ca?: string | undefined;
        cert?: string | undefined;
        key?: string | undefined;
        servername?: string | undefined;
        /** Storage request for raw Data and Table telemetry. Override with data.archive or table.archive. Use always for events and exact sampling. */
        archive?: ({
            /** Store every sample, including unchanged values. */
            mode: "always";
        } | {
            /** Store the first sample, changes and periodic confirmations. */
            mode: "onChange";
            /** Write the first actual sample at or after this many seconds since the last write (1 to 86400). No data is invented during outages. */
            heartbeatSeconds: number;
        }) | undefined;
        /** Opt-in MQTT output persistence; does not persist input subscriptions. */
        publishQueue?: {
            enabled?: boolean;
            mode: "buffered" | "durable";
            storage?: "local" | "runtime";
            directory: string;
            maxRecords?: number;
            maxBytes?: number;
            memoryRecords?: number;
            memoryBytes?: number;
            maxMessageBytes?: number;
            maxDiskBytes?: number;
            minFreeBytes?: number;
            retryIntervalMs?: number;
            publishTimeoutMs?: number;
        } | undefined;
    } | undefined;
    infra: {
        host?: string | undefined;
        hosts?: string[] | undefined;
        servers?: {
            host: string;
            port?: number | undefined;
            protocol?: ("mqtt" | "mqtts" | "ws" | "wss" | "tcp" | "ssl") | undefined;
        }[] | undefined;
        port?: number | undefined;
        protocol?: ("mqtt" | "mqtts" | "ws" | "wss" | "tcp" | "ssl") | undefined;
        username?: string | undefined;
        password?: string | undefined;
        clientId?: string | undefined;
        clean?: boolean | undefined;
        keepalive?: number | undefined;
        connectTimeout?: number | undefined;
        reconnectPeriod?: number | undefined;
        reconnectOnConnackError?: boolean | undefined;
        resubscribe?: boolean | undefined;
        queueQoSZero?: boolean | undefined;
        rejectUnauthorized?: boolean | undefined;
        properties?: {
            sessionExpiryInterval?: number | undefined;
            receiveMaximum?: number | undefined;
            maximumPacketSize?: number | undefined;
            topicAliasMaximum?: number | undefined;
            requestResponseInformation?: boolean | undefined;
            requestProblemInformation?: boolean | undefined;
            userProperties?: {
                [x: string]: string;
            } | undefined;
        } | undefined;
        ca?: string | undefined;
        cert?: string | undefined;
        key?: string | undefined;
        servername?: string | undefined;
    };
    devops?: {
        provider?: "azure-devops";
        organization: string;
        project?: string | undefined;
    } | undefined;
    /** Archiver runtime settings. */
    archiver?: {
        /** Persistent MQTT data inlet. Use one stable broker client ID across a reviewed source and successor. Only QoS 1 publishers have broker replay protection. */
        qos1Input?: {
            clientId: string;
            sessionExpirySeconds: number;
        } | undefined;
        /** Startup-only durable per-table journal limits. Defaults: 1 GiB database budget (half reserved for payloads), 64 MiB disk reserve, one million pending parts per table. Retained under event_storage/targets; never delete to resume a pause. */
        targetJournal?: {
            maxBytes?: number | undefined;
            reserveBytes?: number | undefined;
            maxPendingPerTarget?: number | undefined;
        } | undefined;
        /** Startup-only database backfill profiles. Connections must use read-only database accounts. */
        historicalImport?: {
            sources: {
                id: string;
                driver: "questdb";
                connectionString: string;
            }[];
            profiles: {
                id: string;
                source: string;
                /** The only WAL table read by the reviewed SELECT. */
                sourceTable: string;
                targetPrefix: string;
                query: string;
                mappings: ({
                    sourceSeries: string;
                    topic: string;
                    dataGroup?: string | undefined;
                    /** Exclusive UTC cutoff for this mapping. */
                    before?: string | undefined;
                    kind: "data";
                    column: string;
                    type: "number" | "string";
                    unit?: string | undefined;
                } | {
                    sourceSeries: string;
                    topic: string;
                    dataGroup?: string | undefined;
                    /** Exclusive UTC cutoff for this mapping. */
                    before?: string | undefined;
                    kind: "table";
                    columns: {
                        name: string;
                        column: string;
                        type: "double" | "string" | "boolean";
                    }[];
                })[];
            }[];
        } | undefined;
        /** Node-local allowlist of sealed legacy spool directories. Select by ID through the import API; never synchronize these host paths across controllers. Changes require archiver restart. */
        legacySources?: {
            id: string;
            directory: string;
        }[] | undefined;
        /** Bounded legacy import settings, read at startup. Defaults: 256 events/pass, up to 64 writers (capped at one eighth of live event capacity), 1 MiB/file, 16 MiB/pass, 100 ms between passes. Source must be closed by its old writer before starting import. */
        legacyImport?: {
            batchSize?: number | undefined;
            /** Requested legacy writers (default 64). Runtime caps this at floor(ingestQueueMaxEvents / 8), minimum 1. Requesting 128 requires at least 1024 live event capacity; effective limits are reported by import status. */
            concurrency?: number | undefined;
            maxFileBytes?: number | undefined;
            maxBatchBytes?: number | undefined;
            /** Healthy-pass pacing (default 100 ms). Explicit 10 ms is opt-in for measured local capacity; failure backoff, queue limits and ACK checks remain unchanged. */
            intervalMs?: number | undefined;
        } | undefined;
        /** Max number of events kept in-memory while waiting for the controller/GraphQL active-topics registry (default 2000). Overflow is discarded because inactive topics are not eligible for history. */
        inactiveBufferMax?: number | undefined;
        /** Max age (ms) for buffered inactive-topic events before discarding them (default 300000 = 5min). */
        inactiveBufferMaxAgeMs?: number | undefined;
        /** Maximum active MQTT events retained in memory while QuestDB is being written (default 512). Excess events are immediately persisted to ./event_storage. */
        ingestQueueMaxEvents?: number | undefined;
        /** Maximum combined payload size in bytes retained by the active ingest queue (default 16777216 = 16 MiB). Excess events are immediately persisted to ./event_storage. */
        ingestQueueMaxBytes?: number | undefined;
        /** Maximum concurrent QuestDB ingest operations (default 512). A single worker waits for each shared batch flush and cannot keep up with sustained MQTT traffic. */
        ingestConcurrency?: number | undefined;
        /** Maximum durable event-storage files handled in one fair replay pass (default 256). Replay keeps 25% of live ingest capacity reserved for new MQTT traffic. */
        storedReplayBatchSize?: number | undefined;
        /** Delay in milliseconds between completed durable replay passes (default 500). Lower values drain backlogs faster but add QuestDB load. */
        storedReplayIntervalMs?: number | undefined;
        /** Enrich QuestDB rows with controller-issued stable entity identity evidence. Disabled by default for a backward-compatible staged rollout. */
        identityEnrichmentEnabled?: boolean | undefined;
        /** Maximum time in milliseconds to retain an event while exact entity identity resolution is temporarily unavailable (default 30000). After this bound the event is written in legacy form. */
        identityResolutionRetryMaxAgeMs?: number | undefined;
        /** Enable ingest/buffer trace logs. Equivalent to setting UNS_ARCHIVER_TRACE=1 or UNS_ARCHIVER_TRACE_INGEST=1. */
        traceIngest?: boolean | undefined;
    } | undefined;
    questdb: {
        /** Legacy QuestDB ILP connection string. Prefer url, username, and password for production secrets. */
        configurationString?: string | undefined;
        /** QuestDB HTTP endpoint used with the structured credential form (for example https://questdb.example:9000). */
        url?: (string | ({
            /** Load the secret from an environment variable. */
            provider: "env";
            /** Name of the environment variable to read. */
            key: string;
            /** Allow the variable to be absent without throwing during resolution. */
            optional?: boolean | undefined;
            /** Fallback value when optional is true and the variable is missing. */
            default?: string | undefined;
        } | {
            /** Load the secret from Infisical. */
            provider: "infisical";
            /** Secret folder path in Infisical, e.g. '/app/database'. */
            path: string;
            /** Secret key/name inside the given path. */
            key: string;
            /** Allow the secret to be absent without throwing during resolution. */
            optional?: boolean | undefined;
            /** Infisical environment override (defaults to current mode if omitted). */
            environment?: string | undefined;
            /** Optional Infisical project identifier when not using the default. */
            projectId?: string | undefined;
            /** Fallback value when the secret is missing and optional resolution is allowed. */
            default?: string | undefined;
        })) | undefined;
        /** QuestDB username used with questdb.url. Store as a secret reference in production. */
        username?: (string | ({
            /** Load the secret from an environment variable. */
            provider: "env";
            /** Name of the environment variable to read. */
            key: string;
            /** Allow the variable to be absent without throwing during resolution. */
            optional?: boolean | undefined;
            /** Fallback value when optional is true and the variable is missing. */
            default?: string | undefined;
        } | {
            /** Load the secret from Infisical. */
            provider: "infisical";
            /** Secret folder path in Infisical, e.g. '/app/database'. */
            path: string;
            /** Secret key/name inside the given path. */
            key: string;
            /** Allow the secret to be absent without throwing during resolution. */
            optional?: boolean | undefined;
            /** Infisical environment override (defaults to current mode if omitted). */
            environment?: string | undefined;
            /** Optional Infisical project identifier when not using the default. */
            projectId?: string | undefined;
            /** Fallback value when the secret is missing and optional resolution is allowed. */
            default?: string | undefined;
        })) | undefined;
        /** QuestDB password used with questdb.url. Store as a secret reference in production. */
        password?: (string | ({
            /** Load the secret from an environment variable. */
            provider: "env";
            /** Name of the environment variable to read. */
            key: string;
            /** Allow the variable to be absent without throwing during resolution. */
            optional?: boolean | undefined;
            /** Fallback value when optional is true and the variable is missing. */
            default?: string | undefined;
        } | {
            /** Load the secret from Infisical. */
            provider: "infisical";
            /** Secret folder path in Infisical, e.g. '/app/database'. */
            path: string;
            /** Secret key/name inside the given path. */
            key: string;
            /** Allow the secret to be absent without throwing during resolution. */
            optional?: boolean | undefined;
            /** Infisical environment override (defaults to current mode if omitted). */
            environment?: string | undefined;
            /** Optional Infisical project identifier when not using the default. */
            projectId?: string | undefined;
            /** Fallback value when the secret is missing and optional resolution is allowed. */
            default?: string | undefined;
        })) | undefined;
        /** Bounded shared QuestDB ILP batching settings. */
        batch?: {
            /** Maximum time a completed ILP row waits before a shared QuestDB flush (default 1000ms). */
            flushIntervalMs?: number | undefined;
            /** Number of ILP rows that trigger an immediate shared QuestDB flush (default 512). */
            maxRows?: number | undefined;
            /** Maximum accepted ILP rows across the queued and flushing shared sender batch (default 2048). A full queue rejects new writes so the archiver can persist them to event storage. */
            maxPendingRows?: number | undefined;
        } | undefined;
        /** MQTT topic exclusions for NEW incoming events only (for example example/maintenance/#). Takes precedence over every dataStorage include. An empty list excludes nothing. Reloaded with normal config refresh. Accepted queues, journal/legacy replay and existing database rows remain unchanged; use target pause to stop pending writes. */
        excludeTopics?: string[] | undefined;
        /** Deduplicate table packets across routes by exact dataGroup or suffix (e.g. *_mes_trace). A wildcard requires a nonempty prefix. Explicit group modes and window_replace take priority. Requires QuestDB HTTP. */
        deduplicateTableGroups?: string[] | undefined;
        dataStorage: {
            /** Prefix used when naming QuestDB tables for this topic */
            tablePrefix: string;
            /** Store every sample by default. Choose onChange with heartbeatSeconds for telemetry, or publisher to honor data.archive or table.archive. Tables require an explicit archive rule on an append data group. */
            archive?: (({
                /** Store every sample, including unchanged values. */
                mode: "always";
            } | {
                /** Store the first sample, changes and periodic confirmations. */
                mode: "onChange";
                /** Write the first actual sample at or after this many seconds since the last write (1 to 86400). No data is invented during outages. */
                heartbeatSeconds: number;
            }) | {
                mode: "publisher";
            }) | undefined;
            /** Exact numeric data tables to provision five-minute history for after the archiver observes their mapping. */
            fiveMinuteTables?: string[] | undefined;
            /** UNS topic filter subscribed for ingestion */
            topic: string;
            /** Default ingestion mode: append (default), dedup (upsert on eventId), or window_replace. Note: QuestDB has no row-level DELETE; window_replace is implemented as soft delete (sets deleted=true for rows in the window that were not refreshed). */
            ingestMode?: ("append" | "dedup" | "window_replace") | undefined;
            /** Optional override of ingestMode for data messages */
            ingestModeData?: ("append" | "dedup" | "window_replace") | undefined;
            /** Optional override of ingestMode for table messages */
            ingestModeTable?: ("append" | "dedup" | "window_replace") | undefined;
            /** Per-dataGroup ingestion mode overrides */
            dataGroups?: {
                name: string;
                /** Store every sample by default. Choose onChange with heartbeatSeconds for telemetry, or publisher to honor data.archive or table.archive. Tables require an explicit archive rule on an append data group. */
                archive?: (({
                    /** Store every sample, including unchanged values. */
                    mode: "always";
                } | {
                    /** Store the first sample, changes and periodic confirmations. */
                    mode: "onChange";
                    /** Write the first actual sample at or after this many seconds since the last write (1 to 86400). No data is invented during outages. */
                    heartbeatSeconds: number;
                }) | {
                    mode: "publisher";
                }) | undefined;
                /** Ingestion mode override for this dataGroup */
                ingestMode: "append" | "dedup" | "window_replace";
                /** Optional override for data messages in this dataGroup */
                ingestModeData?: ("append" | "dedup" | "window_replace") | undefined;
                /** Optional override for table messages in this dataGroup */
                ingestModeTable?: ("append" | "dedup" | "window_replace") | undefined;
            }[] | undefined;
        }[];
    };
}

export interface AppConfig extends ProjectAppConfig {}

type GeneratedProjectAppConfig = ProjectAppConfig;
type GeneratedAppConfig = AppConfig;

declare module "@uns-kit/core/config/app-config.js" {
  interface ProjectAppConfig extends GeneratedProjectAppConfig {}
  interface AppConfig extends GeneratedAppConfig {}
}
