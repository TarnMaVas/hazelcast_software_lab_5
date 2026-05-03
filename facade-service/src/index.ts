import Fastify from "fastify";
import { randomUUID } from "crypto";
import { Client, type IQueue } from "hazelcast-client";
import { CoreV1Api, KubeConfig } from "@kubernetes/client-node";

interface TransactionMsg {
  user_Id: string;
  amount: number;
}

interface TransactionBody extends TransactionMsg {
  transaction_ID: string;
  timestamp: string;
}

interface TransactionAcceptedResponse {
  accepted: boolean;
  transaction_ID: string;
}

interface TransactionLog {
  transaction_ID: string;
  timestamp: string;
  msg: TransactionMsg;
}

interface Metrics {
  logging: {
    averageMs: number;
    calls: number;
    timeMS: number;
  };
  counter: {
    averageMs: number;
    calls: number;
    timeMS: number;
  };
}

const app = Fastify({ logger: true });

const PORT = Number(process.env.PORT ?? "3000");

const HZ_CLUSTER_NAME = process.env.HZ_CLUSTER_NAME ?? "assignment-5";
const HZ_MEMBERS = (process.env.HZ_MEMBERS ?? "")
  .split(",")
  .map((value) => value.trim())
  .filter((value) => value.length > 0);
const HZ_QUEUE_NAME = process.env.HZ_QUEUE_NAME ?? "counter-transactions";

const K8S_NAMESPACE =
  process.env.K8S_NAMESPACE ?? process.env.POD_NAMESPACE ?? "default";
const LOGGING_SERVICE_NAME =
  process.env.LOGGING_SERVICE_NAME ?? "logging-service";
const COUNTER_SERVICE_NAME =
  process.env.COUNTER_SERVICE_NAME ?? "counter-service";
const ENDPOINTS_CACHE_TTL_MS = Number(
  process.env.ENDPOINTS_CACHE_TTL_MS ?? "2000",
);

const parsedServiceTimeoutMs = Number(
  process.env.SERVICE_REQUEST_TIMEOUT_MS ?? "3000",
);
const SERVICE_REQUEST_TIMEOUT_MS =
  Number.isFinite(parsedServiceTimeoutMs) && parsedServiceTimeoutMs > 0
    ? parsedServiceTimeoutMs
    : 3000;

let loggingTimeMS = 0;
let counterTimeMS = 0;
let loggingCalls = 0;
let counterCalls = 0;

let transactionQueue: IQueue<TransactionBody> | null = null;

const kubeConfig = new KubeConfig();
try {
  kubeConfig.loadFromCluster();
} catch (error) {
  app.log.warn({ err: error }, "loadFromCluster failed; falling back to default kubeconfig");
  kubeConfig.loadFromDefault();
}

const k8sApi = kubeConfig.makeApiClient(CoreV1Api);

interface CachedEndpoints {
  urls: string[];
  fetchedAt: number;
}

const endpointsCache = new Map<string, CachedEndpoints>();

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function fetchWithTimeout(
  url: string,
  init?: RequestInit,
): Promise<Response> {
  const controller = new AbortController();
  const timeoutId = setTimeout(() => controller.abort(), SERVICE_REQUEST_TIMEOUT_MS);

  try {
    return await fetch(url, {
      ...init,
      signal: controller.signal,
    });
  } catch (error) {
    if (error instanceof Error && error.name === "AbortError") {
      throw new Error(
        `Request to ${url} timed out after ${SERVICE_REQUEST_TIMEOUT_MS}ms`,
      );
    }

    throw error;
  } finally {
    clearTimeout(timeoutId);
  }
}

async function connectToQueue(): Promise<IQueue<TransactionBody>> {
  if (HZ_MEMBERS.length === 0) {
    throw new Error(
      "HZ_MEMBERS is empty - it must be sourced from the K8s ConfigMap",
    );
  }

  const maxAttempts = 20;

  for (let attempt = 1; attempt <= maxAttempts; attempt++) {
    try {
      const client = await Client.newHazelcastClient({
        clusterName: HZ_CLUSTER_NAME,
        network: {
          clusterMembers: HZ_MEMBERS,
        },
      });

      const queue = await client.getQueue<TransactionBody>(HZ_QUEUE_NAME);
      app.log.info(
        { queueName: HZ_QUEUE_NAME, members: HZ_MEMBERS, attempt },
        "Connected to Hazelcast queue",
      );
      return queue;
    } catch (error) {
      app.log.warn(
        { err: error, attempt, queueName: HZ_QUEUE_NAME },
        "Hazelcast queue connection attempt failed",
      );
      await sleep(2000);
    }
  }

  throw new Error("Unable to connect to Hazelcast queue");
}

async function getTransactionQueue(): Promise<IQueue<TransactionBody>> {
  if (transactionQueue === null) {
    transactionQueue = await connectToQueue();
  }

  return transactionQueue;
}

async function fetchServiceUrls(serviceName: string): Promise<string[]> {
  const cached = endpointsCache.get(serviceName);
  if (cached && Date.now() - cached.fetchedAt < ENDPOINTS_CACHE_TTL_MS) {
    return cached.urls;
  }

  const endpoints = await k8sApi.readNamespacedEndpoints({
    name: serviceName,
    namespace: K8S_NAMESPACE,
  });

  const urls: string[] = [];
  for (const subset of endpoints.subsets ?? []) {
    const httpPort =
      subset.ports?.find((port) => port.name === "http")?.port ??
      subset.ports?.[0]?.port;

    if (httpPort === undefined) {
      continue;
    }

    for (const address of subset.addresses ?? []) {
      if (address.ip) {
        urls.push(`http://${address.ip}:${httpPort}`);
      }
    }
  }

  if (urls.length === 0) {
    throw new Error(
      `No ready endpoints found for service ${serviceName} in namespace ${K8S_NAMESPACE}`,
    );
  }

  endpointsCache.set(serviceName, { urls, fetchedAt: Date.now() });
  app.log.info(
    { serviceName, namespace: K8S_NAMESPACE, urls },
    "Resolved service endpoints from Kubernetes",
  );
  return urls;
}

function getFailoverOrder(urls: string[]): string[] {
  if (urls.length === 0) {
    throw new Error("No service URLs configured");
  }

  const startIndex = Math.floor(Math.random() * urls.length);
  return urls.map((_, index) => urls[(startIndex + index) % urls.length]!);
}

async function fetchServiceWithFailover(
  serviceName: string,
  path: string,
  init?: RequestInit,
): Promise<{ ms: number; res: Response; url: string }> {
  const serviceUrls = await fetchServiceUrls(serviceName);
  const startedAt = performance.now();
  let lastError: unknown;

  for (const baseUrl of getFailoverOrder(serviceUrls)) {
    try {
      const res = await fetchWithTimeout(`${baseUrl}${path}`, init);
      if (!res.ok) {
        const body = await res.text();
        lastError = new Error(
          `Service ${serviceName} at ${baseUrl} returned ${res.status}: ${body || res.statusText}`,
        );
        app.log.warn(
          { serviceName, baseUrl, path, status: res.status },
          "Service instance request failed",
        );
        continue;
      }

      return {
        ms: performance.now() - startedAt,
        res,
        url: baseUrl,
      };
    } catch (error) {
      lastError = error;
      app.log.warn(
        { err: error, serviceName, baseUrl, path },
        "Service instance unavailable",
      );
    }
  }

  endpointsCache.delete(serviceName);
  throw new Error(`All ${serviceName} instances failed for ${path}: ${String(lastError)}`);
}

async function enqueueTransaction(transactionBody: TransactionBody): Promise<number> {
  const queue = await getTransactionQueue();
  const startedAt = performance.now();
  await queue.put(transactionBody);
  return performance.now() - startedAt;
}

app.post<{ Body: TransactionMsg; Reply: TransactionAcceptedResponse }>(
  "/transaction",
  async (req) => {
    const transactionBody: TransactionBody = {
      ...req.body,
      transaction_ID: randomUUID(),
      timestamp: new Date().toISOString(),
    };

    try {
      const { ms: loggingMs, url } = await fetchServiceWithFailover(
        LOGGING_SERVICE_NAME,
        "/transaction",
        {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify(transactionBody),
        },
      );
      loggingTimeMS += loggingMs;
      loggingCalls++;
      app.log.info(
        { transaction_ID: transactionBody.transaction_ID, replica: url },
        "Transaction logged",
      );

      const enqueueMs = await enqueueTransaction(transactionBody);
      counterTimeMS += enqueueMs;
      counterCalls++;
      app.log.info(
        { transaction_ID: transactionBody.transaction_ID, queueName: HZ_QUEUE_NAME },
        "Enqueued transaction for counter service",
      );

      return {
        accepted: true,
        transaction_ID: transactionBody.transaction_ID,
      };
    } catch (error) {
      app.log.error({ err: error }, "Failed to process transaction");
      throw error;
    }
  },
);

app.get<{
  Params: { user_Id: string };
  Reply: { balance: number | null; logs: Array<TransactionLog> };
}>("/user/:user_Id", async (req) => {
  const { user_Id } = req.params;

  const balancePromise = (async () => {
    const { ms, res } = await fetchServiceWithFailover(
      COUNTER_SERVICE_NAME,
      `/balance/${encodeURIComponent(user_Id)}`,
    );
    counterTimeMS += ms;
    counterCalls++;
    return (await res.json()) as { balance: number };
  })();

  const logsPromise = (async () => {
    const { ms, res, url } = await fetchServiceWithFailover(
      LOGGING_SERVICE_NAME,
      `/transaction/${encodeURIComponent(user_Id)}`,
    );
    loggingTimeMS += ms;
    loggingCalls++;
    app.log.info({ user_Id, replica: url }, "Fetched user logs");
    return (await res.json()) as Array<TransactionLog>;
  })();

  const [balanceResult, logsResult] = await Promise.allSettled([
    balancePromise,
    logsPromise,
  ]);

  if (logsResult.status === "rejected") {
    app.log.error({ err: logsResult.reason, user_Id }, "Failed to read user logs");
    throw logsResult.reason;
  }

  if (balanceResult.status === "rejected") {
    app.log.warn(
      { err: balanceResult.reason, user_Id },
      "Counter service unavailable during user lookup",
    );
    return { balance: null, logs: logsResult.value };
  }

  return { balance: balanceResult.value.balance, logs: logsResult.value };
});

app.get("/accounts", async (_, reply) => {
  try {
    const { ms, res } = await fetchServiceWithFailover(
      COUNTER_SERVICE_NAME,
      "/balances",
    );
    counterTimeMS += ms;
    counterCalls++;

    const data = (await res.json()) as Record<string, number>;
    return { accounts: data };
  } catch (error) {
    app.log.warn({ err: error }, "Counter service unavailable during accounts lookup");
    reply.code(503);
    return { error: "Counter service unavailable" };
  }
});

app.get<{ Reply: Metrics }>("/metrics", async () => ({
  logging: {
    averageMs: loggingCalls > 0 ? loggingTimeMS / loggingCalls : 0,
    calls: loggingCalls,
    timeMS: loggingTimeMS,
  },
  counter: {
    averageMs: counterCalls > 0 ? counterTimeMS / counterCalls : 0,
    calls: counterCalls,
    timeMS: counterTimeMS,
  },
}));

app.post("/metrics/reset", async () => {
  loggingTimeMS = 0;
  counterTimeMS = 0;
  loggingCalls = 0;
  counterCalls = 0;
  return { ok: true };
});

app.get("/discovery", async () => {
  const result: Record<string, string[]> = {};
  for (const name of [LOGGING_SERVICE_NAME, COUNTER_SERVICE_NAME]) {
    try {
      result[name] = await fetchServiceUrls(name);
    } catch (error) {
      result[name] = [`error: ${String(error)}`];
    }
  }
  return { namespace: K8S_NAMESPACE, services: result };
});

async function start() {
  try {
    await getTransactionQueue();
    await app.listen({ port: PORT, host: "0.0.0.0" });
    app.log.info({ port: PORT, namespace: K8S_NAMESPACE }, "Facade service is running");
  } catch (error) {
    app.log.error(error);
    process.exit(1);
  }
}

start();
