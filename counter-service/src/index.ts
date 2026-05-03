import Fastify from "fastify";
import { Client, type IQueue } from "hazelcast-client";
import { Pool, type PoolClient } from "pg";

interface TransactionBody {
  transaction_ID: string;
  timestamp: string;
  user_Id: string;
  amount: number;
}

const app = Fastify({ logger: true });

const PORT = Number(process.env.PORT ?? "3002");
const DATABASE_URL = process.env.DATABASE_URL ?? "";
const HZ_CLUSTER_NAME = process.env.HZ_CLUSTER_NAME ?? "assignment-5";
const HZ_MEMBERS = (process.env.HZ_MEMBERS ?? "")
  .split(",")
  .map((value) => value.trim())
  .filter((value) => value.length > 0);
const HZ_QUEUE_NAME = process.env.HZ_QUEUE_NAME ?? "counter-transactions";
const INSTANCE_NAME = process.env.INSTANCE_NAME ?? "counter-service";

if (DATABASE_URL.length === 0) {
  throw new Error(
    "DATABASE_URL is empty - it must be sourced from the K8s Secret/ConfigMap",
  );
}

const pool = new Pool({
  connectionString: DATABASE_URL,
});

type HazelcastClientInstance = Awaited<
  ReturnType<typeof Client.newHazelcastClient>
>;

let queueClient: HazelcastClientInstance | null = null;
let transactionQueue: IQueue<TransactionBody> | null = null;

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function bootstrapSchema(): Promise<void> {
  await pool.query(`
    CREATE TABLE IF NOT EXISTS accounts (
      user_id TEXT PRIMARY KEY,
      balance NUMERIC NOT NULL DEFAULT 0,
      updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
  `);

  await pool.query(`
    CREATE TABLE IF NOT EXISTS applied_transactions (
      transaction_id TEXT PRIMARY KEY,
      user_id TEXT NOT NULL,
      amount NUMERIC NOT NULL,
      timestamp TIMESTAMPTZ NOT NULL
    )
  `);
}

async function waitForDatabase(): Promise<void> {
  const maxAttempts = 20;

  for (let attempt = 1; attempt <= maxAttempts; attempt++) {
    try {
      await pool.query("SELECT 1");
      await bootstrapSchema();
      app.log.info({ attempt }, "Connected to PostgreSQL");
      return;
    } catch (error) {
      app.log.warn(
        { err: error, attempt },
        "PostgreSQL connection attempt failed",
      );
      await sleep(2000);
    }
  }

  throw new Error("Unable to connect to PostgreSQL");
}

async function connectToQueue(): Promise<IQueue<TransactionBody>> {
  if (HZ_MEMBERS.length === 0) {
    throw new Error(
      "HZ_MEMBERS is empty - it must be sourced from the K8s ConfigMap",
    );
  }

  const maxAttempts = 20;

  for (let attempt = 1; attempt <= maxAttempts; attempt++) {
    let client: HazelcastClientInstance | null = null;

    try {
      client = await Client.newHazelcastClient({
        clusterName: HZ_CLUSTER_NAME,
        network: {
          clusterMembers: HZ_MEMBERS,
        },
      });

      const queue = await client.getQueue<TransactionBody>(HZ_QUEUE_NAME);
      queueClient = client;
      transactionQueue = queue;
      app.log.info(
        { queueName: HZ_QUEUE_NAME, members: HZ_MEMBERS, attempt },
        "Connected to Hazelcast queue",
      );
      return queue;
    } catch (error) {
      if (client !== null) {
        await client.shutdown().catch((shutdownError) => {
          app.log.warn(
            { err: shutdownError, queueName: HZ_QUEUE_NAME },
            "Failed to close Hazelcast client after queue connection error",
          );
        });
      }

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

function isRecoverableQueueError(error: unknown): boolean {
  if (!(error instanceof Error)) {
    return false;
  }

  const typedError = error as Error & { type?: string };
  const errorType =
    error.constructor?.name ??
    (typeof typedError.type === "string" ? typedError.type : error.name);

  return [
    "TargetDisconnectedError",
    "HazelcastInstanceNotActiveError",
    "ClientOfflineError",
    "OperationTimeoutError",
  ].includes(errorType);
}

async function resetQueueConnection(): Promise<void> {
  const client = queueClient;
  queueClient = null;
  transactionQueue = null;

  if (client !== null) {
    await client.shutdown().catch((error) => {
      app.log.warn(
        { err: error, queueName: HZ_QUEUE_NAME },
        "Failed to close Hazelcast client while resetting queue connection",
      );
    });
  }
}

async function withTransaction<T>(
  run: (client: PoolClient) => Promise<T>,
): Promise<T> {
  const client = await pool.connect();

  try {
    await client.query("BEGIN");
    const result = await run(client);
    await client.query("COMMIT");
    return result;
  } catch (error) {
    await client.query("ROLLBACK");
    throw error;
  } finally {
    client.release();
  }
}

async function applyTransaction({
  transaction_ID,
  timestamp,
  user_Id,
  amount,
}: TransactionBody): Promise<number> {
  return withTransaction(async (client) => {
    const insertedTransaction = await client.query(
      `
        INSERT INTO applied_transactions (transaction_id, user_id, amount, timestamp)
        VALUES ($1, $2, $3, $4)
        ON CONFLICT (transaction_id) DO NOTHING
        RETURNING transaction_id
      `,
      [transaction_ID, user_Id, amount, timestamp],
    );

    if ((insertedTransaction.rowCount ?? 0) > 0) {
      const updatedAccount = await client.query<{ balance: string }>(
        `
          INSERT INTO accounts (user_id, balance, updated_at)
          VALUES ($1, $2, NOW())
          ON CONFLICT (user_id) DO UPDATE
          SET balance = accounts.balance + EXCLUDED.balance,
              updated_at = NOW()
          RETURNING balance
        `,
        [user_Id, amount],
      );

      const nextBalance = Number(updatedAccount.rows[0]?.balance ?? "0");
      app.log.info(
        { transaction_ID, user_Id, amount, balance: nextBalance },
        "Applied transaction to PostgreSQL balance",
      );
      return nextBalance;
    }

    const currentAccount = await client.query<{ balance: string }>(
      "SELECT balance FROM accounts WHERE user_id = $1",
      [user_Id],
    );

    const currentBalance = Number(currentAccount.rows[0]?.balance ?? "0");
    app.log.info(
      { transaction_ID, user_Id, balance: currentBalance },
      "Ignored duplicate transaction",
    );
    return currentBalance;
  });
}

async function consumeQueuedTransactions(): Promise<void> {
  app.log.info({ queueName: HZ_QUEUE_NAME }, "Counter queue consumer started");

  while (true) {
    const queue = await getTransactionQueue();
    let transaction: TransactionBody | null;

    try {
      transaction = (await queue.peek()) ?? null;
    } catch (error) {
      if (!isRecoverableQueueError(error)) {
        throw error;
      }

      app.log.warn(
        { err: error, queueName: HZ_QUEUE_NAME },
        "Hazelcast queue connection dropped; resetting consumer connection",
      );
      await resetQueueConnection();
      continue;
    }

    if (transaction === null) {
      await sleep(200);
      continue;
    }

    const balance = await applyTransaction(transaction);

    try {
      const removed = await queue.remove(transaction);
      app.log.info(
        { transaction_ID: transaction.transaction_ID, balance, removed },
        "Processed queued transaction",
      );
    } catch (error) {
      if (!isRecoverableQueueError(error)) {
        throw error;
      }

      app.log.warn(
        { err: error, transaction_ID: transaction.transaction_ID, queueName: HZ_QUEUE_NAME },
        "Processed transaction but could not confirm queue removal; resetting consumer connection",
      );
      await resetQueueConnection();
    }
  }
}

app.get<{ Params: { user_Id: string }; Reply: { balance: number } }>(
  "/balance/:user_Id",
  async (req) => {
    const { user_Id } = req.params;
    const result = await pool.query<{ balance: string }>(
      "SELECT balance FROM accounts WHERE user_id = $1",
      [user_Id],
    );

    const balance = Number(result.rows[0]?.balance ?? "0");
    app.log.info({ user_Id, balance }, "Returning balance");
    return { balance };
  },
);

app.get<{ Reply: Record<string, number> }>("/balances", async () => {
  const result = await pool.query<{ user_id: string; balance: string }>(
    "SELECT user_id, balance FROM accounts ORDER BY user_id ASC",
  );

  const balances = Object.fromEntries(
    result.rows.map((row) => [row.user_id, Number(row.balance)]),
  );

  app.log.info({ count: result.rowCount }, "Returning all balances");
  return balances;
});

// Lightweight health endpoint used by K8s readiness/liveness probes.
app.get("/healthz", async () => ({ ok: true, instance: INSTANCE_NAME }));

app.post("/reset", async () => {
  await withTransaction(async (client) => {
    await client.query("TRUNCATE TABLE applied_transactions, accounts");
  });

  const queue = await getTransactionQueue();
  await queue.clear();
  app.log.info("Reset PostgreSQL state and cleared queue");
  return { ok: true };
});

async function start() {
  try {
    await waitForDatabase();
    await getTransactionQueue();
    await app.listen({ port: PORT, host: "0.0.0.0" });
    void consumeQueuedTransactions().catch((error) => {
      app.log.error({ err: error }, "Counter queue consumer stopped");
      process.exit(1);
    });
    app.log.info({ port: PORT, instance: INSTANCE_NAME }, "Counter service is running");
  } catch (error) {
    app.log.error({ err: error }, "Failed to start counter service");
    process.exit(1);
  }
}

start();
