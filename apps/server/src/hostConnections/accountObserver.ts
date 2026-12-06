import fs from "node:fs";
import path from "node:path";
import { accountApiIssuer, accountCredentialsPath, readAccountCredentials } from "../accountAuth";
import type { HostConnectionRegistry } from "./registry";

/** A local account change immediately invalidates every stream in the old
 * account scope, including idle HTTP transports owned by that relationship. */
export function observeControllerAccount(
  registry: HostConnectionRegistry,
  baseDir: string,
): () => void {
  let stopped = false;
  let reading = false;
  let pending = false;
  const check = async () => {
    if (reading) {
      pending = true;
      return;
    }
    reading = true;
    try {
      do {
        pending = false;
        const credentials = await readAccountCredentials(baseDir).catch(() => undefined);
        if (stopped) return;
        registry.invalidateAccount(
          credentials?.userId
            ? {
                accountAuthority: accountApiIssuer(credentials.accountUrl),
                userId: credentials.userId,
                organizationId: credentials.organizationId,
              }
            : undefined,
        );
      } while (pending);
    } finally {
      reading = false;
    }
  };
  const WATCHED_FALLBACK_POLL_MS = 60_000;
  const UNWATCHED_POLL_MS = 5_000;
  let poll: ReturnType<typeof setInterval> | undefined;
  const startPoll = (intervalMs: number) => {
    if (poll) clearInterval(poll);
    poll = setInterval(() => void check(), intervalMs);
    poll.unref();
  };
  let watcher: fs.FSWatcher | undefined;
  try {
    const file = path.basename(accountCredentialsPath(baseDir));
    watcher = fs.watch(baseDir, { persistent: false }, (_event, name) => {
      if (!name || name.toString() === file) void check();
    });
    watcher.on("error", () => {
      watcher?.close();
      watcher = undefined;
      if (!stopped) startPoll(UNWATCHED_POLL_MS);
    });
  } catch {
    /* Atomic writes are still observed by the bounded poll. */
  }
  startPoll(watcher ? WATCHED_FALLBACK_POLL_MS : UNWATCHED_POLL_MS);
  void check();
  return () => {
    stopped = true;
    watcher?.close();
    if (poll) clearInterval(poll);
  };
}
