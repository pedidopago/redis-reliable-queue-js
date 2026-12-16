import { createClient } from "redis";
import { logger } from "./logger";

const forceDisconnect = new WeakMap<object, () => void>();

export function forceRedisDisconnect(cli: object) {
  forceDisconnect.get(cli)?.();
}

export function createRedisClient(
  options: NonNullable<Parameters<typeof createClient>[0]>
): ReturnType<typeof createClient> {
  let disconnectAfterAttempt: (() => void) | undefined;
  let forcingClose = false;
  let handshaking = false;
  const existingStrategy = options.socket?.reconnectStrategy;
  const cli = createClient({
    ...options,
    socket: {
      ...options.socket,
      reconnectStrategy: (retries, cause) => {
        if (disconnectAfterAttempt) {
          // Close the pool while the client is still open. Returning false
          // before disconnecting would make node-redis reject the disconnect.
          disconnectAfterAttempt();
          return false;
        }
        if (forcingClose) return false;
        if (typeof existingStrategy === "function") return existingStrategy(retries, cause);
        if (existingStrategy !== undefined) return existingStrategy;
        logger("Redis reconnecting", { retries, cause });
        return Math.min(retries * 50, 10000);
      },
    },
  });

  if (
    typeof cli.disconnect !== "function" ||
    typeof cli.duplicate !== "function" ||
    typeof cli.executeIsolated !== "function" ||
    typeof cli.isOpen !== "boolean" ||
    typeof cli.isReady !== "boolean" ||
    typeof cli.once !== "function" ||
    typeof cli.off !== "function"
  ) {
    console.warn("Unexpected node-redis client API. Using the standard client without connection patches.");
    return cli;
  }

  const disconnect = cli.disconnect.bind(cli);
  cli.on("connect", () => {
    handshaking = true;
    // At this point node-redis is registering the handshake commands.
    if (forcingClose) queueMicrotask(() => disconnectAfterAttempt?.());
  });
  cli.on("ready", () => { handshaking = false; });
  cli.on("reconnecting", () => { handshaking = false; });
  forceDisconnect.set(cli, () => {
    forcingClose = true;
    if (handshaking) disconnectAfterAttempt?.();
  });

  let pendingDisconnect: Promise<void> | undefined;
  cli.disconnect = () => {
    if (pendingDisconnect) return pendingDisconnect;
    if (!cli.isOpen || cli.isReady) return disconnect();
    // node-redis 4 cannot destroy a socket until it has registered it.
    pendingDisconnect = new Promise<void>((resolve, reject) => {
      const finish = () => {
        disconnectAfterAttempt = undefined;
        cli.off("ready", finish);
        disconnect().then(resolve, reject);
      };
      disconnectAfterAttempt = finish;
      cli.once("ready", finish);
    }).finally(() => {
      pendingDisconnect = undefined;
    });
    return pendingDisconnect;
  };

  // node-redis uses duplicate() to create the isolation pool's connections.
  cli.duplicate = (overrides) => createRedisClient({ ...options, ...overrides });
  return cli;
}
