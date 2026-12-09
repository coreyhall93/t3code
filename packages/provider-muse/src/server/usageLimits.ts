import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import { clampPercent } from "@t3tools/provider-core/server/usageLimits";
import type { ProviderUsageLimitsReport } from "@t3tools/provider-core/server/snapshot";

import type { MuseSettings } from "../settings.ts";
import { resolveMuseStartupTimeoutMs } from "./modelCatalog.ts";
import { LATEST_DATE_MS, MuseSubscriptionUsage } from "./protocol.ts";
import { createMuseSdkHostEffect, MuseSdkError, type MuseSdkHost } from "./sdk.ts";

const isoMillis = (ms: number) => DateTime.formatIso(DateTime.makeUnsafe(ms));

/** Muse's account-wide report as Limits windows, with its tier as the plan. */
export function museUsageToLimits(usage: MuseSubscriptionUsage): ProviderUsageLimitsReport {
  const tier = usage.tier.trim();
  return {
    checkedAt: isoMillis(usage.observedAtMs),
    windows: [
      {
        id: "session",
        kind: "session",
        label: "Session",
        usedPercent: clampPercent(usage.window.usedPercent),
        resetsAt: isoMillis(usage.window.resetsAtMs),
        windowDurationMins: usage.window.windowDurationMins,
      },
      {
        id: "weekly",
        kind: "weekly",
        label: "Weekly",
        usedPercent: clampPercent(usage.weekly.usedPercent),
        resetsAt: isoMillis(usage.weekly.resetsAtMs),
        windowDurationMins: 7 * 24 * 60,
      },
    ],
    ...(tier ? { authLabel: tier } : {}),
  };
}

/** Credential proxies may omit error.quota from 429 refusals; inspect text too. */
export function isMuseUsageLimitFailure(message: string | undefined): boolean {
  return message !== undefined && /\b429\b/.test(message) && /quota|usage limit/i.test(message);
}

const NAMED_RESET =
  /\bresets at (\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2}))/i;

/** Resume only after all exhausted windows reset; use the latest future reset from quota, refusal, or usage. */
export function museUsageLimitResetAt(
  usage: MuseSubscriptionUsage | undefined,
  nowMs: number,
  refusal?: {
    readonly quota?: { readonly resetsAtMs: number } | undefined;
    readonly message?: string | undefined;
  },
): string | null {
  const named = refusal?.message?.match(NAMED_RESET)?.[1];
  const resets = [
    ...[usage?.window, usage?.weekly].map((window) =>
      window && window.usedPercent >= 100 ? window.resetsAtMs : undefined,
    ),
    refusal?.quota?.resetsAtMs,
    named === undefined ? undefined : Date.parse(named),
  ].filter(
    (ms): ms is number =>
      ms !== undefined && Number.isFinite(ms) && ms > nowMs && ms <= LATEST_DATE_MS,
  );
  return resets.length > 0 ? isoMillis(Math.max(...resets)) : null;
}

const decodeUsageRefresh = Schema.decodeUnknownEffect(
  Schema.Struct({
    usage: Schema.optional(MuseSubscriptionUsage),
    tierName: Schema.optional(Schema.String),
  }),
);

/**
 * Reads the account's usage from a short-lived `muse serve`, so the meter survives a T3 restart.
 * Muse sends nothing until the current window has seen use; that reads as `undefined`.
 */
export const readMuseUsageLimits = Effect.fn("readMuseUsageLimits")(function* (
  settings: MuseSettings,
  environment: NodeJS.ProcessEnv | undefined,
  cwd?: string,
) {
  const host = yield* Effect.acquireRelease(
    createMuseSdkHostEffect({
      binaryPath: settings.binaryPath,
      ...(environment ? { environment } : {}),
      ...(cwd ? { cwd } : {}),
      readOnly: true,
      experimentalApi: true,
      startupTimeoutMs: resolveMuseStartupTimeoutMs(environment),
    }),
    (host: MuseSdkHost) => Effect.promise(() => host.close()),
    { interruptible: true },
  );
  const result = yield* decodeUsageRefresh(
    yield* Effect.tryPromise({
      try: () => host.connection.request("usage/refresh", undefined),
      catch: (cause) => new MuseSdkError({ operation: "usage/refresh", cause }),
    }),
  );
  return {
    report: result.usage ? museUsageToLimits(result.usage) : undefined,
    planName: result.tierName?.trim() || undefined,
  };
});
