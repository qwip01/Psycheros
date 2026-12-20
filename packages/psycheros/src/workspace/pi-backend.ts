/**
 * Pi Backend — alternative execution engine for workspace sessions.
 *
 * The workspace supervisor spawns a coding-agent subprocess and parses its
 * JSON event stream. OpenCode is the original engine; this module adds Pi
 * (`pi --mode json`) as a drop-in alternative:
 *
 *   - `findPiBinary` / `resolvePiBinary` / `piVersion` / `piCapabilities`
 *                              — binary resolution + capability detection.
 *                                `resolvePiBinary` is the single source of
 *                                truth every spawn and the status endpoint
 *                                share: the `piBinaryPath` setting wins, the
 *                                PATH walk is the fallback.
 *   - `buildPiRunArgs`         — argv builder (mirrors buildOpenCodeRunArgs).
 *   - `writePiSandboxConfig`   — sandbox config writer (mirrors
 *                                writeOpenCodeConfig): `.pi/mcp.json` points
 *                                at the SAME coordination-layer MCP endpoint
 *                                OpenCode uses, so ask_origin_conversation /
 *                                write_entity_data / read_entity_data /
 *                                read_codebase work unchanged. The agent
 *                                file goes to `.pi/APPEND_SYSTEM.md` (loaded
 *                                with --approve, no parent-directory walk).
 *   - `createPiEventAdapter`   — translates Pi's JSONL records into the
 *                                OpenCodeEvent shape the transcript, the
 *                                engaged-runner, and the run-result parser
 *                                already consume. Nothing downstream of
 *                                `onEvent` changes.
 *   - `invokePi`               — spawn + stream + timeout/hold loop
 *                                (mirrors invokeOpenCode).
 *
 * Verified empirically against pi 1.10.0 on Windows (2026-12-19):
 *   - `.pi/mcp.json` MUST wrap servers in an `mcpServers` key — a bare
 *     top-level server name is an unknown field, silently ignored.
 *   - Server `exposure` defaults to `codemode` (callable from codemode
 *     scripts, NOT declared to the model). The coordination layer needs
 *     `"exposure": "direct"` so its tools are declared like OpenCode's.
 *   - With `direct` exposure the tools arrive as
 *     `mcp__psycheros_workspace__<tool>` — engaged-runner's
 *     endsWith("_ask_origin_conversation") check matches unchanged.
 *   - `--session-id <id>` is honored verbatim (no UUID rewriting).
 *   - `--approve` grants project trust for the run; without it the project
 *     `.pi/` is skipped entirely (print/json modes cannot prompt).
 *   - pi discovers context files (AGENTS.md/CLAUDE.md) in the working
 *     directory AND ALL PARENT directories. A sandbox inside a git repo
 *     would inherit the repo's CLAUDE.md — pass `noContextFiles` and put
 *     the agent file in `.pi/APPEND_SYSTEM.md` instead (verified: the
 *     addition loads, the parent walk is cut).
 *   - `tool_execution_end` result content blocks use `text` (the docs
 *     example shows `content`; extractResultText accepts both).
 *   - The extensionless npm `pi` shim is a bash script CreateProcess
 *     cannot run — findPiOnPath only accepts .exe/.cmd/.bat/.com.
 *
 * Pi event mapping (pi docs: json.md, message-types.md):
 *   session               → {type:"session", sessionID}
 *   message_end           → {type:"text", part:{text}} (assistant text blocks
 *                           joined) + {type:"usage", usage:{total_tokens}}
 *                           (one per message_end — message_update fires many
 *                           times per message and would double-count)
 *   tool_execution_start  → {type:"tool_use", part:{tool, state:{status:
 *                           "running", input}}}
 *   tool_execution_end    → {type:"tool_use", state.status:"error"} when
 *                           isError, plus {type:"tool_result"} with the
 *                           result text
 *   agent_settled(aborted), extension_error, stopReason error/aborted
 *                         → {type:"error", error:{data:{message}}}
 *   everything else       → skipped (noise, like step_start/step_finish)
 *
 * Session continuity: the caller generates the session id and passes it to
 * every spawn via `--session-id`, so engaged-mode continuation is
 * deterministic — no `--continue`, no scraping `ses_...` out of events. The
 * `session` header record is used only to confirm the id.
 *
 * LLM profile forwarding: when a profile is forwarded, the sandbox gets a
 * private agent dir (`--agent-dir <sandbox>/.pi-agent`) whose models.json
 * points at the profile's OpenAI-compatible endpoint; the API key travels in
 * the PSYCHEROS_PI_KEY env var and never touches disk. Without a profile,
 * Pi runs against the user's own ~/.pi/agent auth — same as the
 * pi-mcp-bridge custom tool.
 *
 * Project trust: `.pi/mcp.json` and `.pi/APPEND_SYSTEM.md` are trust-gated,
 * so every spawn passes `--approve` (trusts project-local files for that one
 * command).
 *
 * Known integration risk to verify on first run: the coordination layer is a
 * plain JSON-RPC-over-POST endpoint (one request → one JSON response, no
 * Mcp-Session-Id, no GET stream). OpenCode's MCP client already talks to it
 * over streamable HTTP and Pi uses the same SDK transport — but the
 * `notifications/initialized` POST gets a METHOD_NOT_FOUND JSON body back,
 * so watch for client-side complaints on first connection.
 */

import { join } from "@std/path";
import { ensureDir } from "@std/fs";
import type { OpenCodeEvent, OpenCodeRunResult } from "./session.ts";
// Type-only import: supervisor.ts will import this module at runtime once the
// backend dispatch lands; a type edge cannot form a runtime cycle.
import type { OpenCodeRunHold } from "./supervisor.ts";

/**
 * Default tool allowlist — the pi built-ins a workspace session needs. MCP
 * tools (the coordination layer) stay declared: `--tools` only filters MCP
 * tools when an entry starts with `mcp__` (pi docs: cli.md).
 */
export const PI_DEFAULT_TOOLS = "read,grep,find,ls,bash,edit,write";

/**
 * Messages longer than this travel via stdin instead of argv — Windows
 * CreateProcess caps the command line at ~32k chars and briefings can be
 * long. Pi prepends piped stdin to the first prompt; with no positional
 * prompt, stdin IS the prompt.
 */
const PI_ARGV_MESSAGE_LIMIT = 24_000;

/** Env var carrying the forwarded profile's API key (never on disk). */
export const PI_API_KEY_ENV = "PSYCHEROS_PI_KEY";

/** How often a held run is re-checked (mirrors supervisor's HOLD_POLL_MS). */
const HOLD_POLL_MS = 1_000;

// ---------------------------------------------------------------------------
// Binary discovery + version probe
// ---------------------------------------------------------------------------

let piBinaryCache: string | undefined;
let piBinaryProbed = false;

/**
 * Locate the `pi` binary. Walks PATH directly (npm global installs on
 * Windows land as pi.cmd/pi.ps1 shims, which `which` does not resolve),
 * then falls back to the usual install homes. Cached — the result is stable
 * for the daemon's lifetime, same as the opencode probe.
 */
export async function findPiBinary(): Promise<string | undefined> {
  if (piBinaryProbed) return piBinaryCache;
  piBinaryProbed = true;
  piBinaryCache = await findPiOnPath();
  return piBinaryCache;
}

/**
 * Read the user-configured pi binary path from workspace-settings.json.
 * Same pattern as the opencode binary-path reader — for installs that don't
 * match the PATH walk. Returns undefined when unset.
 */
async function readPiBinaryPath(
  dataRoot: string,
): Promise<string | undefined> {
  try {
    const text = await Deno.readTextFile(
      `${dataRoot}/.psycheros/workspace-settings.json`,
    );
    const settings = JSON.parse(text) as { piBinaryPath?: string };
    if (
      typeof settings.piBinaryPath !== "string" ||
      settings.piBinaryPath.trim().length === 0
    ) {
      return undefined;
    }
    return settings.piBinaryPath.trim();
  } catch {
    return undefined;
  }
}

/**
 * The single source of truth for which pi binary a session (or the status
 * endpoint) uses: the `piBinaryPath` setting from the web UI wins, the PATH
 * walk is the fallback. Every spawn point and detectCapabilities must go
 * through this so the UI never reports a different binary than the one that
 * actually runs.
 */
export async function resolvePiBinary(
  dataRoot: string,
): Promise<string | undefined> {
  return (await readPiBinaryPath(dataRoot)) ?? (await findPiBinary());
}

async function findPiOnPath(): Promise<string | undefined> {
  const isWindows = Deno.build.os === "windows";
  // Windows: only executable extensions. The extensionless `pi` npm shim is
  // a bash script — CreateProcess cannot run it ("File not found"), and
  // .ps1 needs a powershell host. Verified empirically on pi 1.10.0.
  const names = isWindows ? ["pi.exe", "pi.cmd", "pi.bat", "pi.com"] : ["pi"];
  const pathVar = Deno.env.get("PATH") ?? "";
  const separator = isWindows ? ";" : ":";
  for (const dir of pathVar.split(separator)) {
    if (!dir) continue;
    for (const name of names) {
      const candidate = join(dir, name);
      try {
        await Deno.stat(candidate);
        return candidate;
      } catch {
        // not present — next candidate
      }
    }
  }
  const home = Deno.env.get("HOME") ?? Deno.env.get("USERPROFILE");
  if (home) {
    const fallbacks = isWindows
      ? [
        join(home, "AppData", "Roaming", "npm", "pi.cmd"),
        join(home, "AppData", "Roaming", "npm", "pi.exe"),
      ]
      : [join(home, ".local", "bin", "pi")];
    for (const candidate of fallbacks) {
      try {
        await Deno.stat(candidate);
        return candidate;
      } catch {
        // not present
      }
    }
  }
  return undefined;
}

const piVersions = new Map<string, string | undefined>();
const piProbes = new Map<string, Promise<string | undefined>>();

/**
 * `pi --version`, parsed like the opencode probe: the first word that starts
 * like a number ("1.2.3", "pi 1.2.3", "v1.2.3"). Undefined when unreadable —
 * the run that follows reports it.
 */
export async function piVersion(
  binaryPath: string,
  { fresh = false }: { fresh?: boolean } = {},
): Promise<string | undefined> {
  if (!fresh && piVersions.has(binaryPath)) {
    return piVersions.get(binaryPath);
  }
  let probe = piProbes.get(binaryPath);
  if (!probe) {
    probe = runPiCommand(binaryPath, ["--version"])
      .then((result) => {
        const version = result.stdout.trim().split(/\s+/).find((word) =>
          /^v?\d/.test(word)
        ) || undefined;
        piVersions.set(binaryPath, version);
        return version;
      })
      .catch(() => {
        piVersions.set(binaryPath, undefined);
        return undefined;
      })
      .finally(() => piProbes.delete(binaryPath));
    piProbes.set(binaryPath, probe);
  }
  return await probe;
}

/** Capabilities for /api/workspace/status — the pi mirror of the opencode fields. */
export interface PiCapabilities {
  installed: boolean;
  path?: string;
  version?: string;
}

/**
 * Report the pi engine the way sessions will see it. Pass `dataRoot` to
 * resolve through the `piBinaryPath` setting (what the status endpoint wants,
 * so the UI matches the binary that actually runs); omit it for a bare PATH
 * probe.
 */
export async function piCapabilities(
  dataRoot?: string,
): Promise<PiCapabilities> {
  const path = dataRoot
    ? await resolvePiBinary(dataRoot)
    : await findPiBinary();
  if (!path) return { installed: false };
  const version = await piVersion(path);
  return { installed: true, path, version };
}

// ---------------------------------------------------------------------------
// argv builder
// ---------------------------------------------------------------------------

export interface PiRunArgsInput {
  /**
   * Pi session id — generated by the caller (a UUID), reused for every
   * continuation of the session. `--session-id` opens the existing session
   * or creates it, so the first spawn and every engaged iteration use the
   * same id.
   */
  sessionId: string;
  /** The message for this turn (briefing, entity response, or user answer). */
  message: string;
  /** e.g. "psycheros-forwarded/<model>" when a profile is forwarded. */
  model?: string;
  /** `--tools` allowlist; defaults to PI_DEFAULT_TOOLS. */
  tools?: string;
  /** Private agent dir (`--agent-dir`); set when a profile is forwarded. */
  agentDir?: string;
  /**
   * Trust project-local files for this run. Default true — `.pi/mcp.json`
   * and `.pi/APPEND_SYSTEM.md` are trust-gated and the coordination layer
   * is unreachable without it.
   */
  approve?: boolean;
  /**
   * Cut AGENTS.md/CLAUDE.md discovery in the working directory and all
   * parents (`--no-context-files`). Recommended for sandboxes inside a git
   * repo — otherwise the repo's CLAUDE.md leaks into the worker's context.
   * Pair with `systemPromptAddition` in writePiSandboxConfig.
   */
  noContextFiles?: boolean;
}

export interface PiRunArgs {
  args: string[];
  /** Set when the message travels via stdin instead of argv. */
  stdinMessage?: string;
}

/**
 * Build the argv for `pi --mode json`. `--` stops option parsing so a
 * message starting with `-` or `@` is never read as a flag or file.
 *
 * The message travels via stdin when it contains newlines or exceeds the
 * argv limit: Deno.Command on Windows refuses to spawn .cmd/.bat files with
 * newline-bearing arguments ("batch file arguments are invalid"), and
 * briefings always carry `\n\n` between goal and context. Quotes and shell
 * metacharacters are fine in argv — Deno escapes them correctly.
 */
export function buildPiRunArgs(input: PiRunArgsInput): PiRunArgs {
  const base = [
    "--mode",
    "json",
    "--session-id",
    input.sessionId,
    ...(input.approve === false ? [] : ["--approve"]),
    ...(input.agentDir ? ["--agent-dir", input.agentDir] : []),
    ...(input.model ? ["--model", input.model] : []),
    ...(input.noContextFiles ? ["--no-context-files"] : []),
    "--tools",
    input.tools ?? PI_DEFAULT_TOOLS,
  ];
  if (
    input.message.length > PI_ARGV_MESSAGE_LIMIT ||
    /[\r\n]/.test(input.message)
  ) {
    return { args: base, stdinMessage: input.message };
  }
  return { args: [...base, "--", input.message] };
}

// ---------------------------------------------------------------------------
// Sandbox config
// ---------------------------------------------------------------------------

export interface PiSandboxConfigInput {
  /** Daemon origin — the coordination layer lives at /api/workspace/mcp/<id>. */
  mcpHttpOrigin: string;
  /** Workspace conversation id — the MCP URL routes per session. */
  sessionId: string;
  /** Forwarded LLM profile; when set, a private agent dir is created. */
  llmProfile?: {
    baseUrl: string;
    model: string;
  };
  /**
   * The agent file's rendered text (renderAgentFile output). Written to
   * `.pi/APPEND_SYSTEM.md` — pi's system-prompt addition, loaded with
   * --approve and immune to the parent-directory context walk. Pass this
   * together with `noContextFiles` in buildPiRunArgs.
   */
  systemPromptAddition?: string;
}

export interface PiSandboxConfigResult {
  /** Agent dir to pass as `--agent-dir`, when a profile was forwarded. */
  agentDir?: string;
  /** Model selector for `--model`, when a profile was forwarded. */
  model?: string;
}

/**
 * Write the pi-side sandbox config into the session's sandbox dir:
 *
 *   <sandbox>/.pi/mcp.json          — coordination layer (streamable HTTP)
 *   <sandbox>/.pi/APPEND_SYSTEM.md  — agent file (when systemPromptAddition)
 *   <sandbox>/.pi-agent/models.json — forwarded profile (only when set)
 *
 * The mcpServers wrapper is mandatory — a bare top-level server name is an
 * unknown field pi silently ignores (verified against pi 1.10.0).
 */
export async function writePiSandboxConfig(
  sandboxRoot: string,
  input: PiSandboxConfigInput,
): Promise<PiSandboxConfigResult> {
  const mcpUrl = `${input.mcpHttpOrigin}/api/workspace/mcp/${input.sessionId}`;
  const piDir = join(sandboxRoot, ".pi");
  await ensureDir(piDir);
  await Deno.writeTextFile(
    join(piDir, "mcp.json"),
    JSON.stringify(
      {
        mcpServers: {
          // Server name becomes the tool namespace: tools arrive as
          // mcp__psycheros_workspace__<tool> (characters outside
          // [A-Za-z0-9_] become `_`). engaged-runner's
          // endsWith("_ask_origin_conversation") check matches the
          // namespaced name unchanged.
          "psycheros-workspace": {
            url: mcpUrl,
            // Default exposure is `codemode` — callable from codemode
            // scripts but NOT declared to the model. The coordination
            // layer's tools must be declared directly, like OpenCode's.
            exposure: "direct",
            description:
              "Psycheros workspace coordination layer — entity data reads, codebase reads, entity-data write proposals, and query-back to the main conversation.",
          },
        },
      },
      null,
      2,
    ),
  );

  if (input.systemPromptAddition) {
    await Deno.writeTextFile(
      join(piDir, "APPEND_SYSTEM.md"),
      input.systemPromptAddition,
    );
  }

  if (!input.llmProfile) return {};

  // models.json lives in the AGENT dir, not project `.pi` — so a forwarded
  // profile gets a private agent dir (isolated config + session storage)
  // instead of touching the user's ~/.pi/agent.
  const agentDir = join(sandboxRoot, ".pi-agent");
  await ensureDir(agentDir);
  await Deno.writeTextFile(
    join(agentDir, "models.json"),
    JSON.stringify(
      {
        providers: {
          "psycheros-forwarded": {
            baseUrl: input.llmProfile.baseUrl,
            api: "openai-completions",
            // Env interpolation — the key never lands in the file.
            apiKey: `$${PI_API_KEY_ENV}`,
            models: [{ id: input.llmProfile.model }],
          },
        },
      },
      null,
      2,
    ),
  );
  return {
    agentDir,
    model: `psycheros-forwarded/${input.llmProfile.model}`,
  };
}

// ---------------------------------------------------------------------------
// Event adapter
// ---------------------------------------------------------------------------

/** Raw pi JSONL record — loose shape, narrowed per type in the adapter. */
type PiRecord = Record<string, unknown>;

export interface PiEventAdapter {
  /** Feed one parsed JSONL record; returns zero or more OpenCodeEvents. */
  adapt(record: PiRecord): OpenCodeEvent[];
  /** Session id from the `session` header record, once seen. */
  readonly sessionId: string | undefined;
}

/**
 * Translate pi's JSON event stream into the OpenCodeEvent subset the
 * transcript, the engaged-runner, and the run-result parser consume. The
 * adapter is stateful: `tool_execution_end` carries no args, so the tool_use
 * error event borrows them from the matching `tool_execution_start`.
 */
export function createPiEventAdapter(): PiEventAdapter {
  let sessionId: string | undefined;
  const inFlight = new Map<string, { toolName: string; args: unknown }>();

  const adapt = (record: PiRecord): OpenCodeEvent[] => {
    const type = typeof record.type === "string" ? record.type : "";
    switch (type) {
      case "session": {
        const id = typeof record.id === "string" ? record.id : undefined;
        if (id) sessionId = id;
        return id ? [{ type: "session", sessionID: id }] : [];
      }

      case "message_end": {
        const message = record.message as
          | {
            role?: string;
            content?: Array<Record<string, unknown>>;
            usage?: { totalTokens?: number };
            stopReason?: string;
            errorMessage?: string;
          }
          | undefined;
        if (!message || message.role !== "assistant") return [];
        const out: OpenCodeEvent[] = [];
        // Content is TextContent | ThinkingContent | ToolCall — only text
        // blocks are deliverable prose.
        const text = (message.content ?? [])
          .filter((block) => block.type === "text")
          .map((block) => typeof block.text === "string" ? block.text : "")
          .join("");
        if (text.trim()) out.push({ type: "text", part: { text } });
        if (typeof message.usage?.totalTokens === "number") {
          // One usage event per message_end — the authoritative final
          // message. message_update usage would double-count.
          out.push({
            type: "usage",
            usage: { total_tokens: message.usage.totalTokens },
          });
        }
        if (message.stopReason === "error") {
          out.push({
            type: "error",
            error: {
              data: {
                message: message.errorMessage ??
                  "assistant message ended with an error",
              },
            },
          });
        } else if (message.stopReason === "aborted") {
          out.push({
            type: "error",
            error: { data: { message: "session aborted" } },
          });
        }
        return out;
      }

      case "tool_execution_start": {
        const toolCallId = typeof record.toolCallId === "string"
          ? record.toolCallId
          : "";
        const toolName = typeof record.toolName === "string"
          ? record.toolName
          : "unknown";
        const args = record.args;
        if (toolCallId) inFlight.set(toolCallId, { toolName, args });
        return [
          {
            type: "tool_use",
            part: { tool: toolName, state: { status: "running", input: args } },
          },
        ];
      }

      case "tool_execution_end": {
        const toolCallId = typeof record.toolCallId === "string"
          ? record.toolCallId
          : "";
        const tracked = toolCallId ? inFlight.get(toolCallId) : undefined;
        if (toolCallId) inFlight.delete(toolCallId);
        const toolName =
          (typeof record.toolName === "string" ? record.toolName : undefined) ??
            tracked?.toolName ??
            "unknown";
        const resultText = extractResultText(record.result);
        const out: OpenCodeEvent[] = [];
        if (record.isError === true) {
          out.push({
            type: "tool_use",
            part: {
              tool: toolName,
              state: {
                status: "error",
                input: tracked?.args,
                error: resultText || "tool failed",
              },
            },
          });
        }
        out.push({ type: "tool_result", part: { result: resultText } });
        return out;
      }

      case "agent_settled": {
        return record.aborted === true
          ? [{ type: "error", error: { data: { message: "session aborted" } } }]
          : [];
      }

      case "extension_error": {
        const message = typeof record.error === "string"
          ? record.error
          : JSON.stringify(record.error ?? "");
        return [
          {
            type: "error",
            error: { data: { message: `extension error: ${message}` } },
          },
        ];
      }

      default:
        // agent_start / turn_start / message_start / message_update /
        // toolcall_start|delta|end / turn_end / agent_end — noise for the
        // transcript, like step_start/step_finish.
        return [];
    }
  };

  return {
    adapt,
    get sessionId() {
      return sessionId;
    },
  };
}

/**
 * Pull readable text out of a tool result. Pi result content blocks use
 * `text` (the MCP shape); the JSON-mode docs example shows `content` —
 * accept both, then fall back to a JSON dump.
 */
function extractResultText(result: unknown): string {
  if (result == null) return "";
  if (typeof result === "string") return result;
  const content = (result as { content?: unknown }).content;
  if (Array.isArray(content)) {
    const parts = content
      .map((block) => {
        if (typeof block === "string") return block;
        const b = block as { text?: unknown; content?: unknown };
        if (typeof b.text === "string") return b.text;
        if (typeof b.content === "string") return b.content;
        return "";
      })
      .filter(Boolean);
    if (parts.length > 0) return parts.join("\n");
  }
  return JSON.stringify(result).slice(0, 2000);
}

// ---------------------------------------------------------------------------
// Invocation
// ---------------------------------------------------------------------------

export interface PiInvokeInput {
  binary: string;
  args: string[];
  /** Message to pipe via stdin when buildPiRunArgs kept it out of argv. */
  stdinMessage?: string;
  timeoutMs: number;
  onChildSpawn?: (child: Deno.ChildProcess) => void;
  onEvent?: (event: OpenCodeEvent) => void;
  env?: Record<string, string>;
  sandboxWrap?: {
    binary: string;
    args: string[];
  };
  hold?: OpenCodeRunHold;
  /** The session's sandbox — pi's cwd and project root. */
  cwd?: string;
  /** Fallback session id when the header record never arrives. */
  expectedSessionId?: string;
}

/**
 * Invoke `pi` with the given args. Streams stdout line-by-line as JSONL,
 * adapts each record through the event adapter, and fires `onEvent` for
 * every adapted OpenCodeEvent — the same contract invokeOpenCode offers, so
 * the transcript, approvals, and engaged-runner sit on top unchanged.
 * Resolves when pi exits.
 */
export async function invokePi(
  input: PiInvokeInput,
): Promise<OpenCodeRunResult> {
  // Sandbox wrap (bwrap on Linux, sandbox-exec on macOS) takes precedence —
  // the binary becomes the sandbox runner and the pi command becomes an
  // argument to it. Without a wrap (Windows, or missing sandbox binary) pi
  // runs directly with soft enforcement (classifyPath + agent-file prose).
  const actualBinary = input.sandboxWrap?.binary ?? input.binary;
  const actualArgs = input.sandboxWrap?.args ?? input.args;
  const command = new Deno.Command(actualBinary, {
    args: actualArgs,
    stdout: "piped",
    stderr: "piped",
    stdin: input.stdinMessage !== undefined ? "piped" : "null",
    ...(input.cwd ? { cwd: input.cwd } : {}),
    ...(input.env ? { env: { ...Deno.env.toObject(), ...input.env } } : {}),
  });

  const child = command.spawn();
  input.onChildSpawn?.(child);

  if (input.stdinMessage !== undefined) {
    // Write + close so pi sees EOF and treats stdin as the full prompt.
    const writer = child.stdin.getWriter();
    try {
      await writer.write(new TextEncoder().encode(input.stdinMessage));
      await writer.close();
    } catch {
      // pi exited before reading — the exit path reports it.
    }
  }

  const events: OpenCodeEvent[] = [];
  const adapter = createPiEventAdapter();
  let finalText: string | undefined;
  let longestText: string | undefined;
  let lastError: string | undefined;
  let tokensUsed: number | undefined;

  // Capture stderr — sandbox, pi, and shell errors land here. Without this a
  // bind-path failure or startup crash would exit silently.
  let stderrText = "";
  const stderrPromise = (async () => {
    const reader = child.stderr.getReader();
    try {
      while (true) {
        const { done, value } = await reader.read();
        if (done) break;
        stderrText += new TextDecoder().decode(value, { stream: true });
      }
    } finally {
      reader.releaseLock();
    }
  })();

  const stdoutPromise = (async () => {
    const reader = child.stdout.getReader();
    // Its own decoder: this loop and the stderr loop interleave reads, and a
    // streaming decoder carries partial multi-byte state between calls.
    const stdoutDecoder = new TextDecoder();
    const lines = createPiLineBuffer();
    const handleLines = (complete: string[]) => {
      for (const line of complete) {
        const trimmed = line.trim();
        if (!trimmed.startsWith("{")) continue;
        let record: PiRecord;
        try {
          record = JSON.parse(trimmed) as PiRecord;
        } catch {
          // Not JSON — ignore (progress output, etc.).
          continue;
        }
        for (const event of adapter.adapt(record)) {
          events.push(event);
          // Live-stream each adapted event. Failures inside the callback
          // don't break the stream.
          try {
            input.onEvent?.(event);
          } catch (err) {
            console.error("[workspace] onEvent callback failed:", err);
          }
          if (event.type === "text") {
            const text = (event as { part?: { text?: string } }).part?.text;
            if (typeof text === "string" && text.trim()) {
              finalText = text;
              // Same heuristic as the opencode path: the longest text is
              // more likely to be the deliverable than the last one.
              if (!longestText || text.length > longestText.length) {
                longestText = text;
              }
            }
          }
          if (event.type === "usage") {
            const total = (event as { usage?: { total_tokens?: number } })
              .usage?.total_tokens;
            if (typeof total === "number") {
              tokensUsed = (tokensUsed ?? 0) + total;
            }
          }
          if (event.type === "error") {
            const err = (event as {
              error?: { data?: { message?: string } };
            }).error;
            lastError = err?.data?.message ?? JSON.stringify(event.error);
          }
          if (event.type === "tool_use") {
            const part = (event as {
              part?: { state?: { status?: string; error?: string } };
            }).part;
            if (part?.state?.status === "error" && part.state.error) {
              lastError = part.state.error;
            }
          }
        }
      }
    };
    try {
      while (true) {
        const { done, value } = await reader.read();
        if (done) break;
        handleLines(lines.push(stdoutDecoder.decode(value, { stream: true })));
      }
      // A stream can end mid-line or without a trailing newline.
      handleLines(lines.push(stdoutDecoder.decode()));
      handleLines(lines.flush());
    } finally {
      reader.releaseLock();
    }
  })();

  // Clock: the run has `timeoutMs` to finish, then it is killed — unless a
  // hold says it is blocked on the user. A held run is re-checked every
  // HOLD_POLL_MS; when the block clears its clock starts over in full.
  let status: Awaited<typeof child.status> | undefined;
  let heldMs = 0;
  let held: { hold: OpenCodeRunHold; since: number } | undefined;
  for (;;) {
    const outcome = await exitOrClock(
      child,
      held ? HOLD_POLL_MS : input.timeoutMs,
    );
    if (outcome === "exited") {
      status = await child.status;
      break;
    }
    if (!held) {
      if (!input.hold?.isWaiting()) break;
      held = { hold: input.hold, since: Date.now() };
      continue;
    }
    const waited = Date.now() - held.since;
    heldMs += waited;
    if (held.hold.isWaiting()) {
      // Outlasted its ceiling — a hang, like any other.
      if (waited < held.hold.maxHoldMs) continue;
      break;
    }
    const { onReleased } = held.hold;
    held = undefined;
    onReleased?.();
  }

  if (status === undefined) {
    try {
      child.kill("SIGTERM");
    } catch {
      // ignore — child may already be dead
    }
    // Grace period for SIGTERM: until the child is gone, up to 5s. Still
    // alive and it escalates to SIGKILL — otherwise the supervisor marks the
    // session failed while the subprocess keeps running.
    await exitOrClock(child, 5_000);
    try {
      child.kill("SIGKILL");
    } catch {
      // already dead — fine
    }
    await Promise.all([
      stdoutPromise.catch(() => {}),
      stderrPromise.catch(() => {}),
    ]);
    return {
      sessionId: adapter.sessionId ?? input.expectedSessionId ?? "",
      finalText,
      ok: false,
      error: `Timed out after ${input.timeoutMs}ms${
        heldMs ? ` (after ${heldMs}ms waiting on a decision)` : ""
      }${stderrText ? `\nstderr:\n${stderrText.slice(0, 1000)}` : ""}`,
      rawEvents: events,
    };
  }

  await Promise.all([
    stdoutPromise.catch(() => {}),
    stderrPromise.catch(() => {}),
  ]);

  // A run "succeeded" if the subprocess exited cleanly, even if individual
  // tool calls errored (the model recovers and continues). lastError is
  // captured for surfacing but doesn't fail the session.
  const ok = status.success;
  const preferredText = longestText ?? finalText;
  let error = lastError;
  if (!ok && !error && stderrText.trim()) {
    error = stderrText.trim().slice(0, 1000);
  }
  if (!ok && !error) {
    error = `Pi exited with code ${status.code} (no stderr output)`;
  }
  return {
    sessionId: adapter.sessionId ?? input.expectedSessionId ?? "",
    finalText: preferredText,
    ok,
    error,
    tokensUsed,
    rawEvents: events,
  };
}

/**
 * Line buffer for a byte stream — mirrors supervisor.ts's createLineBuffer.
 * Duplicated rather than imported to keep this module free of a runtime
 * edge back to supervisor.ts (which will import this one).
 */
function createPiLineBuffer(): {
  push(text: string): string[];
  flush(): string[];
} {
  let pending = "";
  return {
    push(text: string): string[] {
      pending += text;
      const lines = pending.split("\n");
      pending = lines.pop() ?? "";
      return lines;
    },
    flush(): string[] {
      const tail = pending;
      pending = "";
      return tail === "" ? [] : [tail];
    },
  };
}

/**
 * Wait for the child to exit or for `ms` to pass, whichever comes first.
 * Mirrors supervisor.ts's exitOrClock (same duplication rationale).
 */
async function exitOrClock(
  child: Deno.ChildProcess,
  ms: number,
): Promise<"exited" | "clock"> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  const clock = new Promise<"clock">((resolve) => {
    timer = setTimeout(() => resolve("clock"), ms);
  });
  try {
    return await Promise.race([
      child.status.then(() => "exited" as const),
      clock,
    ]);
  } finally {
    clearTimeout(timer);
  }
}

async function runPiCommand(
  cmd: string,
  args: string[],
): Promise<{ stdout: string; success: boolean }> {
  const command = new Deno.Command(cmd, {
    args,
    stdout: "piped",
    stderr: "piped",
  });
  const { stdout, success } = await command.output();
  return { stdout: new TextDecoder().decode(stdout), success };
}

// ---------------------------------------------------------------------------
// Backend facade
// ---------------------------------------------------------------------------

/**
 * The seam the `agentBackend` workspace setting will select through. OpenCode
 * keeps its own functions for now; when the supervisor dispatch lands, both
 * engines present this shape.
 */
export interface AgentBackend {
  id: "pi";
  resolveBinary(): Promise<string | undefined>;
  version(): Promise<string | undefined>;
}

export const piBackend: AgentBackend = {
  id: "pi",
  resolveBinary: findPiBinary,
  version: async () => {
    const binary = await findPiBinary();
    return binary ? await piVersion(binary) : undefined;
  },
};
