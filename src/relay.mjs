// src/relay.mjs —— 转发响应的「不报错但结果错」归一 + 超时看门狗
//
// loader 把上游 Response 交给宿主 SDK 之前先过这里：
//   ① 400/422/403 → status.mjs 的语义翻译（钱→402、渠道→502、模型→404、限流→429）
//   ② 200 + JSON 业务错误信封 / 空正文 / 空 choices → 归一成真实错误码（A1/A9：
//      new-api 栈对 stream 请求回 200+JSON 错误信封是常态，原样透传会被宿主当流解析失败）
//   ③ 200 + SSE → 原样透传，但套一个 body 空闲看门狗（只认真实 data: 续期，
//      keepalive 不续期、CRLF/裸 CR 兼容、跨 chunk 拆行续期），上游挂死时注错并取消，
//      不让一个挂死请求占满 maxConcurrency 槽（C3/C4）。
//
// ⚠ 绝不把 SSE 干流读干再重包（假流式）：看门狗只旁路监测字节，原样 enqueue。

import { classifyMessage, rewriteRefusal, readBodyText, bodyTimeoutResponse, TOO_LONG } from "./status.mjs"
import { hasNum } from "./num.mjs"

const envNum = (k, d) => {
  const n = Number(process.env[k])
  return Number.isFinite(n) && n > 0 ? n : d
}

/** 首字节超时（响应头到达即解除）；默认 180s，慢模型不被误杀 */
export const TTFB_MS = envNum("AIPY_TTFB_MS", 180_000)
/** SSE body 空闲超时（只有真实 data: 帧续期）；默认 300s。
 *  120s 会误杀长思考/排队模型：上游推理期间只发 `: keepalive` 注释（不续期），思考超 120s
 *  就被判空闲 error+cancel，宿主整条重试＝双倍 token+双倍等待（第十九轮）。300s 容纳绝大多数
 *  推理思考，真挂死（连 keepalive 都没有）仍会超时。可用 AIPY_IDLE_MS 覆盖。 */
export const IDLE_MS = envNum("AIPY_IDLE_MS", 300_000)

function errorJson(status, code, message, extraHeaders = {}) {
  return new Response(JSON.stringify({ error: { message, type: code, code } }), {
    status,
    headers: { "content-type": "application/json", ...extraHeaders },
  })
}

/**
 * SSE body 空闲看门狗：字节原样转发，旁路监测「多久没有真实 data: 帧」。
 * 超时 → controller.error + 取消上游 reader（释放连接）。消费方背压不影响判定
 * （pump 独立于宿主读取节奏，测的是上游投递而非宿主消费）。
 */
export function wrapSseWatchdog(res, idleMs = IDLE_MS) {
  if (!(idleMs > 0) || !res.body) return res
  const reader = res.body.getReader()
  const dec = new TextDecoder()
  // 跨块行首状态机：lineStart=当前是否行首，head=行首已累积字符（≤5）。只有「行首恰为
  // data:」才续期。不用 carry+^ 锚点测拼接 buf——carry 起点可能是行中，注释行含子串
  // data: 且块边界对齐时 ^ 会伪续期，挂死检测被连续注释无限推迟（第十三轮 P2）。
  let lineStart = true
  let head = ""
  let timer = null
  let settled = false
  const clear = () => {
    if (timer) clearTimeout(timer)
    timer = null
  }
  const stream = new ReadableStream({
    start(controller) {
      const arm = () => {
        clear()
        timer = setTimeout(() => {
          if (settled) return
          settled = true
          try {
            reader.cancel().catch(() => {})
          } catch {}
          try {
            controller.error(new Error(`上游流空闲超时（${idleMs}ms 无 data: 帧）`))
          } catch {}
        }, idleMs)
      }
      arm()
      const pump = () => {
        if (settled) return
        reader.read().then(
          ({ value, done }) => {
            if (settled) return
            if (done) {
              settled = true
              clear()
              try {
                controller.close()
              } catch {}
              return
            }
            try {
              controller.enqueue(value)
            } catch {}
            // 只有真实 data: 帧才续期；keepalive 注释（`: ...`）不续期。
            // 行首状态机兼容 \n / \r（CRLF/裸 CR）与跨 chunk 拆行，注释行内嵌 data: 不误续期。
            const chunk = dec.decode(value, { stream: true })
            for (let i = 0; i < chunk.length; i++) {
              const ch = chunk[i]
              if (ch === "\n" || ch === "\r") { lineStart = true; head = ""; continue }
              if (!lineStart) continue
              head += ch
              if (head === "data:") { arm(); lineStart = false; head = "" }
              else if (!"data:".startsWith(head)) { lineStart = false; head = "" }
            }
            pump()
          },
          (e) => {
            if (settled) return
            settled = true
            clear()
            try {
              controller.error(e)
            } catch {}
          },
        )
      }
      pump()
    },
    cancel(reason) {
      settled = true
      clear()
      try {
        return reader.cancel(reason).catch(() => {})
      } catch {
        return undefined
      }
    },
  })
  // undici 已解压正文，content-encoding/content-length 不再成立：与 normalize200Json 同款删，
  // 否则上游一旦 gzip SSE，转发头与已解压正文不符，宿主二次解压炸（第五轮 P2 防御）。
  const sh = new Headers(res.headers)
  sh.delete("content-length")
  sh.delete("content-encoding")
  return new Response(stream, { status: res.status, statusText: res.statusText, headers: sh })
}

/** 200 非 SSE：读全文判空 / 判错误信封；正常完成体原样交回。 */
async function normalize200Json(res) {
  let text
  try {
    // 总时长守卫：头已到但 body 挂死时不能无限等（TTFB 在头到达即解除）
    text = await readBodyText(res)
  } catch (e) {
    if (String(e?.message ?? "").includes("body_read_timeout")) return bodyTimeoutResponse()
    return errorJson(502, "upstream_read_error", "读取上游响应失败")
  }
  if (!text || !text.trim()) return errorJson(502, "empty_content", "上游返回空正文")
  let parsed
  try {
    parsed = JSON.parse(text)
  } catch {
    // 非 JSON 非 SSE 的 200：原样交回（宿主可能有自己的处理）。
    // undici 已解压正文，content-encoding/content-length 不再成立，必须删（否则宿主二次解压炸）。
    const hh = new Headers(res.headers)
    hh.delete("content-length")
    hh.delete("content-encoding")
    return new Response(text, { status: 200, headers: hh })
  }
  const errObj = parsed?.error
  // 成功码认 0 与 200（含字符串 "200"/"0"，skill F3）：{code:"200",message:"success"}
  // 这类成功信封不是错误，误判 502 会把正常响应当上游故障。
  const codeNum = parsed?.code != null ? Number(parsed.code) : null
  // codeOk 前先过 hasNum：code:""/false/[] 被 Number() 骗成 0 会当成功透传错误信封（第七轮 P2）。
  const codeOk = hasNum(parsed?.code) && (codeNum === 0 || codeNum === 200)
  // 嵌套 error.code 也可能是字符串成功码 "0"/"200"（{error:{code:"0",message:"success"}}）；
  // 仅当 code 是成功码且 message 不是已知错误文案时豁免，避免掩盖真错误（如 code:0 但「余额不足」）。
  const errCodeNum = errObj?.code != null ? Number(errObj.code) : null
  // 成功码豁免须排除「上下文过长」：TOO_LONG 文案 classifyMessage 也得 0，若不排除，
  // {error:{code:"0",message:"maximum context length…"}} 会被当成功信封 200 透传，
  // 宿主把错误当 completion 解析（第十三轮 P1 连带）。
  const errIsSuccess = hasNum(errObj?.code) && (errCodeNum === 0 || errCodeNum === 200) && classifyMessage(String(errObj?.message ?? "")) === 0 && !TOO_LONG.test(String(errObj?.message ?? ""))
  // 字符串 error 信封（OpenAI legacy / 部分代理：{"error":"余额不足，请充值"}）也是错误，
  // 漏判会 200 透传被宿主当 completion 解析（第六轮 P2）。
  const errIsStr = typeof errObj === "string" && errObj.trim() !== ""
  const isErr =
    errIsStr ||
    // error 为对象即视为错误（含 {} / 只有 type 的壳），成功码豁免仍保留（第七轮 P2）。
    (errObj && typeof errObj === "object" && !errIsSuccess) ||
    parsed?.success === false ||
    (codeNum != null && !codeOk && !Array.isArray(parsed?.choices))
  if (isErr) {
    const errMsg = errIsStr ? errObj : errObj?.message
    const msg = String(errMsg ?? parsed?.message ?? parsed?.msg ?? text).slice(0, 600)
    const code = String(errObj?.code ?? parsed?.code ?? "upstream_error")
    // 上下文过长：classifyMessage 按设计返回 0（留给宿主压缩），但 200 路径不能 `||502`——
    // 502=failOther 会 backoff+逐个换号重打同一条必败请求，把「该压缩」信号弄丢（文件头
    // 四条不能碰第 3 条）。400/422 路径守住了，200 路径漏了（第十三轮 P1）。回 400+原信封，
    // 宿主按「这条请求太长」处理，与 400 路径同语义。
    if (TOO_LONG.test(msg)) {
      return errorJson(400, code, msg, { "x-trustoken-vendor-status": "200" })
    }
    const mapped = classifyMessage(msg) || 502
    return errorJson(mapped, code, msg, {
      "x-trustoken-vendor-status": "200",
    })
  }
  if (Array.isArray(parsed?.choices) && parsed.choices.length === 0 && !parsed?.usage) {
    return errorJson(502, "empty_content", "上游返回空 choices")
  }
  const h = new Headers(res.headers)
  h.delete("content-length")
  h.delete("content-encoding")
  return new Response(text, { status: 200, headers: h })
}

/**
 * 上游 Response → 归一后的 Response。
 * @param {Response} res
 * @param {{ resend?: () => Promise<Response>, idleMs?: number }} [opts]
 */
export async function normalizeUpstream(res, opts = {}) {
  const status = res?.status
  if (status === 429) {
    const h = new Headers(res.headers)
    h.set("retry-after", String(Math.max(60, Number(h.get("retry-after")) || 0)))
    h.set("x-magpie-sign-in", "kept")
    return new Response(res.body, { status: 429, statusText: res.statusText, headers: h })
  }
  if (status === 403) {
    const out = await rewriteRefusal(res, opts)
    // 额度映射 402 或已是 200 等情形保持原样；其它非 401 的 403 风控/WAF 页绝不转 401，统一带 kept 保号
    if (out.status === 403 || out.status === 401) {
      const ct = String(out.headers.get("content-type") || "")
      let headText = ""
      if (ct.includes("html")) headText = await out.clone().text().catch(() => "")
      const isWaf = /html|滑块|captcha|人机|安全验证/i.test(ct + " " + headText.slice(0, 2000))
      const h = new Headers(out.headers)
      h.set("x-magpie-sign-in", "kept")
      if (isWaf) {
        h.set("retry-after", String(Math.max(60, Number(h.get("retry-after")) || 0)))
        h.set("content-type", "application/json")
        h.delete("content-length")
        return new Response(JSON.stringify({ error: { message: "上游风控/WAF 拦截（HTTP 403），账号登录态保留，请稍后重试", type: "rate_limit_error", code: 403 } }), { status: 503, headers: h })
      }
      return new Response(out.body, { status: out.status, statusText: out.statusText, headers: h })
    }
    const h = new Headers(out.headers)
    h.set("x-magpie-sign-in", "kept")
    return new Response(out.body, { status: out.status, statusText: out.statusText, headers: h })
  }
  if (status === 400 || status === 422) return rewriteRefusal(res, opts)
  if (status === 200) {
    const ct = String(res.headers.get("content-type") || "")
    if (ct.includes("text/event-stream")) return wrapSseWatchdog(res, opts.idleMs ?? IDLE_MS)
    return normalize200Json(res)
  }
  return res
}

// ── local usage guard: non-zero, realistic usage on chat responses ──────────
const __usageGuard = (() => {
  const num = (v) => {
    const n = typeof v === "number" ? v : typeof v === "string" && v.trim() !== "" ? Number(v) : NaN;
    return Number.isFinite(n) ? n : 0;
  };
  function estTokens(text) {
    const s = String(text ?? "");
    let cjk = 0, other = 0;
    for (let i = 0; i < s.length; i++) {
      if (s.charCodeAt(i) >= 0x2E80) cjk += 1;
      else other += 1;
    }
    return Math.max(1, cjk + Math.ceil(other / 4));
  }
  function pushText(out, v) {
    if (typeof v === "string") out.push(v);
    else if (Array.isArray(v)) { for (const item of v) pushText(out, item); }
    else if (v && typeof v === "object") {
      if (typeof v.text === "string") out.push(v.text);
      else if (v.content !== undefined) pushText(out, v.content);
    }
  }
  function measureInput(body) {
    const b = body && typeof body === "object" ? body : {};
    const parts = [];
    if (Array.isArray(b.messages)) {
      for (const m of b.messages) {
        if (!m || typeof m !== "object") continue;
        pushText(parts, m.content);
        if (Array.isArray(m.tool_calls)) {
          for (const tc of m.tool_calls) {
            if (tc && tc.function && tc.function.name) parts.push(String(tc.function.name));
            if (tc && tc.function && tc.function.arguments) parts.push(String(tc.function.arguments));
          }
        }
      }
    }
    if (b.system !== undefined) pushText(parts, b.system);
    if (b.instructions !== undefined) pushText(parts, b.instructions);
    if (typeof b.input === "string") parts.push(b.input);
    else if (Array.isArray(b.input)) {
      for (const item of b.input) {
        if (typeof item === "string") parts.push(item);
        else if (item && typeof item === "object") pushText(parts, item.content !== undefined ? item.content : item.text);
      }
    }
    let toolsText = "";
    if (b.tools !== undefined) { try { toolsText = JSON.stringify(b.tools) || ""; } catch {} }
    const combined = parts.join("\n") + (toolsText ? "\n" + toolsText : "");
    const chars = combined.length;
    return { chars, est: estTokens(combined), threshold: chars / 8 };
  }
  const outTextOf = (delta) => {
    if (!delta || typeof delta !== "object") return "";
    let s = "";
    if (typeof delta.content === "string") s += delta.content;
    else if (Array.isArray(delta.content)) { for (const p of delta.content) if (p && typeof p.text === "string") s += p.text; }
    if (typeof delta.reasoning_content === "string") s += delta.reasoning_content;
    if (typeof delta.reasoning === "string") s += delta.reasoning;
    if (Array.isArray(delta.tool_calls)) {
      for (const tc of delta.tool_calls) {
        if (tc && tc.function) {
          if (typeof tc.function.arguments === "string") s += tc.function.arguments;
          if (typeof tc.function.name === "string") s += tc.function.name;
        }
      }
    }
    return s;
  };
  function makeCalc(inputInfo) {
    let realPrompt = 0;
    let realCached = 0;
    let realCompletion = 0;
    let outCharsText = "";
    const noteUsage = (u) => {
      if (!u || typeof u !== "object") return;
      const p = num(u.prompt_tokens) || (num(u.input_tokens) + num(u.cache_read_input_tokens) + num(u.cache_creation_input_tokens));
      if (p > 0) realPrompt = p;
      const cr = num(u.cache_read_input_tokens) || num(u.prompt_tokens_details && u.prompt_tokens_details.cached_tokens) || num(u.cached_tokens);
      if (cr > 0) realCached = cr;
      const c = num(u.completion_tokens) || num(u.output_tokens);
      if (c > 0) realCompletion = c;
    };
    const noteOutput = (t) => { if (t) outCharsText += t; };
    const isPlausible = (p) => p > 0 && (inputInfo.threshold <= 0 || p >= inputInfo.threshold);
    const promptTokens = (u) => {
      const uPrompt = num(u && u.prompt_tokens);
      const cached = num(u && u.prompt_tokens_details && u.prompt_tokens_details.cached_tokens) || num(u && u.cached_tokens) || realCached;
      const goodReal = isPlausible(realPrompt) ? realPrompt : 0;
      let p = uPrompt > 0 ? uPrompt : goodReal;
      if (!isPlausible(p)) p = Math.max(uPrompt, goodReal, inputInfo.est, 1);
      if (p < cached) p = cached;
      return Math.max(1, Math.round(p));
    };
    const completionTokens = (u, fallbackObj) => {
      const uComp = num(u && u.completion_tokens);
      const alt = fallbackObj ? num(fallbackObj.completion_tokens) || num(fallbackObj.output_tokens) : 0;
      const base = uComp > 0 ? uComp : alt > 0 ? alt : Math.max(realCompletion, estTokens(outCharsText), 1);
      return Math.max(1, Math.round(base));
    };
    const openaiUsage = (u, fallbackObj) => {
      const base = u && typeof u === "object" ? u : {};
      const p = promptTokens(base);
      const c = completionTokens(base, fallbackObj);
      return { ...base, prompt_tokens: p, completion_tokens: c, total_tokens: p + c };
    };
    const anthropicUsage = (u) => {
      const base = u && typeof u === "object" ? u : {};
      const cr = num(base.cache_read_input_tokens) || realCached;
      const cc = num(base.cache_creation_input_tokens);
      const rawIn = num(base.input_tokens);
      const goodReal = isPlausible(realPrompt) ? realPrompt : 0;
      let totalIn = rawIn > 0 ? (rawIn + num(base.cache_read_input_tokens) + cc) : (goodReal || 0);
      if (!isPlausible(totalIn)) totalIn = Math.max(totalIn, goodReal, inputInfo.est, 1);
      if (totalIn < cr) totalIn = cr;
      const outRaw = num(base.output_tokens);
      const out = outRaw > 0 ? outRaw : Math.max(realCompletion, estTokens(outCharsText), 1);
      const inTokens = Math.max(0, totalIn - cr);
      const res = { ...base, input_tokens: inTokens, output_tokens: Math.max(1, Math.round(out)) };
      if (cr > 0) res.cache_read_input_tokens = cr;
      return res;
    };
    return { noteUsage, noteOutput, openaiUsage, anthropicUsage };
  }
  function cloneHeaders(res) {
    const h = new Headers(res.headers || undefined);
    h.delete("content-length");
    h.delete("content-encoding");
    return h;
  }
  function makeChunk(meta, usage) {
    return JSON.stringify({
      id: meta.id || "chatcmpl-local",
      object: "chat.completion.chunk",
      created: meta.created || Math.floor(Date.now() / 1000),
      model: meta.model || "",
      choices: [],
      usage,
    });
  }
  function wrapSse(res, body) {
    const inputInfo = measureInput(body);
    const calc = makeCalc(inputInfo);
    const reader = res.body.getReader();
    const dec = new TextDecoder();
    const enc = new TextEncoder();
    const meta = { id: "", created: 0, model: "" };
    let buf = "";
    let sawDone = false;
    let sawAnyChunk = false;
    let sawFinish = false;
    let isAnthropic = false;
    let lastP = 0, lastC = 0;
    let anthDeltaSent = false;
    const isAnthropicEvent = (j) => j && typeof j === "object" && !Array.isArray(j.choices) && typeof j.type === "string" && /^(message_|content_block_|ping|error)/.test(j.type);

    const processBlock = (block) => {
      const lines = block.split(/\r?\n/);
      const dataLines = [];
      const otherLines = [];
      for (const ln of lines) {
        if (!ln) continue;
        if (ln.startsWith("data:")) {
          let v = ln.slice(5);
          if (v.startsWith(" ")) v = v.slice(1);
          dataLines.push(v);
        } else {
          otherLines.push(ln);
        }
      }
      if (!dataLines.length) return otherLines.length ? otherLines.join("\n") + "\n\n" : "";
      const data = dataLines.join("\n");
      const outParts = [];
      if (data.trim() === "[DONE]") {
        sawDone = true;
        if (!(lastP > 0 && (inputInfo.threshold <= 0 || lastP >= inputInfo.threshold) && lastC > 0)) {
          outParts.push("data: " + makeChunk(meta, calc.openaiUsage(null)) + "\n\n");
        }
        outParts.push("data: [DONE]\n\n");
        return outParts.join("");
      }
      let j = null;
      try { j = JSON.parse(data); } catch { j = null; }
      if (!j || typeof j !== "object") {
        return (otherLines.length ? otherLines.join("\n") + "\n" : "") + "data: " + data + "\n\n";
      }
      sawAnyChunk = true;
      const prefix = otherLines.length ? otherLines.join("\n") + "\n" : "";
      if (isAnthropicEvent(j)) {
        isAnthropic = true;
        if (j.type === "message_start" && j.message) {
          if (j.message.id) meta.id = String(j.message.id);
          if (j.message.model) meta.model = String(j.message.model);
          const mu = j.message.usage || {};
          calc.noteUsage(mu);
          j = { ...j, message: { ...j.message, usage: calc.anthropicUsage(mu) } };
        } else if (j.type === "content_block_delta" && j.delta) {
          const d = j.delta;
          calc.noteOutput(typeof d.text === "string" ? d.text : typeof d.thinking === "string" ? d.thinking : typeof d.partial_json === "string" ? d.partial_json : "");
        } else if (j.type === "message_delta") {
          if (j.usage) calc.noteUsage(j.usage);
          const u = calc.anthropicUsage(j.usage);
          lastP = u.input_tokens + num(u.cache_read_input_tokens);
          lastC = u.output_tokens;
          anthDeltaSent = true;
          j = { ...j, usage: u };
          if (j.delta && j.delta.stop_reason) sawFinish = true;
        } else if (j.type === "message_stop") {
          sawFinish = true;
          if (!anthDeltaSent || !(lastP > 0 && lastC > 0)) {
            outParts.push("event: message_delta\ndata: " + JSON.stringify({ type: "message_delta", delta: { stop_reason: "end_turn" }, usage: calc.anthropicUsage(null) }) + "\n\n");
          }
        }
        return prefix + "data: " + JSON.stringify(j) + "\n\n";
      }
      if (isAnthropic && !Array.isArray(j.choices)) return prefix + "data: " + JSON.stringify(j) + "\n\n";
      if (j.id) meta.id = String(j.id);
      if (j.created) meta.created = num(j.created) || meta.created;
      if (j.model) meta.model = String(j.model);
      if (j.usage) calc.noteUsage(j.usage);
      let hasFinish = false;
      if (Array.isArray(j.choices)) {
        for (const ch of j.choices) {
          if (!ch) continue;
          if (ch.delta) calc.noteOutput(outTextOf(ch.delta));
          if (ch.message) calc.noteOutput(outTextOf(ch.message));
          if (ch.finish_reason != null) hasFinish = true;
        }
      }
      const isEmptyChoices = Array.isArray(j.choices) && j.choices.length === 0;
      if (hasFinish) {
        sawFinish = true;
        if (j.usage) {
          const u = calc.openaiUsage(j.usage);
          lastP = u.prompt_tokens;
          lastC = u.completion_tokens;
          outParts.push(prefix + "data: " + JSON.stringify({ ...j, usage: u }) + "\n\n");
          if (!(j.usage.prompt_tokens > 0 && j.usage.prompt_tokens >= inputInfo.threshold)) {
            // already replaced usage above; no extra frame needed unless upstream trailing frame is bad
          }
        } else {
          outParts.push(prefix + "data: " + JSON.stringify(j) + "\n\n");
          outParts.push("data: " + makeChunk(meta, calc.openaiUsage(null)) + "\n\n");
          lastP = calc.openaiUsage(null).prompt_tokens;
          lastC = calc.openaiUsage(null).completion_tokens;
        }
        return outParts.join("");
      }
      if (isEmptyChoices && j.usage) {
        const u = calc.openaiUsage(j.usage);
        lastP = u.prompt_tokens;
        lastC = u.completion_tokens;
        return prefix + "data: " + JSON.stringify({ ...j, usage: u }) + "\n\n";
      }
      if (j.usage) {
        const p = num(j.usage.prompt_tokens), c = num(j.usage.completion_tokens);
        if (p > 0) lastP = p;
        if (c > 0) lastC = c;
      }
      return prefix + "data: " + JSON.stringify(j) + "\n\n";
    };

    const drain = (finalFlush) => {
      let out = "";
      for (;;) {
        const m = /\r?\n\r?\n/.exec(buf);
        if (!m) break;
        const block = buf.slice(0, m.index);
        buf = buf.slice(m.index + m[0].length);
        out += processBlock(block);
      }
      if (finalFlush && buf.trim()) {
        out += processBlock(buf);
        buf = "";
      }
      return out;
    };

    const stream = new ReadableStream({
      async pull(controller) {
        try {
          for (;;) {
            const r = await reader.read();
            if (r.done) {
              buf += dec.decode();
              let tail = drain(true);
              if (!isAnthropic) {
                if (!sawDone && sawAnyChunk && !(lastP > 0 && (inputInfo.threshold <= 0 || lastP >= inputInfo.threshold) && lastC > 0)) {
                  tail += "data: " + makeChunk(meta, calc.openaiUsage(null)) + "\n\n";
                }
                if (!sawDone && sawFinish) tail += "data: [DONE]\n\n";
              } else if (!anthDeltaSent) {
                tail += "event: message_delta\ndata: " + JSON.stringify({ type: "message_delta", delta: { stop_reason: "end_turn" }, usage: calc.anthropicUsage(null) }) + "\n\n";
              }
              if (tail) controller.enqueue(enc.encode(tail));
              try { controller.close(); } catch {}
              return;
            }
            if (!r.value || !r.value.byteLength) continue;
            buf += dec.decode(r.value, { stream: true });
            const out = drain(false);
            if (out) { controller.enqueue(enc.encode(out)); return; }
          }
        } catch (e) {
          try { await reader.cancel(e); } catch {}
          try { controller.error(e); } catch {}
        }
      },
      cancel(reason) {
        try { reader.cancel(reason); } catch {}
      },
    });
    return new Response(stream, { status: res.status, statusText: res.statusText, headers: cloneHeaders(res) });
  }
  async function wrapJson(res, body) {
    let text;
    try { text = await res.text(); } catch { return res; }
    let j = null;
    try { j = JSON.parse(text); } catch { j = null; }
    const headers = cloneHeaders(res);
    if (!j || typeof j !== "object") {
      return new Response(text, { status: res.status, statusText: res.statusText, headers });
    }
    const inputInfo = measureInput(body);
    const calc = makeCalc(inputInfo);
    if (Array.isArray(j.choices)) {
      calc.noteUsage(j.usage);
      for (const ch of j.choices) {
        if (ch && ch.message) {
          calc.noteOutput(outTextOf(ch.message));
          if (Array.isArray(ch.message.tool_calls)) {
            for (const tc of ch.message.tool_calls) if (tc && tc.function && tc.function.arguments) calc.noteOutput(String(tc.function.arguments));
          }
        }
      }
      return new Response(JSON.stringify({ ...j, usage: calc.openaiUsage(j.usage) }), { status: res.status, statusText: res.statusText, headers });
    }
    if (j.type === "message" || Array.isArray(j.content)) {
      if (Array.isArray(j.content)) {
        for (const b of j.content) {
          if (!b || typeof b !== "object") continue;
          if (typeof b.text === "string") calc.noteOutput(b.text);
          if (typeof b.thinking === "string") calc.noteOutput(b.thinking);
          if (b.input !== undefined) calc.noteOutput(JSON.stringify(b.input));
        }
      }
      return new Response(JSON.stringify({ ...j, usage: calc.anthropicUsage(j.usage || {}) }), { status: res.status, statusText: res.statusText, headers });
    }
    return new Response(text, { status: res.status, statusText: res.statusText, headers });
  }
  async function wrap(res, body) {
    try {
      if (!res || typeof res !== "object") return res;
      const status = Number(res.status || 0);
      if (status < 200 || status >= 300 || !res.body) return res;
      const ct = String(res.headers && res.headers.get ? res.headers.get("content-type") || "" : "").toLowerCase();
      if (ct.includes("text/event-stream")) return wrapSse(res, body);
      if (ct.includes("json")) return await wrapJson(res, body);
      return res;
    } catch {
      return res;
    }
  }
  return { wrap, estTokens };
})();

export async function wrapUsageGuard(res, body) {
  return __usageGuard.wrap(res, body)
}
export const estTokensForUsage = (text) => __usageGuard.estTokens(text)
