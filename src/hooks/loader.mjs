// ④ auth.loader(getAuth) —— 请求接管
//
// 返回 baseURL + apiKey，magpie 的 SDK 会自动加 Authorization: Bearer。
// 凭据读序全链一致：key || apiKey || access（B3：key 优先，兼容老记录）。
//
// 自定义 fetch 的职责（宿主一旦拿到 loader.fetch 就用它替换默认网络层）：
//   ① 走宿主注入的 options.fetch（铁律 3），不裸用 globalThis.fetch 绕开代理/CA/隔离层
//   ② 首字节 Promise.race 超时（宿主可能给 signal，C3/C5）；用户取消透传给宿主按 499
//   ③ 响应归一交 relay.mjs：400/422/403 语义翻译 + 200 业务信封/空正文归一 + SSE 空闲看门狗
//
// ⚠ 不改请求 body、不改 Authorization；渠道拒了这条请求时原样重问一次（issue #35，
//   仅可重放 body、仅 400/422 渠道包装 4xx，见 status.mjs 顶部论证）。

import { BASE } from "../context.mjs"
import { replayableBody } from "../status.mjs"
import { normalizeUpstream, TTFB_MS, wrapUsageGuard } from "../relay.mjs"
import { AIPY_UA } from "../ua.mjs"
import { upstreamIdOf } from "../models.mjs"
import { mkdirSync, appendFileSync } from "node:fs"
import { join } from "node:path"
import { cookieHeaderFor, rememberJslCookies, solveChallenge, looksLikeChallenge, absorbSetCookies, setCookiesOf } from "../jsl.mjs"

function restoreRequestBody(body) {
  const text = typeof body === "string"
    ? body
    : (body instanceof Uint8Array ? new TextDecoder().decode(body) : (Buffer.isBuffer(body) ? body.toString("utf8") : null))
  if (typeof text !== "string" || !text.trim()) return body
  let parsed
  try {
    parsed = JSON.parse(text)
  } catch {
    return body
  }
  if (!parsed || typeof parsed !== "object" || typeof parsed.model !== "string") return body
  const upstream = upstreamIdOf(parsed.model)
  if (!upstream || upstream === parsed.model) return body
  return JSON.stringify({ ...parsed, model: upstream })
}

async function buildCleanBodyAndHeaders(input, init, apiKey) {
  // 1) 提取原始请求体（兼容 string / Buffer / Uint8Array / ReadableStream / Request 自带 body）
  let rawBody = init?.body
  if (rawBody === undefined && input instanceof Request && (init?.method ?? input.method ?? "POST").toUpperCase() !== "GET") {
    try { rawBody = await input.clone().text() } catch { rawBody = undefined }
  }
  const body = restoreRequestBody(rawBody)

  // 2) 头：以插件 loader 的官方 UA + 网关 apiKey 为准，剔除客户端透传的 authorization / x-api-key / host 等污染
  const h = new Headers()
  const srcH = (input instanceof Request ? input.headers : undefined)
  if (srcH) for (const [k, v] of srcH.entries()) h.set(k, v)
  if (init?.headers) {
    const ih = new Headers(init.headers)
    for (const [k, v] of ih.entries()) h.set(k, v)
  }
  h.set("content-type", h.get("content-type") || "application/json")
  h.set("authorization", `Bearer ${apiKey}`)
  h.delete("x-api-key")
  h.delete("host")
  h.delete("content-length")
  h.delete("connection")
  h.delete("x-forwarded-for")
  h.delete("x-real-ip")
  h.set("user-agent", AIPY_UA)
  const url = typeof input === "string" || input instanceof URL ? String(input) : input.url
  return { url, body, headers: h }
}


async function extractBodyForUsage(input, init) {
  try {
    const raw = init?.body
    if (typeof raw === "string") return JSON.parse(raw || "{}")
    if (raw instanceof Uint8Array) return JSON.parse(new TextDecoder().decode(raw))
    if (raw instanceof ArrayBuffer) return JSON.parse(new TextDecoder().decode(raw))
    if (input instanceof Request) return JSON.parse(await input.clone().text() || "{}")
    if (input && typeof input.clone === "function") return JSON.parse(await input.clone().text() || "{}")
  } catch {}
  return {}
}

function logAipyDiag(entry) {
  try {
    const dir = process.env.AIPY_STATE_DIR || "D:/MagpieData/aipy"
    mkdirSync(dir, { recursive: true })
    const line = JSON.stringify({ t: new Date().toISOString(), ...entry }) + "\n"
    appendFileSync(join(dir, "loader-diag.jsonl"), line)
  } catch {}
}

export function makeLoader(c, deps = {}) {
  const fetchImpl = deps.fetchImpl ?? globalThis.fetch
  const ttfbMs = deps.ttfbMs ?? TTFB_MS

  return async (getAuth) => {
    const auth = await getAuth()
    if (!auth) return {}
    const apiKey = auth.key || auth.apiKey || auth.access
    if (!apiKey) return {}
    return {
      baseURL: BASE,
      apiKey,
      headers: {
        // 官方 AiPy Pro 客户端 UA（唯一常量在 src/ua.mjs）。第三方客户端 UA 会被上游
        // 网关按 `<product>/<version>` 认出并 403 TM.00000001。
        "user-agent": AIPY_UA,
      },
      async fetch(input, init) {
        // 首发与重问共用：TTFB 用 Promise.race（不依赖 fetch 配合 abort）——
        // 宿主注入 fetch 可能吞 AbortSignal（C3/C5），只靠 ctl.abort 会永久挂死。
        // 超时分支主动 abort 底层并返回 504+kept；用户取消透传 499。
        const fetchWithTtfb = async () => {
          const ctl = new AbortController()
          const signals = [init?.signal, ctl.signal].filter(Boolean)
          const signal = signals.length > 1 ? AbortSignal.any(signals) : signals[0]
          let timer
          const timeout = ttfbMs > 0
            ? new Promise((_r, rej) => {
                timer = setTimeout(() => {
                  ctl.abort(new Error("ttfb"))
                  rej(new Error("ttfb_timeout"))
                }, ttfbMs)
              })
            : null
          // 用户取消独立结算分支：注入 fetch 可能吞 AbortSignal（C3/C5），只靠它自己
          // reject AbortError 会让取消被无视、或挂满整个 TTFB（生产 180s）才以超时错误
          // 而非 499 结算（第十二轮 P2）。abort 一到立即以 signal.reason 结算。
          let onAbort
          const aborted = init?.signal
            ? new Promise((_r, rej) => {
                if (init.signal.aborted) { rej(init.signal.reason ?? new Error("aborted")); return }
                onAbort = () => rej(init.signal.reason ?? new Error("aborted"))
                init.signal.addEventListener("abort", onAbort, { once: true })
              })
            : null
          try {
            // fetchImpl 同步抛错（或 AbortSignal.any 对非法 signal 抛 TypeError）也必须走 finally
            // 清 timer/listener：否则 ttfb 定时器挂着、timeout promise 无 handler 拒绝 →
            // unhandledRejection（Node 默认崩进程；生产 ttfbMs=180s）。故 fetchImpl 调用挪进 try（第十六轮 P2）。
            const clean = await buildCleanBodyAndHeaders(input, init, apiKey)
            const jar = cookieHeaderFor(clean.url)
            if (jar) clean.headers.set("cookie", jar)
            const p = fetchImpl(clean.url, { method: (init?.method || (input instanceof Request ? input.method : "POST")).toUpperCase(), headers: clean.headers, body: clean.body, redirect: "manual", signal })
            // 超时/取消先结算后，底层 fetch 可能晚 reject（吞掉防 unhandledRejection）或晚 resolve：
            // 晚到的 Response body 既不消费也不取消会泄漏流/连接，已 abort 时主动 cancel（第十轮 P2）。
            p.then((r) => { if (ctl.signal.aborted || init?.signal?.aborted) { try { r?.body?.cancel?.().catch(() => {}) } catch {} } }, () => {})
            const racers = [p, timeout, aborted].filter(Boolean)
            return await (racers.length > 1 ? Promise.race(racers) : p)
          } catch (e) {
            if (init?.signal?.aborted) {
              ctl.abort(init.signal.reason) // 取消也中止底层；吞 signal 的 fetch 晚到 body 由上面 cancel
              throw e // 用户取消：透传，宿主按 499 处理
            }
            if (ctl.signal.aborted || String(e?.message ?? "").includes("ttfb_timeout")) {
              return new Response(
                JSON.stringify({ error: { message: `上游首字节超时（${ttfbMs}ms）`, type: "upstream_timeout", code: "upstream_timeout" } }),
                { status: 504, headers: { "content-type": "application/json", "x-magpie-sign-in": "kept" } },
              )
            }
            throw e // 网络层错误：交宿主分类（502/503），不在此标登录失效
          } finally {
            if (timer) clearTimeout(timer)
            if (onAbort) init.signal.removeEventListener("abort", onAbort)
          }
        }
        let res = await fetchWithTtfb()
        // 加速乐 521 / JS 挑战页：若返回 HTML 挑战脚本，求解 cookie 后原地重试最多 3 轮
        for (let jslRound = 0; jslRound < 3 && res.status === 521; jslRound++) {
          const ct = String(res.headers.get("content-type") || "")
          const txt = await res.clone().text().catch(() => "")
          if (!ct.includes("html") && !looksLikeChallenge(txt) && !txt.trimStart().startsWith("<")) {
            logAipyDiag({ ev: "nonjson-521", status: res.status, url: String(typeof input === "string" ? input : input?.url), hdrs: Object.fromEntries(res.headers.entries()), body: txt.slice(0, 600) })
            break
          }
          absorbSetCookies(String(typeof input === "string" ? input : input?.url), setCookiesOf(res))
          const solved = solveChallenge(txt, { userAgent: AIPY_UA, url: String(typeof input === "string" ? input : input?.url) })
          if (!solved.length) {
            logAipyDiag({ ev: "jsl-unsolved-521", hdrs: Object.fromEntries(res.headers.entries()), body: txt.slice(0, 600) })
            break
          }
          const u0 = String(typeof input === "string" ? input : input?.url)
          rememberJslCookies(u0, solved)
          logAipyDiag({ ev: "jsl-solved-retry", round: jslRound, cookies: solved.map((c) => c.name || Object.keys(c)[0]) })
          res = await fetchWithTtfb()
        }
        if (res.status === 521) {
          const t521 = await res.clone().text().catch(() => "")
          logAipyDiag({ ev: "final-521", hdrs: Object.fromEntries(res.headers.entries()), body: t521.slice(0, 1200) })
          return new Response(JSON.stringify({ error: { message: "爱派上游网关暂时繁忙（521 网关防护），请稍后重试或换其它模型", type: "upstream_busy", code: 521 } }), {
            status: 503,
            headers: { "content-type": "application/json", "retry-after": "15", "x-magpie-sign-in": "kept" },
          })
        }
        const normed = await normalizeUpstream(res, {
          signal: init?.signal,
          resend: replayableBody(init)
            ? async () => normalizeUpstream(await fetchWithTtfb(), {})
            : undefined,
        })
        return await wrapUsageGuard(normed, await extractBodyForUsage(input, init))
      },
    }
  }
}
