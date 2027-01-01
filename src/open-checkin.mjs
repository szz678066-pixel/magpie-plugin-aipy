import { spawn } from "node:child_process"
import { existsSync, mkdirSync, readdirSync } from "node:fs"
import { join } from "node:path"
import { createHash } from "node:crypto"
import { createServer } from "node:net"

function findChrome() {
  const pf = process.env.ProgramFiles || "C:\\Program Files"
  const pf86 = process.env["ProgramFiles(x86)"] || "C:\\Program Files (x86)"
  const local = process.env.LOCALAPPDATA || ""
  const list = [
    join(pf, "Google", "Chrome", "Application", "chrome.exe"),
    join(pf86, "Google", "Chrome", "Application", "chrome.exe"),
    ...(local ? [join(local, "Google", "Chrome", "Application", "chrome.exe")] : []),
    "D:\\Google\\Chrome\\Application\\chrome.exe",
    "D:\\Chrome\\Application\\chrome.exe",
  ]
  for (const p of list) if (p && existsSync(p)) return p
  throw new Error("未找到独立 Chrome（chrome.exe）。请确认已安装 Google Chrome。")
}

function freePort() {
  return new Promise((resolve, reject) => {
    const srv = createServer()
    srv.on("error", reject)
    srv.listen(0, "127.0.0.1", () => {
      const p = srv.address().port
      srv.close(() => resolve(p))
    })
  })
}

async function getTargets(port, tries = 40) {
  for (let i = 0; i < tries; i++) {
    try {
      const r = await fetch(`http://127.0.0.1:${port}/json/list`, { signal: AbortSignal.timeout(1500) })
      const j = await r.json()
      if (Array.isArray(j) && j.length) return j
    } catch {}
    await new Promise((r) => setTimeout(r, 250))
  }
  return []
}

export async function openCheckinInChrome({ url, token = "", uid = "", userAgent = "" }) {
  const chrome = findChrome()
  const hash = createHash("sha1").update(String(uid || token || "default")).digest("hex").slice(0, 12)
  const baseDir = process.env.AIPY_PROFILE_ROOT || "D:/MagpieData/aipy/chrome-profiles"
  const dir = join(baseDir, `profile-${hash}`)
  mkdirSync(dir, { recursive: true })

  const port = await freePort()
  const args = [
    `--remote-debugging-port=${port}`,
    `--user-data-dir=${dir}`,
    "--no-first-run",
    "--no-default-browser-check",
    "--disable-features=Translate,MediaRouter",
    "--window-size=1280,900",
    "--window-position=80,60",
  ]
  if (userAgent) args.push(`--user-agent=${userAgent}`)
  args.push("about:blank")

  const child = spawn(chrome, args, { detached: true, stdio: "ignore", windowsHide: false })
  child.unref()
  child.on("error", () => {})

  // 用 CDP 给该 profile 写入登录态 cookie（session + token），避免每次都要重新登录
  let wsUrl = null
  for (let i = 0; i < 20 && !wsUrl; i++) {
    try {
      const r = await fetch(`http://127.0.0.1:${port}/json/list`, { signal: AbortSignal.timeout(1500) })
      const j = await r.json()
      const page = (j || []).find((t) => t.type === "page" && t.webSocketDebuggerUrl)
      if (page) wsUrl = page.webSocketDebuggerUrl
    } catch {}
    if (!wsUrl) await new Promise((r) => setTimeout(r, 300))
  }

  if (wsUrl && token) {
    try {
      const WebSocketImpl = globalThis.WebSocket
      if (WebSocketImpl) {
        const ws = new WebSocketImpl(wsUrl)
        await new Promise((res, rej) => {
          const t = setTimeout(() => rej(new Error("ws timeout")), 4000)
          ws.onopen = () => { clearTimeout(t); res() }
          ws.onerror = () => { clearTimeout(t); rej(new Error("ws err")) }
        })
        let seq = 1
        const send = (method, params) => new Promise((res) => {
          const id = seq++
          const onMsg = (ev) => {
            try {
              const d = JSON.parse(typeof ev.data === "string" ? ev.data : String(ev.data))
              if (d.id === id) { ws.removeEventListener("message", onMsg); res(d.result || d) }
            } catch {}
          }
          ws.addEventListener("message", onMsg)
          ws.send(JSON.stringify({ id, method, params }))
          setTimeout(() => { ws.removeEventListener("message", onMsg); res(null) }, 3000)
        })
        const host = (() => { try { return new URL(url).hostname } catch { return "www.aipyaipy.com" } })()
        for (const name of ["session", "token", "access_token"]) {
          await send("Network.setCookie", {
            name, value: String(token), domain: host, path: "/", secure: true, sameSite: "Lax",
          }).catch(() => null)
        }
        await send("Page.navigate", { url })
        ws.close()
      }
    } catch {}
  } else {
    // 没有 ws 时用默认窗口直接打开目标地址
    try { spawn(chrome, [`--user-data-dir=${dir}`, url], { detached: true, stdio: "ignore" }).unref() } catch {}
  }

  return { opened: true, message: "已用独立 Chrome 打开爱派活动中心（登录态已写入该窗口；若页面仍提示登录，在该 Chrome 窗口内登录一次即可，以后会记住）。" }
}
