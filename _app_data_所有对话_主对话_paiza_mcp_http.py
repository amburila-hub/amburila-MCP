#!/usr/bin/env python3
"""
Paiza.IO MCP 代码执行服务器 (HTTP 版) - 单文件部署
- 免注册，直接用 guest API key
- 支持 20+ 编程语言
- 标准 MCP HTTP 传输协议（SSE + POST）
- 兼容 Render / Fly.io / Railway / Vercel 等云平台

部署命令：
  pip install fastapi uvicorn requests
  uvicorn paiza_mcp_http:app --host 0.0.0.0 --port $PORT
"""

import os
import json
import uuid
import time
import asyncio
from typing import Dict, Optional

import requests
from fastapi import FastAPI, Request, HTTPException, Query
from fastapi.responses import StreamingResponse, JSONResponse
from fastapi.middleware.cors import CORSMiddleware

# ========== 配置 ==========

API_BASE = os.environ.get("PAIZA_API_BASE", "https://api.paiza.io")
API_KEY = os.environ.get("PAIZA_API_KEY", "guest")
MAX_WAIT = int(os.environ.get("MAX_WAIT", "30"))
PORT = int(os.environ.get("PORT", "8000"))

app = FastAPI(title="Paiza.IO MCP Server")

# 允许跨域
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# ========== 语言映射 ==========

LANGUAGE_MAP = {
    "python": "python3",
    "python3": "python3",
    "javascript": "javascript",
    "js": "javascript",
    "java": "java",
    "c": "c",
    "cpp": "cpp",
    "c++": "cpp",
    "ruby": "ruby",
    "go": "go",
    "golang": "go",
    "rust": "rust",
    "php": "php",
    "typescript": "typescript",
    "ts": "typescript",
    "bash": "bash",
    "sh": "bash",
    "shell": "bash",
    "r": "r",
    "scala": "scala",
    "swift": "swift",
    "kotlin": "kotlin",
    "elixir": "elixir",
    "erlang": "erlang",
    "perl": "perl",
    "haskell": "haskell",
    "clojure": "clojure",
    "lua": "lua",
    "ocaml": "ocaml",
    "csharp": "csharp",
    "c#": "csharp",
    "fsharp": "fsharp",
    "f#": "fsharp",
    "vb": "vb",
    "objectivec": "objectivec",
    "objc": "objectivec",
    "coffeescript": "coffeescript",
    "d": "d",
    "clisp": "clisp",
    "scheme": "scheme",
    "smalltalk": "smalltalk",
    "prolog": "prolog",
    "nim": "nim",
    "julia": "julia",
    "crystal": "crystal",
}

# ========== Paiza.IO 代码执行 ==========


def execute_paiza_code(language: str, code: str, stdin: str = "") -> Dict:
    """执行代码并返回结果"""
    paiza_lang = LANGUAGE_MAP.get(language.lower(), language.lower())

    try:
        create_resp = requests.post(
            f"{API_BASE}/runners/create",
            data={
                "source_code": code,
                "language": paiza_lang,
                "input": stdin,
                "api_key": API_KEY,
            },
            timeout=15,
        )
        create_data = create_resp.json()
    except Exception as e:
        return {"success": False, "error": f"连接 Paiza.IO 失败: {e}"}

    task_id = create_data.get("id")
    if not task_id:
        return {"success": False, "error": f"创建任务失败: {create_data}"}

    # 轮询结果
    start_time = time.time()
    while time.time() - start_time < MAX_WAIT:
        try:
            result_resp = requests.get(
                f"{API_BASE}/runners/get_details",
                params={"id": task_id, "api_key": API_KEY},
                timeout=10,
            )
            result = result_resp.json()
        except Exception:
            time.sleep(1)
            continue

        status = result.get("status")

        if status == "completed":
            return {
                "success": True,
                "stdout": result.get("stdout", ""),
                "stderr": result.get("stderr", ""),
                "exit_code": result.get("exit_code", "?"),
                "time_ms": result.get("time", "?"),
                "memory_kb": result.get("memory", "?"),
            }
        elif status == "failed":
            return {
                "success": False,
                "error": result.get("error", "执行失败"),
                "stderr": result.get("stderr", ""),
            }
        elif status in ("running", "waiting", "working"):
            time.sleep(0.5)
            continue
        else:
            return {"success": False, "error": f"未知状态: {status}"}

    return {"success": False, "error": f"执行超时（超过 {MAX_WAIT} 秒）"}


# ========== MCP 会话管理 ==========


class MCPSession:
    def __init__(self, session_id: str):
        self.session_id = session_id
        self.outgoing_queue = asyncio.Queue()
        self.created_at = time.time()

    async def send_message(self, message: dict):
        await self.outgoing_queue.put(message)


sessions: Dict[str, MCPSession] = {}


def create_jsonrpc_response(id: int, result: dict) -> dict:
    return {"jsonrpc": "2.0", "id": id, "result": result}


def create_jsonrpc_error(id: int, code: int, message: str) -> dict:
    return {"jsonrpc": "2.0", "id": id, "error": {"code": code, "message": message}}


async def handle_mcp_request(session: MCPSession, request: dict) -> Optional[dict]:
    """处理 MCP JSON-RPC 请求"""
    method = request.get("method")
    req_id = request.get("id")
    params = request.get("params", {})

    if method == "initialize":
        return create_jsonrpc_response(req_id, {
            "protocolVersion": "2024-11-05",
            "capabilities": {
                "tools": {},
                "logging": {},
            },
            "serverInfo": {
                "name": "PaizaIO Code Runner",
                "version": "1.1.0",
            },
        })

    elif method == "notifications/initialized":
        return None

    elif method == "notifications/cancelled":
        return None

    elif method == "tools/list":
        return create_jsonrpc_response(req_id, {
            "tools": [
                {
                    "name": "execute_code",
                    "description": "在 Paiza.IO 云端沙箱中执行代码，支持 20+ 编程语言（Python/JavaScript/Java/C/C++/Go/Rust等）",
                    "inputSchema": {
                        "type": "object",
                        "properties": {
                            "language": {
                                "type": "string",
                                "description": "编程语言，如 python、javascript、java、c、cpp、go、rust、ruby、php 等",
                            },
                            "code": {
                                "type": "string",
                                "description": "要执行的源代码",
                            },
                            "stdin": {
                                "type": "string",
                                "description": "标准输入内容（可选）",
                            },
                        },
                        "required": ["language", "code"],
                    },
                },
                {
                    "name": "list_languages",
                    "description": "列出所有支持的编程语言",
                    "inputSchema": {
                        "type": "object",
                        "properties": {},
                        "required": [],
                    },
                },
            ]
        })

    elif method == "tools/call":
        tool_name = params.get("name")
        arguments = params.get("arguments", {})

        if tool_name == "execute_code":
            language = arguments.get("language", "python")
            code = arguments.get("code", "")
            stdin = arguments.get("stdin", "")

            loop = asyncio.get_event_loop()
            result = await loop.run_in_executor(
                None, execute_paiza_code, language, code, stdin
            )

            if result["success"]:
                lines = []
                lines.append(f"✅ 执行完成")
                lines.append(f"   退出码: {result['exit_code']}")
                lines.append(f"   耗时: {result['time_ms']}ms")
                if result.get("memory_kb") not in ("?", "", None):
                    lines.append(f"   内存: {result['memory_kb']}KB")
                lines.append("")
                if result.get("stdout"):
                    lines.append("📤 标准输出:")
                    lines.append(result["stdout"].rstrip())
                    lines.append("")
                if result.get("stderr"):
                    lines.append("📥 标准错误:")
                    lines.append(result["stderr"].rstrip())
                content = "\n".join(lines)
            else:
                content = f"❌ 执行失败: {result['error']}\n"
                if result.get("stderr"):
                    content += f"\n📥 标准错误:\n{result['stderr'].rstrip()}\n"

            return create_jsonrpc_response(req_id, {
                "content": [{"type": "text", "text": content.strip()}],
                "isError": not result["success"],
            })

        elif tool_name == "list_languages":
            langs = sorted(set(LANGUAGE_MAP.keys()))
            content = f"支持的编程语言 ({len(langs)} 种):\n\n"
            # 每行显示6个
            for i in range(0, len(langs), 6):
                content += "  " + "  ".join(f"{l:<12}" for l in langs[i:i+6]) + "\n"
            return create_jsonrpc_response(req_id, {
                "content": [{"type": "text", "text": content.strip()}],
                "isError": False,
            })

        else:
            return create_jsonrpc_error(req_id, -32601, f"未知工具: {tool_name}")

    elif method == "ping":
        return create_jsonrpc_response(req_id, {})

    elif method == "completions/complete":
        return create_jsonrpc_response(req_id, {"completions": [], "isIncomplete": False})

    else:
        return create_jsonrpc_error(req_id, -32601, f"未知方法: {method}")


# ========== HTTP 端点 ==========


@app.get("/sse")
async def sse_endpoint(request: Request):
    """SSE 端点 - MCP 客户端连接入口"""
    session_id = str(uuid.uuid4())
    session = MCPSession(session_id)
    sessions[session_id] = session

    async def event_generator():
        try:
            # 发送 endpoint 事件，告知客户端 POST 地址
            endpoint_url = f"/messages?session_id={session_id}"
            yield f"event: endpoint\ndata: {endpoint_url}\n\n"

            # 持续推送消息
            while True:
                if await request.is_disconnected():
                    break

                try:
                    message = await asyncio.wait_for(
                        session.outgoing_queue.get(), timeout=20
                    )
                    yield f"event: message\ndata: {json.dumps(message, ensure_ascii=False)}\n\n"
                except asyncio.TimeoutError:
                    # 心跳保活
                    yield ": ping\n\n"

        finally:
            sessions.pop(session_id, None)

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache, no-transform",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
            "Transfer-Encoding": "chunked",
        },
    )


@app.post("/messages")
async def messages_endpoint(request: Request, session_id: Optional[str] = None):
    """消息端点 - 客户端发送 JSON-RPC 请求"""
    if not session_id:
        session_id = request.query_params.get("session_id")

    if not session_id or session_id not in sessions:
        raise HTTPException(status_code=404, detail="会话不存在，请先连接 SSE 端点")

    session = sessions[session_id]

    try:
        body = await request.json()
    except json.JSONDecodeError:
        raise HTTPException(status_code=400, detail="无效的 JSON 请求体")

    # 支持批量和单个请求
    if isinstance(body, list):
        responses = []
        for req in body:
            resp = await handle_mcp_request(session, req)
            if resp is not None:
                responses.append(resp)
        return JSONResponse(content=responses)
    else:
        response = await handle_mcp_request(session, body)
        if response is None:
            return JSONResponse(content={}, status_code=204)
        return JSONResponse(content=response)


@app.get("/health")
async def health_check():
    """健康检查端点"""
    return {
        "status": "ok",
        "server": "PaizaIO MCP Code Runner",
        "version": "1.1.0",
        "active_sessions": len(sessions),
        "api_key_used": API_KEY,
    }


@app.get("/")
async def index():
    return {
        "name": "Paiza.IO MCP Code Runner",
        "version": "1.1.0",
        "description": "基于 Paiza.IO 的 MCP 代码执行服务器，支持 20+ 编程语言",
        "endpoints": {
            "sse": "/sse (MCP 客户端连接入口)",
            "messages": "/messages?session_id=SESSION_ID (发送 JSON-RPC 请求)",
            "health": "/health (健康检查)",
        },
        "usage": "在 Kelivo 中添加 HTTP MCP 服务器，Base URL 填 http(s)://你的域名/sse",
        "supported_languages": len(LANGUAGE_MAP),
    }


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=PORT)
