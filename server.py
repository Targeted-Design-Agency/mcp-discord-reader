#!/usr/bin/env python3
"""MCP Server: Discord Read Access for Hermes Agent

Provides tools to read Discord messages, search channel history,
check for mentions, and retrieve thread conversations.

Uses Discord REST API (aiohttp) instead of discord.py gateway —
no persistent connection needed, each tool call is a simple HTTP request.

Usage:
  export DISCORD_BOT_TOKEN=your_token_here
  python server.py
"""

import os, json, asyncio, sys
from datetime import datetime, timezone

import aiohttp
from mcp.server import Server
from mcp.server.stdio import stdio_server
from mcp.types import Tool, TextContent

server = Server("discord-reader")

DISCORD_API_BASE = "https://discord.com/api/v10"


async def _discord_request(session: aiohttp.ClientSession, endpoint: str, params: dict = None):
    """Make an authenticated Discord REST API request."""
    token = os.environ.get("DISCORD_BOT_TOKEN")
    if not token:
        return {"error": "DISCORD_BOT_TOKEN environment variable is not set"}
    headers = {"Authorization": f"Bot {token}"}
    url = f"{DISCORD_API_BASE}{endpoint}"
    async with session.get(url, headers=headers, params=params) as resp:
        if resp.status == 200:
            return await resp.json()
        else:
            body = await resp.text()
            return {"error": f"Discord API error {resp.status}: {body}"}


async def _fetch_messages(channel_id: int, limit: int, before_id: int | None = None):
    """Fetch recent messages from a Discord channel via REST API."""
    print(f"DEBUG: _fetch_messages channel_id={channel_id} limit={limit}", file=sys.stderr)
    async with aiohttp.ClientSession() as session:
        params = {"limit": limit}
        if before_id:
            params["before"] = before_id
        data = await _discord_request(session, f"/channels/{channel_id}/messages", params)
        if isinstance(data, dict) and "error" in data:
            return [data]
        messages = []
        for msg in data:
            attachments = [
                {"filename": a["filename"], "url": a["url"], "content_type": a.get("content_type")}
                for a in msg.get("attachments", [])
            ]
            mentions = [u["username"] for u in msg.get("mentions", [])]
            messages.append({
                "id": msg["id"],
                "author": msg["author"]["username"],
                "author_id": msg["author"]["id"],
                "content": msg.get("content", ""),
                "timestamp": msg["timestamp"],
                "mentions": mentions,
                "has_attachments": len(attachments) > 0,
                "attachments": attachments,
                "channel_id": str(channel_id),
                "thread_id": msg["thread"]["id"] if msg.get("thread") else None,
                "jump_url": f"https://discord.com/channels/@{msg['guild_id']}/{channel_id}/{msg['id']}" if msg.get("guild_id") else None,
            })
        print(f"DEBUG: Fetched {len(messages)} messages", file=sys.stderr)
        return messages


async def _search_channel(channel_id: int, keyword: str, limit: int):
    """Search channel history by keyword via REST API (paginated)."""
    print(f"DEBUG: _search_channel channel_id={channel_id} keyword={keyword} limit={limit}", file=sys.stderr)
    async with aiohttp.ClientSession() as session:
        matches = []
        fetched = 0
        before_id = None
        # Paginate through messages in batches of 100 (Discord max)
        while fetched < limit:
            batch_size = min(100, limit - fetched)
            params = {"limit": batch_size}
            if before_id:
                params["before"] = before_id
            data = await _discord_request(session, f"/channels/{channel_id}/messages", params)
            if isinstance(data, dict) and "error" in data:
                return [data]
            if not data:
                break  # No more messages
            for msg in data:
                fetched += 1
                content = msg.get("content", "")
                if keyword.lower() in content.lower():
                    mentions = [u["username"] for u in msg.get("mentions", [])]
                    matches.append({
                        "id": msg["id"],
                        "author": msg["author"]["username"],
                        "content": content[:500],
                        "timestamp": msg["timestamp"],
                        "mentions": mentions,
                        "jump_url": f"https://discord.com/channels/@{msg['guild_id']}/{channel_id}/{msg['id']}" if msg.get("guild_id") else None,
                    })
            # Use last message ID for pagination
            before_id = data[-1]["id"]
            if len(data) < batch_size:
                break  # Reached end of history
        print(f"DEBUG: Found {len(matches)} matches out of {fetched} scanned", file=sys.stderr)
        return matches


async def _check_mentions(channel_id: int, username: str, limit: int):
    """Check recent messages for @mentions of a specific user via REST API (paginated)."""
    print(f"DEBUG: _check_mentions channel_id={channel_id} username={username} limit={limit}", file=sys.stderr)
    async with aiohttp.ClientSession() as session:
        results = []
        fetched = 0
        before_id = None
        while fetched < limit:
            batch_size = min(100, limit - fetched)
            params = {"limit": batch_size}
            if before_id:
                params["before"] = before_id
            data = await _discord_request(session, f"/channels/{channel_id}/messages", params)
            if isinstance(data, dict) and "error" in data:
                return [data]
            if not data:
                break
            for msg in data:
                fetched += 1
                for u in msg.get("mentions", []):
                    if username.lower() in u["username"].lower():
                        results.append({
                            "id": msg["id"],
                            "author": msg["author"]["username"],
                            "content": msg.get("content", "")[:500],
                            "timestamp": msg["timestamp"],
                            "mentioned_user": u["username"],
                            "jump_url": f"https://discord.com/channels/@{msg['guild_id']}/{channel_id}/{msg['id']}" if msg.get("guild_id") else None,
                        })
                        break
            before_id = data[-1]["id"]
            if len(data) < batch_size:
                break
        print(f"DEBUG: Found {len(results)} mentions out of {fetched} scanned", file=sys.stderr)
        return results


async def _post_message(channel_id: int, content: str, mention_user_id: str = None):
    """Post a message to a Discord channel via REST API. Optionally @mention a user."""
    print(f"DEBUG: _post_message channel_id={channel_id} mention={mention_user_id}", file=sys.stderr)
    token = os.environ.get("DISCORD_BOT_TOKEN")
    if not token:
        return {"error": "DISCORD_BOT_TOKEN environment variable is not set"}
    headers = {"Authorization": f"Bot {token}", "Content-Type": "application/json"}
    # Format mention if user ID provided
    if mention_user_id:
        content = f"<@{mention_user_id}> {content}"
    payload = {"content": content}
    url = f"{DISCORD_API_BASE}/channels/{channel_id}/messages"
    async with aiohttp.ClientSession() as session:
        async with session.post(url, headers=headers, json=payload) as resp:
            if resp.status == 200:
                data = await resp.json()
                return {
                    "sent": True,
                    "message_id": data["id"],
                    "channel_id": str(channel_id),
                    "content": data.get("content", ""),
                    "timestamp": data.get("timestamp", ""),
                    "jump_url": f"https://discord.com/servers/{data['guild_id']}/{channel_id}/{data['id']}" if data.get("guild_id") else None,
                }
            else:
                body = await resp.text()
                return {"error": f"Discord API error {resp.status}: {body}"}


async def _get_thread_messages(thread_id: int, limit: int):
    """Get messages from a Discord thread via REST API (paginated)."""
    print(f"DEBUG: _get_thread_messages thread_id={thread_id} limit={limit}", file=sys.stderr)
    async with aiohttp.ClientSession() as session:
        messages = []
        fetched = 0
        before_id = None
        while fetched < limit:
            batch_size = min(100, limit - fetched)
            params = {"limit": batch_size}
            if before_id:
                params["before"] = before_id
            data = await _discord_request(session, f"/channels/{thread_id}/messages", params)
            if isinstance(data, dict) and "error" in data:
                return [data]
            if not data:
                break
            for msg in data:
                fetched += 1
                mentions = [u["username"] for u in msg.get("mentions", [])]
                messages.append({
                    "id": msg["id"],
                    "author": msg["author"]["username"],
                    "content": msg.get("content", ""),
                    "timestamp": msg["timestamp"],
                    "mentions": mentions,
                    "jump_url": f"https://discord.com/channels/@{msg['guild_id']}/{thread_id}/{msg['id']}" if msg.get("guild_id") else None,
                })
            before_id = data[-1]["id"]
            if len(data) < batch_size:
                break
        print(f"DEBUG: Fetched {len(messages)} thread messages", file=sys.stderr)
        return messages


@server.list_tools()
async def handle_list_tools():
    return [
        Tool(
            name="fetch_messages",
            description="Fetch recent messages from a Discord channel (ordered newest-first)",
            inputSchema={
                "type": "object",
                "properties": {
                    "channel_id": {
                        "type": "string",
                        "description": "Discord channel ID (e.g. 1492584716090605659 for #executive)"
                    },
                    "limit": {
                        "type": "integer",
                        "description": "Number of messages to fetch (default: 10, max: 50)",
                        "default": 10
                    },
                    "before_id": {
                        "type": "string",
                        "description": "Fetch messages before this ID (for pagination)"
                    }
                },
                "required": ["channel_id"]
            }
        ),
        Tool(
            name="search_channel",
            description="Search channel history for messages containing a keyword",
            inputSchema={
                "type": "object",
                "properties": {
                    "channel_id": {
                        "type": "string",
                        "description": "Discord channel ID"
                    },
                    "keyword": {
                        "type": "string",
                        "description": "Keyword or phrase to search for"
                    },
                    "limit": {
                        "type": "integer",
                        "description": "Messages to scan (default: 100, max: 500)",
                        "default": 100
                    }
                },
                "required": ["channel_id", "keyword"]
            }
        ),
        Tool(
            name="check_mentions",
            description="Check recent messages for @mentions of a specific user by name",
            inputSchema={
                "type": "object",
                "properties": {
                    "channel_id": {
                        "type": "string",
                        "description": "Discord channel ID"
                    },
                    "username": {
                        "type": "string",
                        "description": "Username to check for mentions (partial match)"
                    },
                    "limit": {
                        "type": "integer",
                        "description": "Messages to scan (default: 50, max: 200)",
                        "default": 50
                    }
                },
                "required": ["channel_id", "username"]
            }
        ),
        Tool(
            name="get_thread",
            description="Get all messages from a Discord thread by thread ID",
            inputSchema={
                "type": "object",
                "properties": {
                    "thread_id": {
                        "type": "string",
                        "description": "Discord thread ID"
                    },
                    "limit": {
                        "type": "integer",
                        "description": "Messages to fetch (default: 50, max: 200)",
                        "default": 50
                    }
                },
                "required": ["thread_id"]
            }
        ),
        Tool(
            name="post_message",
            description="Post a message to a Discord channel. Optionally @mention a user by providing their Discord user ID. Use <@USER_ID> format for mentions.",
            inputSchema={
                "type": "object",
                "properties": {
                    "channel_id": {
                        "type": "string",
                        "description": "Discord channel ID (e.g. 859574313548120066 for #executive)"
                    },
                    "content": {
                        "type": "string",
                        "description": "Message text to send"
                    },
                    "mention_user_id": {
                        "type": "string",
                        "description": "Discord user ID to @mention (e.g. 1491402702457012295 for Alex Sterling). Prepends <@USER_ID> to message."
                    }
                },
                "required": ["channel_id", "content"]
            }
        ),
    ]


@server.call_tool()
async def handle_call_tool(name: str, arguments: dict):
    """Handle tool calls."""
    print(f"DEBUG: Tool call: {name} args={arguments}", file=sys.stderr)
    try:
        if name == "fetch_messages":
            channel_id = int(arguments["channel_id"])
            limit = min(arguments.get("limit", 10), 50)
            before_id = int(arguments["before_id"]) if arguments.get("before_id") else None
            result = await _fetch_messages(channel_id, limit, before_id)
        elif name == "search_channel":
            channel_id = int(arguments["channel_id"])
            keyword = arguments["keyword"]
            limit = min(arguments.get("limit", 100), 500)
            result = await _search_channel(channel_id, keyword, limit)
        elif name == "check_mentions":
            channel_id = int(arguments["channel_id"])
            username = arguments["username"]
            limit = min(arguments.get("limit", 50), 200)
            result = await _check_mentions(channel_id, username, limit)
        elif name == "get_thread":
            thread_id = int(arguments["thread_id"])
            limit = min(arguments.get("limit", 50), 200)
            result = await _get_thread_messages(thread_id, limit)
        elif name == "post_message":
            channel_id = int(arguments["channel_id"])
            content = arguments["content"]
            mention_user_id = arguments.get("mention_user_id")
            result = await _post_message(channel_id, content, mention_user_id)
        else:
            raise ValueError(f"Unknown tool: {name}")
        print(f"DEBUG: {name} returned {len(result)} items", file=sys.stderr)
        return [TextContent(type="text", text=json.dumps(result, indent=2, default=str))]
    except Exception as e:
        print(f"DEBUG: Exception in {name}: {e}", file=sys.stderr)
        import traceback
        traceback.print_exc()
        raise


async def main():
    """Main entry point."""
    print("DEBUG: Discord MCP Server starting (REST API mode)", file=sys.stderr)
    print(f"DEBUG: DISCORD_BOT_TOKEN set? {bool(os.environ.get('DISCORD_BOT_TOKEN'))}", file=sys.stderr)
    while True:
        try:
            async with stdio_server() as (read_stream, write_stream):
                try:
                    await server.run(read_stream, write_stream, server.create_initialization_options())
                except Exception as run_error:
                    print(f"DEBUG: server.run() error: {run_error}", file=sys.stderr)
                    raise
        except ValueError as e:
            if "I/O operation on closed file" in str(e):
                await asyncio.sleep(1)
                continue
            raise
        except Exception as e:
            print(f"DEBUG: main loop error: {e}", file=sys.stderr)
            await asyncio.sleep(5)


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("DEBUG: Interrupted", file=sys.stderr)
    except Exception as e:
        print(f"DEBUG: Fatal: {e}", file=sys.stderr)
        import traceback
        traceback.print_exc()
        sys.exit(1)
