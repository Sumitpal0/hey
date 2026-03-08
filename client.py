#!/usr/bin/env python3
"""
================================================================================
  client.py — Reverse Tunnel Client
  Run this on your LOCAL MACHINE (where RDP is running)
================================================================================
  HOW IT WORKS:
    1. Connects to server's CONTROL_PORT and authenticates
    2. Sends heartbeat pings to keep connection alive
    3. When server signals a new RDP connection:
       → Opens a fresh data socket to server's DATA_PORT
       → Connects to local RDP (127.0.0.1:LOCAL_RDP_PORT)
       → Bridges the two — traffic flows through
    4. Auto-reconnects if server drops
================================================================================
"""

import asyncio
import json
import sys
import time

# ──────────────────────────────────────────────────────────────────────────────
#  ★  CONFIGURE THESE  ★
# ──────────────────────────────────────────────────────────────────────────────
SERVER_HOST    = "YOUR_VPS_PUBLIC_IP"   # ← put your VPS IP here
CONTROL_PORT   = 9000                   # must match server.py
DATA_PORT      = 9001                   # must match server.py
AUTH_TOKEN     = "5e5c2a4a26b24b17733248e86b52d321b234c779fc748159988781b6803"   # must match server.py
LOCAL_RDP_PORT = 3389                   # port of RDP on THIS machine
BUFFER         = 131072                 # 128 KB
RECONNECT_SEC  = 5                      # seconds between reconnect attempts
# ──────────────────────────────────────────────────────────────────────────────


def log(msg):
    ts = time.strftime("%H:%M:%S")
    print(f"[{ts}]  {msg}", flush=True)


async def pipe(reader, writer):
    try:
        while True:
            data = await reader.read(BUFFER)
            if not data:
                break
            writer.write(data)
            await writer.drain()
    except Exception:
        pass
    finally:
        try:
            writer.close()
            await writer.wait_closed()
        except Exception:
            pass


async def open_data_channel_and_bridge():
    """
    Called each time the server signals a new external RDP connection.
    Opens a data socket to server + connects to local RDP + bridges both.
    """
    try:
        srv_r, srv_w = await asyncio.wait_for(
            asyncio.open_connection(SERVER_HOST, DATA_PORT), timeout=8
        )
    except Exception as e:
        log(f"Cannot open data socket to server: {e}")
        return

    try:
        rdp_r, rdp_w = await asyncio.wait_for(
            asyncio.open_connection("127.0.0.1", LOCAL_RDP_PORT), timeout=5
        )
    except Exception as e:
        log(f"Cannot reach local RDP (127.0.0.1:{LOCAL_RDP_PORT}): {e}")
        srv_w.close(); return

    log(f"Tunnel open: server ↔ localhost:{LOCAL_RDP_PORT}")

    await asyncio.gather(
        pipe(srv_r, rdp_w),
        pipe(rdp_r, srv_w),
        return_exceptions=True
    )
    log("Tunnel closed")


async def run_session():
    """One connection attempt to the server."""
    try:
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(SERVER_HOST, CONTROL_PORT), timeout=10
        )
    except Exception as e:
        log(f"Cannot connect to server: {e}")
        return False

    log(f"Connected to {SERVER_HOST}:{CONTROL_PORT}")

    # Authenticate
    writer.write((json.dumps({"token": AUTH_TOKEN}) + "\n").encode())
    await writer.drain()

    try:
        resp = json.loads(await asyncio.wait_for(reader.readline(), timeout=8))
    except Exception:
        log("No auth response from server")
        writer.close(); return False

    if not resp.get("ok"):
        log("Authentication FAILED — check AUTH_TOKEN in both files")
        writer.close(); return False

    log("Authenticated  ✔")
    log(f"Local RDP port : localhost:{LOCAL_RDP_PORT}")
    log(f"Public RDP URL : {SERVER_HOST}:9000 → tunnel → here")
    log("Waiting for remote RDP connections...")

    # Heartbeat + command loop
    async def heartbeat():
        while True:
            await asyncio.sleep(15)
            try:
                writer.write(b'{"t":"ping"}\n')
                await writer.drain()
            except Exception:
                break

    hb_task = asyncio.create_task(heartbeat())

    try:
        while True:
            try:
                line = await asyncio.wait_for(reader.readline(), timeout=60)
            except asyncio.TimeoutError:
                log("Heartbeat timeout — reconnecting...")
                break

            if not line:
                log("Server closed connection")
                break

            try:
                msg = json.loads(line)
            except Exception:
                continue

            if msg.get("cmd") == "connect":
                log("New RDP session requested — opening data channel...")
                asyncio.create_task(open_data_channel_and_bridge())

            elif msg.get("t") == "pong":
                pass   # heartbeat reply, ignore

    except Exception as e:
        log(f"Session error: {e}")
    finally:
        hb_task.cancel()
        try:
            writer.close()
            await writer.wait_closed()
        except Exception:
            pass

    return True


async def main():
    log("=" * 52)
    log("  REVERSE TUNNEL CLIENT")
    log(f"  Server  : {SERVER_HOST}:{CONTROL_PORT}")
    log(f"  Local   : 127.0.0.1:{LOCAL_RDP_PORT}")
    log("=" * 52)

    delay = RECONNECT_SEC
    while True:
        connected = await run_session()
        log(f"Reconnecting in {delay}s...")
        await asyncio.sleep(delay)
        delay = min(delay * 2, 60)   # exponential back-off, max 60s
        if connected:
            delay = RECONNECT_SEC    # reset on good session


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        log("Client stopped.")
