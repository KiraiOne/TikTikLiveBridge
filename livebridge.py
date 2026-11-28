import asyncio
import json
import sys
import time

import websockets
from TikTokLive import TikTokLiveClient
from TikTokLive import events as E

USERNAME = ""
HOST = "127.0.0.1"
PORT = 21213
RECHECK_SECONDS = 15


def now_ms():
    return int(time.time() * 1000)


def first_url(img):
    if img is None:
        return ""
    for attr in ("m_urls", "url_list", "urls"):
        urls = getattr(img, attr, None)
        if urls:
            return urls[0]
    return getattr(img, "url", "") or ""


def user_fields(user):
    if user is None:
        return {}
    uid = str(getattr(user, "id", "") or getattr(user, "user_id", "") or "")
    unique = getattr(user, "unique_id", "") or getattr(user, "display_id", "") or ""
    nick = getattr(user, "nickname", "") or ""
    avatar = ""
    for attr in ("avatar_thumb", "avatar_medium", "avatar_large"):
        avatar = first_url(getattr(user, attr, None))
        if avatar:
            break
    follow_status = 0
    try:
        follow_status = int(user.follow_info.follow_status)
    except Exception:
        pass
    flat = {
        "userId": uid,
        "uniqueId": unique,
        "nickname": nick,
        "profilePictureUrl": avatar,
        "followStatus": follow_status,
        "followRole": follow_status,
        "userBadges": [],
    }
    flat["user"] = {
        "id": uid,
        "uniqueId": unique,
        "nickname": nick,
        "profilePictureUrl": avatar,
        "badges": [],
        "followStatus": follow_status,
    }
    return flat


def base(ev):
    d = user_fields(getattr(ev, "user", None))
    d["timestamp"] = now_ms()
    return d


def raw(ev):
    try:
        d = ev.to_dict()
    except Exception:
        d = {}
    d["timestamp"] = now_ms()
    return d


def b_chat(ev):
    d = base(ev)
    d["comment"] = getattr(ev, "comment", "") or ""
    emotes = []
    try:
        for em in getattr(ev, "emotes_list", None) or getattr(ev, "emotes", None) or []:
            emotes.append({
                "emoteId": str(getattr(getattr(em, "emote", em), "emote_id", "") or getattr(em, "emote_id", "")),
                "emoteImageUrl": first_url(getattr(getattr(em, "emote", em), "image", None)),
                "placeholderIndex": getattr(em, "index", 0),
            })
    except Exception:
        pass
    d["emotes"] = emotes
    return d


def b_gift(ev):
    d = base(ev)
    g = getattr(ev, "gift", None)
    streakable = getattr(ev, "streakable", None)
    if streakable is None:
        streakable = getattr(g, "streakable", False)
    repeat_end = bool(getattr(ev, "repeat_end", False))
    if not streakable:
        repeat_end = True
    d.update({
        "giftId": getattr(g, "id", 0) if g is not None else 0,
        "giftName": getattr(g, "name", "") if g is not None else "",
        "diamondCount": getattr(g, "diamond_count", 0) if g is not None else 0,
        "repeatCount": getattr(ev, "repeat_count", 1) or 1,
        "repeatEnd": repeat_end,
    })
    return d


def b_like(ev):
    d = base(ev)
    d["likeCount"] = getattr(ev, "count", 0) or getattr(ev, "like_count", 0) or 0
    d["totalLikeCount"] = getattr(ev, "total", 0) or getattr(ev, "total_like_count", 0) or 0
    return d


def b_sub(ev):
    d = base(ev)
    d["subMonth"] = (getattr(ev, "sub_month", None)
                     or getattr(ev, "subscribing_month", None)
                     or getattr(ev, "sub_months", None) or 1)
    return d


def b_emote(ev):
    d = base(ev)
    em = getattr(ev, "emote", None)
    d["emoteId"] = str(getattr(em, "emote_id", "") or getattr(em, "id", "") or "")
    d["emoteImageUrl"] = first_url(getattr(em, "image", None))
    return d


def b_question(ev):
    d = base(ev)
    q = ""
    for path in (("question_details", "question_text"), ("question_details", "text"),
                 ("question_text",), ("text",)):
        o = ev
        try:
            for p in path:
                o = getattr(o, p)
            if isinstance(o, str) and o:
                q = o
                break
        except Exception:
            continue
    d["question"] = q
    return d


def b_viewers(ev):
    v = 0
    for attr in ("total_user", "viewer_count", "total"):
        val = getattr(ev, attr, None)
        if isinstance(val, int) and val:
            v = val
            break
    return {"viewerCount": v, "timestamp": now_ms()}


EVENT_SPECS = [
    (("CommentEvent",), "chat", b_chat),
    (("FollowEvent",), "follow", base),
    (("GiftEvent",), "gift", b_gift),
    (("LikeEvent",), "like", b_like),
    (("ShareEvent",), "share", base),
    (("JoinEvent",), "roomUser", base),
    (("SubscribeEvent", "SubNotifyEvent"), "subscribe", b_sub),
    (("EmoteChatEvent",), "emote", b_emote),
    (("QuestionNewEvent",), "questionNew", b_question),
    (("RoomUserSeqEvent",), "roomUserSeq", b_viewers),
    (("LiveIntroEvent",), "liveIntro", raw),
    (("LinkMicBattleEvent",), "linkMicBattle", raw),
    (("LinkMicArmiesEvent",), "battleArmies", raw),
    (("RankUpdateEvent", "HourlyRankEvent", "RoomRankEvent"), "hourlyRank", raw),
]

clients = set()


async def ws_handler(ws, path=None):
    clients.add(ws)
    print(f"Клиент қосылды. Барлығы: {len(clients)}")
    try:
        async for _ in ws:
            pass
    except Exception:
        pass
    finally:
        clients.discard(ws)
        print(f"Клиент ажыратылды. Барлығы: {len(clients)}")


async def broadcast(name, data):
    if not clients:
        return
    msg = json.dumps({"event": name, "data": data}, ensure_ascii=False, default=str)
    for ws in list(clients):
        try:
            await ws.send(msg)
        except Exception:
            clients.discard(ws)


def make_handler(ev_name, builder):
    async def handler(ev):
        try:
            data = builder(ev)
        except Exception as e:
            print(f"{ev_name} оқиғасын өңдеу қатесі: {e}")
            return
        if ev_name not in ("roomUserSeq", "like", "roomUser"):
            summary = data.get("nickname") or data.get("uniqueId") or ""
            if ev_name == "chat":
                summary += f": {data.get('comment', '')}"
            elif ev_name == "gift":
                summary += f" -> {data.get('giftName')} x{data.get('repeatCount')}"
            print(f"[{ev_name}] {summary}")
        await broadcast(ev_name, data)
    return handler


def register(client):
    for class_names, ev_name, builder in EVENT_SPECS:
        cls = next((getattr(E, n) for n in class_names if hasattr(E, n)), None)
        if cls is None:
            continue
        client.add_listener(cls, make_handler(ev_name, builder))

    async def on_live_end(ev):
        await broadcast("streamEnd", {"timestamp": now_ms()})
        print("Тікелей эфир аяқталды")

    async def on_connect(ev):
        print("Эфирге қосылды")

    async def on_disconnect(ev):
        print("Эфирден ажыратылды")

    for name, fn in (("LiveEndEvent", on_live_end), ("ConnectEvent", on_connect),
                     ("DisconnectEvent", on_disconnect)):
        cls = getattr(E, name, None)
        if cls:
            client.add_listener(cls, fn)


async def is_live(client):
    try:
        return bool(await client.is_live())
    except AttributeError:
        return bool(await client.web.fetch_is_live(client.unique_id))


async def tiktok_loop(username):
    while True:
        client = TikTokLiveClient(unique_id=username)
        register(client)

        try:
            live = await is_live(client)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            live = False
            print(f"Эфирді тексеру сәтсіз аяқталды: {e}")

        if not live:
            print(f"Эфир жоқ. {RECHECK_SECONDS} секундтан кейін қайта тексереміз...")
            await asyncio.sleep(RECHECK_SECONDS)
            continue

        print("Эфирге қосылу...")
        try:
            res = await client.connect()
            if isinstance(res, asyncio.Task):
                await res
        except asyncio.CancelledError:
            raise
        except Exception as e:
            print(f"Эфирге қосылу қатесі: {e}")
        finally:
            try:
                await client.disconnect()
            except BaseException:
                pass

        await asyncio.sleep(5)


async def main(username):
    try:
        server = await websockets.serve(ws_handler, HOST, PORT)
    except OSError as e:
        print(f"{PORT} портын ашу мүмкін болмады: {e}")
        return
    print(f"WebSocket іске қосылды: ws://{HOST}:{PORT}")
    try:
        await tiktok_loop(username)
    finally:
        for ws in list(clients):
            try:
                await ws.close()
            except BaseException:
                pass
        server.close()
        try:
            await server.wait_closed()
        except BaseException:
            pass


if __name__ == "__main__":
    name = USERNAME or (sys.argv[1] if len(sys.argv) > 1 else "") or input("@username: ")
    name = name.strip().lstrip("@")
    if not name:
        print("Username енгізілмеді")
        sys.exit(1)
    try:
        asyncio.run(main(name))
    except KeyboardInterrupt:
        print("Тоқтатылды.")
