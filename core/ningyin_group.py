"""Local AngelHeart view of Ningyin public WeChat threads only."""
from urllib.parse import unquote


def dialogue_id(event):
    """Use the group thread for dialogue without changing AstrBot or memory routing."""
    origin = getattr(event, "unified_msg_origin", "") or ""
    if not origin.startswith("ningyin_weixin:GroupMessage:"):
        return origin
    parts = origin.split(":", 2)[2].split("|")
    if len(parts) != 4 or parts[1] != "group" or not parts[0] or not parts[3]:
        return origin
    room = unquote(parts[2])
    if not room.endswith("@chatroom") or room != event.get_group_id():
        return origin
    if unquote(parts[3]) != str(event.get_sender_id()):
        return origin
    return origin.rsplit("|", 1)[0]
