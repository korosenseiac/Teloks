# Simple in-memory state management
# user_id -> { "step": str, "data": dict }

user_login_states = {}


class LoginStep:
    ASK_API_ID = "ASK_API_ID"
    ASK_API_HASH = "ASK_API_HASH"
    ASK_PHONE = "ASK_PHONE"
    ASK_CODE = "ASK_CODE"
    ASK_PASSWORD = "ASK_PASSWORD"


class CaptionStep:
    ASK_CAPTION = "ASK_CAPTION"
    ASK_EXCLUDE = "ASK_EXCLUDE"
