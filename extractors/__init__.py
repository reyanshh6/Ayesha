from extractors.pw import PWClient
from extractors.rwa import RWAClient

PLATFORMS = {
    "rwa": {
        "name": "RWA (Rojgar With Ankit)",
        "active": True,
        "client": RWAClient(),
    },
    "pw": {
        "name": "PhysicsWallah (AryaVidya)",
        "active": True,
        "client": PWClient(),
    },
    "sf": {"name": "StudyFarm (Coming Soon)", "active": False, "client": None},
    "nt": {"name": "NT (Coming Soon)", "active": False, "client": None},
    "cw": {"name": "CareerWill (Coming Soon)", "active": False, "client": None},
    "vidyagram": {"name": "Vidyagram (Coming Soon)", "active": False, "client": None},
}


def get_client(platform_key: str):
    entry = PLATFORMS.get(platform_key)
    if entry and entry["active"]:
        return entry["client"]
    return None
