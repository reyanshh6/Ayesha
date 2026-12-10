from extractors.rwa import RWAClient
from extractors.vidyagram import VidyagramClient

PLATFORMS = {
    "rwa": {
        "name": "RWA (Rojgar With Ankit)",
        "active": True,
        "client": RWAClient(),
    },
    "vidyagram": {
        "name": "Vidyagram (Aditya Ranjan / Abhinay / SSC)",
        "active": True,
        "client": VidyagramClient(),
    },
    "pw": {"name": "PhysicsWallah (Coming Soon)", "active": False, "client": None},
    "sf": {"name": "StudyFarm (Coming Soon)", "active": False, "client": None},
    "nt": {"name": "NT (Coming Soon)", "active": False, "client": None},
    "cw": {"name": "CareerWill (Coming Soon)", "active": False, "client": None},
}


def get_client(platform_key: str):
    entry = PLATFORMS.get(platform_key)
    if entry and entry["active"]:
        return entry["client"]
    return None
