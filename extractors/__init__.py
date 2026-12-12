from extractors.nt import NextToppersClient
from extractors.pw import PhysicsWallahClient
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
    "nt": {
        "name": "Next Toppers (Abhay / Nirbhay / Aarambh)",
        "active": True,
        "client": NextToppersClient(),
    },
    "pw": {
        "name": "PhysicsWallah (Lakshya / Arjuna / Yakeen)",
        "active": True,
        "client": PhysicsWallahClient(),
    },
    "sf": {"name": "StudyFarm (Coming Soon)", "active": False, "client": None},
    "cw": {"name": "CareerWill (Coming Soon)", "active": False, "client": None},
}


def get_client(platform_key: str):
    entry = PLATFORMS.get(platform_key)
    if entry and entry["active"]:
        return entry["client"]
    return None
