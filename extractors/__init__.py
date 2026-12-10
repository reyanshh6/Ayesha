from extractors.edulearnx import EduLearnXClient
from extractors.rwa import RWAClient

PLATFORMS = {
    "rwa": {
        "name": "RWA (Rojgar With Ankit)",
        "active": True,
        "client": RWAClient(),
    },
    "pw": {
        "name": "PhysicsWallah (EduLearnX)",
        "active": True,
        "client": EduLearnXClient(),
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
