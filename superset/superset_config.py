import os
from pathlib import Path
from secrets import token_urlsafe


HOME = Path("/app/superset_home")


def local_secret(name):
    path = HOME / name
    try:
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    except FileExistsError:
        return path.read_text(encoding="ascii").strip()
    with os.fdopen(fd, "w", encoding="ascii") as file:
        value = token_urlsafe(48)
        file.write(value + "\n")
        return value


SECRET_KEY = local_secret("secret-key")
SQLALCHEMY_DATABASE_URI = f"sqlite:///{HOME / 'superset.db'}"
TALISMAN_ENABLED = False  # Local HTTP bound to the host loopback interface.
