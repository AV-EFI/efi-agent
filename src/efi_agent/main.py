import logging
import logging.config
import os

# Importing the command modules registers their commands with cli_main,
# which is the entry point named in pyproject.toml.
from . import move_out, push, submit  # noqa: F401
from .cli import cli_main  # noqa: F401

log = logging.getLogger(__name__)
loglevel = os.environ.get(f"{__package__.upper()}_LOGLEVEL", "INFO").upper()
logging_config = {
    "version": 1,
    "formatters": {
        "simple": {
            "format": "%(levelname)s %(name)s: %(message)s",
        },
    },
    "handlers": {
        "console": {
            "class": "logging.StreamHandler",
            "level": loglevel,
            "formatter": "simple",
            "stream": "ext://sys.stderr",
        },
    },
    "loggers": {
        __package__: {
            "level": "DEBUG",
            "handlers": ["console"],
        },
    },
    "disable_existing_loggers": False,
}
logging.config.dictConfig(logging_config)
