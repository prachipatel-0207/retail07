"""Configure QA inside the existing protected trial services."""

import json

from retail.environment_setup import configure_cloud

if __name__ == "__main__":
    print(json.dumps(configure_cloud("qa")))
