"""绑定 ST-201 双目标工厂的独立 Supervisor。"""

import sys

from sc118_worker import main

REGISTRY = {"catalog_list": "catalog.workers:build_delivery"}

if __name__ == "__main__":
    main(*sys.argv[1:], registry=REGISTRY)
