"""任务源库存、运行结算与派发库存各自的计数合同。"""


def valid_outcome(counts, *, stock=False, batch=False, legacy=False):
    if not isinstance(counts, dict):
        return False
    required = {"done", "succeeded", "failed"}
    if batch or stock:
        required.add("total")
    if not required <= counts.keys() or any(type(n) is not int or n < 0 for n in counts.values()):
        return False
    if counts["done"] != counts["succeeded"] + counts["failed"]:
        return False
    if batch:
        return counts["total"] == counts["done"]
    if stock:
        if not legacy or "todo" in counts or "doing" in counts:
            return (
                {"todo", "doing"} <= counts.keys()
                and counts["done"] + counts["todo"] + counts["doing"] == counts["total"]
            )
        return counts["total"] == counts["done"]
    return True


def dispatch_gap(dispatch):
    if not isinstance(dispatch, dict) or dispatch.get("missing"):
        return "dispatch_missing"
    counts = dispatch.get("counts")
    if (
        not isinstance(counts, dict)
        or not {"active", "unsettled", "pending_nodes"} <= counts.keys()
        or any(type(n) is not int or n < 0 for n in counts.values())
    ):
        return "dispatch_missing"
    return "dispatch_pending" if any(counts.values()) else None


def fresh_source(kind, facts):
    """允许源表有待消费任务。新运行 ID 不能已有派发、结算或开批决定。"""
    if not isinstance(facts, dict) or dispatch_gap(facts.get("dispatch")):
        return False
    if facts["dispatch"].get("recorded"):
        return False
    if kind == "BatchSpider":
        return facts.get("missing") == "no_opening" and not facts.get("origin")
    stock, ledger = facts.get("stock"), facts.get("settlement")
    return (
        not facts.get("missing")
        and isinstance(stock, dict) and not stock.get("missing")
        and valid_outcome(stock.get("counts"), stock=True)
        and isinstance(ledger, dict) and ledger.get("missing") == "no_run_receipts"
        and ledger.get("counts") is None
    )
