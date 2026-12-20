from dataclasses import dataclass, field
from typing import Any
@dataclass(frozen=True)
class Inventory:
    missing: str|None=None
    counts: dict[str,int]=field(default_factory=dict)
@dataclass(frozen=True)
class Settlement:
    counts: dict[str,int]=field(default_factory=dict)
    missing: str|None=None
def _count(obj,name,limit=101):
 fn=getattr(obj,name,None)
 if not callable(fn): return 0
 try: v=fn(limit=limit)
 except Exception: return 0
 try:return len(v)
 except TypeError:return 0
def queue_inventory(q):
    out = {'ready': 0, 'processing': 0, 'delayed': 0, 'completed': 0,
           'dead': _count(q, 'get_dead_letters'), 'uncertain': _count(q, 'get_uncertainties'),
           'staged': 0, 'pending_acks': 0, 'failure_receipts': 0}
    client = getattr(q, '_redis', None)
    if client is not None:
        for name in ('ready', 'processing', 'delayed', 'completed'):
            key = getattr(q, f'key_{name}', None)
            if key:
                try:
                    out[name] = int(client.zcard(key))
                except Exception:
                    pass
        try:
            out['pending_keys'] = sorted(set(client.zrange(q.key_ready, 0, -1)) | set(client.zrange(q.key_delayed, 0, -1)))
            out['completed_keys'] = sorted(set(client.zrange(q.key_completed, 0, -1)))
            ack_key = getattr(q, 'key_cooperative_acks', None)
            if ack_key:
                out['cooperative_acks'] = int(client.scard(ack_key))
            if out.get('completed') and not out.get('cooperative_acks'):
                out['cooperative_acks'] = out['completed']
        except Exception:
            out['pending_keys'], out['completed_keys'] = [], []
    else:
        out['pending_keys'], out['completed_keys'] = [], []
    return out
def event_inventory(b): return {'pending':_count(b,'get_pending_events'),'leased':0,'dead':_count(b,'get_dead_events')}
def command_inventory(b): return {'dead':_count(b,'get_dead_commands')}
def task_inventory(s): return Inventory(missing='unsupported_upstream_diagnostics')
def dispatch_inventory(s,run_id): return Inventory(missing='unsupported_upstream_diagnostics')
def run_settlement(s,run_id): return Settlement(missing='unsupported_upstream_diagnostics')
def batch_settlement(c,*,batch_id,batch_epoch): return Settlement(missing='unsupported_upstream_diagnostics')
