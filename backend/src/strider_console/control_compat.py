from strider import control as upstream
from dataclasses import dataclass
from typing import Any
from strider.control.models import RunRecord, RunStatus
from strider.core.serialization import ensure_json_safe
class RunIdentityConflictError(ValueError): pass
class RunCreationUnconfirmedError(RuntimeError): pass
class RecoveryRejectedError(ValueError): pass
@dataclass(frozen=True)
class RecoveryPlan:
 mode:str; max_attempts:int=1; resume_from:int=0
@dataclass(frozen=True)
class RunContext:
 run_id:str; runtime_run_id:str; recovery_plan:RecoveryPlan; previous_control_run_id:str|None=None; resume_from:int=0
@dataclass(frozen=True)
class CooperationPlan:
 group_id:str; expected_members:int=1
 @classmethod
 def from_dict(cls,data): return cls(str(data.get('group_id') or data.get('runtime_run_id') or data.get('binding_id')), 1 + len(data.get('consumer_ids', [])))
class RedisCooperation:
 def __init__(self,client,entry,plan,parameters): self.client=client; self.entry=entry; self.plan=plan; self.parameters=parameters; self.namespace=f'{entry}:{plan.group_id}'
 def prepare(self): self.client.set(self.namespace+':state','PREPARED',nx=True)
 def _join(self,run_id,epoch): self.client.hset(self.namespace+':members',run_id,epoch)
 def _seeded(self,epoch): self.client.set(self.namespace+':seeded',epoch)
 def settle(self,records):
  if not all(r.status==RunStatus.SUCCEEDED for r in records):
   return type('Decision',(),{'succeeded':0})()
  total = sum(((getattr(r, 'terminal_receipt', None) or {}).get('run_result') or {}).get('succeeded', 0) for r in records)
  return type('Decision',(),{'succeeded':total})()
class RunService(upstream.RunService):
 def create_run_once(self,run_id,spider_name,parameters,request_digest,**_):
  safe=ensure_json_safe(dict(parameters or {}),path='parameters'); old=self.store.get(run_id)
  if old:
   if old.spider_name!=spider_name or old.parameters!=safe or getattr(old,'request_digest',None) not in (None,request_digest): raise RunIdentityConflictError(run_id)
   old.request_digest=request_digest; self.store.save(old); return type('Result',(),{'record':old,'created':False})()
  RecordClass = getattr(upstream, 'RunRecord', RunRecord)
  rec=RecordClass(run_id=run_id,spider_name=spider_name,status=RunStatus.QUEUED,parameters=safe,created_at=self.store.server_time()); rec.request_digest=request_digest; self.store.create_run_record(rec,max_active_runs=self.max_active_runs)
  from strider.control.models import RunCommand
  self.command_queue.publish(RunCommand(run_id=run_id,action='start',command_id=f'cmd_start_{run_id}',max_attempts=self.command_max_attempts)); return type('Result',(),{'record':rec,'created':True})()
for n in ('QuotaExceededError','RedisRunStore','RedisCommandQueue','RunStatus','RunRecord','AdminRunView'):
 if hasattr(upstream,n): globals()[n]=getattr(upstream,n)
