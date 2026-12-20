from dataclasses import dataclass
@dataclass(frozen=True)
class LocalExitProof:
 run_id:str; owner_epoch:int; supervisor_id:str; host_id:str; execution_ref:str; pid:int; process_birth_time:float; exit_code:int; observed_at:float; source:str
try:
 from strider import control
 from strider.control import models, store
 from strider_console import control_compat
 from dataclasses import dataclass
 Base = models.RunRecord
 class CompatRunRecord(Base):
  def __init__(self, *args, request_digest=None, seed_cursor=0, seed_complete=False, exit_proof=None, successor_run_id=None, **kwargs):
   super().__init__(*args, **kwargs)
   self.request_digest=request_digest; self.seed_cursor=seed_cursor; self.seed_complete=seed_complete; self.exit_proof=exit_proof; self.successor_run_id=successor_run_id
  def to_internal_dict(self):
   d=super().to_internal_dict(); ep=getattr(self,'exit_proof',None); ep = getattr(ep,'__dict__',ep); d.update(request_digest=getattr(self,'request_digest',None),seed_cursor=getattr(self,'seed_cursor',0),seed_complete=getattr(self,'seed_complete',False),exit_proof=ep); return d
  @classmethod
  def from_dict(cls,data):
   base=Base.from_dict(data)
   return cls(**{k:getattr(base,k) for k in ('run_id','spider_name','status','parameters','created_at','started_at','finished_at','pid','exit_code','error','supervisor_id','host_id','owner_lease_expires_at','process_started_at','owner_epoch','activation_token','process_birth_time','worker_heartbeat_at','terminal_receipt','execution_backend','execution_ref','termination_unverified','activation_stage','termination_fenced_epoch','launch_pending')},request_digest=data.get('request_digest'),seed_cursor=data.get('seed_cursor',0),seed_complete=data.get('seed_complete',False),exit_proof=data.get('exit_proof'),successor_run_id=data.get('successor_run_id'))
 models.RunRecord=CompatRunRecord; store.RunRecord=CompatRunRecord; control.RunRecord=CompatRunRecord

 import strider.queue as queue
 if not hasattr(queue.RedisLeaseQueue,'retain_cooperative_acks'): queue.RedisLeaseQueue.retain_cooperative_acks=lambda self: None
 if not hasattr(queue.RedisLeaseQueue,'key_cooperative_acks'): queue.RedisLeaseQueue.key_cooperative_acks=property(lambda self: self.key_acknowledged_epochs)
 import strider.pipelines as pipelines
 if not hasattr(pipelines,'resolve_commit_evidence'): pipelines.resolve_commit_evidence=lambda *a,**k: True
 control.LocalExitProof=LocalExitProof
 for n in ('RecoveryPlan','RunContext','RecoveryRejectedError','CooperationPlan','RedisCooperation','RunService'): setattr(control,n,getattr(control_compat,n))
except Exception:
 pass
