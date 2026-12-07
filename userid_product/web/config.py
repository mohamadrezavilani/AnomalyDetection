"""Explicit instance/scope configuration and bounded read policy."""
from dataclasses import dataclass
from userid_product.identity import scope
from userid_product.storage.database import database_name,INSTANCE
from userid_product.analysis import MODEL_VERSION,SUMMARY_VERSION


@dataclass(frozen=True)
class WebConfig:
    database: str
    instance_id: str
    source_scope: str
    reviewer: str="operator"
    model_version: str=MODEL_VERSION
    summary_version: str=SUMMARY_VERSION
    read_budget_ms: int=60000
    page_size: int=25
    finding_page_size: int=24
    witness_page_size: int=8
    feedback_page_size: int=20
    response_bytes: int=4_194_304

    def __post_init__(self):
        database_name(self.database);scope(self.source_scope)
        if not isinstance(self.instance_id,str) or not INSTANCE.fullmatch(self.instance_id):raise ValueError("INSTANCE_ID_INVALID")
        if not isinstance(self.reviewer,str) or not 1<=len(self.reviewer)<=128:raise ValueError("REVIEWER_INVALID")
        for name,minimum,maximum in (("read_budget_ms",100,60000),("page_size",1,50),("finding_page_size",1,32),
                ("witness_page_size",1,16),("feedback_page_size",1,50),("response_bytes",65536,4_194_304)):
            value=getattr(self,name)
            if type(value) is not int or not minimum<=value<=maximum:raise ValueError("WEB_BUDGET_INVALID")


class WebError(ValueError):
    def __init__(self,code,status=400):
        self.code=code;self.status=status
        super().__init__(code)
