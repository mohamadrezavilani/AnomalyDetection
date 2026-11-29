"""A stored witness is displayed as pinned evidence, never silently replaced.

Applicability checks are deliberately separate from existence/currentness. The
UI must expose a stored witness that does not substantiate its signal's axis.
"""
from compact_behavior import inquiry
from userid_product.analysis.summary import ip
from userid_product.storage.protocol import FIVE


from userid_product.evidence import applicability


def subjects(finding,behavior):
    service,sep,axis=(finding["dimension"] or "").rpartition("::")
    attempt=behavior.get("observations",{}).get("attempt")
    service_key=attempt["requested_service"] if attempt else behavior["service_key"]
    if not sep or service!=service_key:return []
    component=behavior["features"]["input"];token=component["data"].get(inquiry.POLICY,{}).get(axis)
    names={field for canonical,field in inquiry.ROUTES.get(service,()) if canonical==axis}
    if component["basis"]=="REVIEWED_PROVIDER":
        names={field for (s,_),mapping in inquiry.PROVIDER_FIELDS.items() if s==service for canonical,field in mapping if canonical==axis}
    paths={prefix+n for n in names for prefix in ("","Parameters.")}
    values=[x["value"] for x in component["data"].get("inquiry_values_v1",{}).get("values",{}).get(axis,[]) if token and inquiry.token(x["value"])==token]
    for path,items in component["data"].get("feature_snapshot",{}).get("targets",{}).items():
        if path not in paths:continue
        for item in items:
            value=item.get("value")
            if token and inquiry.token(value)==token and not any(type(v) is type(value) and v==value for v in values):values.append(value)
    return values[:4]
