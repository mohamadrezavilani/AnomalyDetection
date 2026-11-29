"""Reviewed subject values retained only when their exact source token matches."""
from copy import deepcopy
from compact_behavior import inquiry
from compact_behavior.extract import canonical

VERSION='userid-inquiry-values-1'


def pack(value):
    fields={}
    for obj in inquiry.containers(value):
        for name in sorted(inquiry.NAMES):
            if name not in obj:continue
            raw=obj[name]
            if inquiry.token(raw) is None:continue
            item=dict(type='string' if isinstance(raw,str) else 'integer',value=raw)
            if item not in fields.setdefault(name,[]):fields[name].append(item)
    return fields if len(canonical(fields).encode('utf8'))<=16384 else {}


def project(entries,service,tokens,basis):
    values={}
    for entry in entries:
        fields=entry.get('userid_subject_values_v1')
        if fields is None and entry.get('representation')=='FULL_VALUE_V1':fields=pack(entry['value'])
        mappings=(inquiry.PROVIDER_FIELDS.get((service,entry['path']),()) if basis=='reviewed_same_request_provider' else inquiry.ROUTES.get(service,()))
        for axis,name in mappings:
            for item in (fields or {}).get(name,[]):
                if tokens.get(axis) and inquiry.token(item['value'])==tokens[axis]:
                    if item not in values.setdefault(axis,[]):values[axis].append(deepcopy(item))
    return dict(version=VERSION,values={k:v[:2] for k,v in values.items()})
