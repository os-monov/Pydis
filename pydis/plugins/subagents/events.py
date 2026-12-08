"""Durable catalog and descriptor vocabulary; execution is a separate capability."""
from collections.abc import Mapping
import re


def validate(kind: str, data: object) -> None:
    if not isinstance(data, Mapping):
        raise TypeError('subagent event data must be an object')
    if kind == 'session/end-seed':
        if set(data) - {'inherited'} or ('inherited' in data and data['inherited'] is not True):
            raise ValueError('invalid seed boundary')
        return
    if kind not in ('subagent/catalog', 'subagent/descriptor'):
        raise ValueError('unknown subagent event type')
    version, mode = data.get('version'), data.get('mode')
    if type(version) is not int:
        raise ValueError('subagent version must be an integer')
    if kind == 'subagent/catalog':
        allowed = {0: ('one-shot', 'continuable'), 1: ('one-shot', 'continuable', 'unknown'),
                   2: ('external',), 3: ('continuable', 'external')}
        keys = {'version', 'childId', 'childCreatedAt', 'mode', 'label'}
        if version == 3:
            keys.add('name')
            name = data.get('name')
            if not isinstance(name, str) or name == 'lead' or re.fullmatch('[a-z][a-z0-9-]{0,31}', name) is None:
                raise ValueError('invalid subagent name')
        if set(data) - keys or mode not in allowed.get(version, ()):
            raise ValueError('invalid catalog version, mode or fields')
        if not isinstance(data.get('childId'), str) or type(data.get('childCreatedAt')) is not int or data['childCreatedAt'] < 0:
            raise ValueError('catalog requires child identity and creation time')
    else:
        if version != 3:
            return  # Unknown descriptor versions retain their record but project no identity.
        keys = {'version', 'mode', 'provider', 'label'}
        if mode == 'continuable':
            keys |= {'agentProvider', 'agentModel', 'agentReasoningEffort', 'persona', 'toolFilter'}
        if mode not in ('one-shot', 'continuable') or set(data) - keys or not isinstance(data.get('provider'), str):
            raise ValueError('invalid subagent descriptor')
        for key in ('agentProvider', 'agentModel', 'agentReasoningEffort', 'persona'):
            if key in data and not isinstance(data[key], str):
                raise ValueError(f'{key} must be a string')
        if 'toolFilter' in data:
            filters = data['toolFilter']
            if (not isinstance(filters, Mapping) or not filters or set(filters) - {'allow', 'deny'}
                    or any(not isinstance(value, (list, tuple)) or any(not isinstance(item, str) for item in value)
                           for value in filters.values())):
                raise ValueError('invalid subagent tool filter')
    if ('label' in data and not isinstance(data['label'], str)) or (mode == 'continuable' and 'label' not in data):
        raise ValueError('continuable children require a label; optional labels must be strings')
